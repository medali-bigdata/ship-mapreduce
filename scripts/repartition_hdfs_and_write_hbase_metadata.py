#!/usr/bin/env python3
import argparse
import csv
import os
import subprocess
import sys
import tempfile
import time
from datetime import datetime
from pathlib import Path


def log_info(message):
    print(f"[INFO] {message}", flush=True)


def run_command(args, capture_output=False, check=True):
    result = subprocess.run(args, text=True, capture_output=capture_output)
    if check and result.returncode != 0:
        raise RuntimeError(
            f"Command failed: {' '.join(args)}\n"
            f"stdout={result.stdout}\nstderr={result.stderr}"
        )
    return result


def normalize_hdfs_path(path):
    if path is None:
        return None
    p = path.strip()
    if not p:
        return None
    if "://" in p:
        return Path(p.split('://', 1)[1].split('/', 1)[1] if '/' in p.split('://', 1)[1] else '/').as_posix()
    return Path(p).as_posix()


def ensure_hdfs_dir(path):
    run_command(["hdfs", "dfs", "-mkdir", "-p", path])


def hdfs_delete_path(path):
    run_command(["hdfs", "dfs", "-rm", "-r", "-f", path])


def upload_local_file(local_path, hdfs_target):
    run_command(["hdfs", "dfs", "-put", "-f", local_path, hdfs_target])


def hdfs_move_path(source_path, target_path):
    run_command(["hdfs", "dfs", "-mv", source_path, target_path])


def hdfs_stat_size(path):
    result = run_command(["hdfs", "dfs", "-stat", "%b", path], capture_output=True)
    return int(result.stdout.strip())


def run_command_stream(args):
    process = subprocess.Popen(args, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    assert process.stdout is not None
    try:
        for line in process.stdout:
            yield line
    finally:
        process.stdout.close()
        _, stderr = process.communicate()
        if process.returncode is None:
            process.wait()
        if process.returncode != 0:
            raise RuntimeError(
                f"Command failed: {' '.join(args)}\n"
                f"stderr={stderr}"
            )


def list_hdfs_csv_files(hdfs_root):
    root = normalize_hdfs_path(hdfs_root)
    result = run_command(["hdfs", "dfs", "-ls", "-R", root], capture_output=True)
    files = []
    for line in result.stdout.splitlines():
        parts = line.strip().split()
        if len(parts) < 8:
            continue
        path = parts[-1]
        if path.lower().endswith('.csv'):
            files.append(path)
    return sorted(files)


def hdfs_cat_lines(hdfs_path):
    for line in run_command_stream(["hdfs", "dfs", "-cat", hdfs_path]):
        yield line


def escape_hbase(value):
    if value is None:
        return "''"
    if isinstance(value, bool):
        value = "true" if value else "false"
    text = str(value)
    text = text.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{text}'"


def parse_csv_line(line):
    if not line or line.strip() == "":
        return None
    fields = line.rstrip("\n").split(",", -1)
    if len(fields) < 8:
        return None
    dt = fields[1].strip()
    if len(dt) < 6:
        return None
    try:
        _ = int(fields[3].strip())
    except Exception:
        return None
    return {
        "id": fields[0].strip(),
        "dt": dt,
        "element": fields[2].strip() or None,
        "data_value": fields[3].strip(),
        "m_flag": fields[4].strip() or None,
        "q_flag": fields[5].strip() or None,
        "s_flag": fields[6].strip() or None,
        "obs_time": fields[7].strip() or None,
    }


def is_header_line(line):
    if not line or line.strip() == "":
        return False
    fields = [field.strip().lower() for field in line.rstrip("\n").split(",", -1)]
    if len(fields) < 8:
        return False
    expected = ["id", "date", "element", "data_value", "m_flag", "q_flag", "s_flag", "obs_time"]
    return fields[:8] == expected


def compute_year_month(dt):
    if dt is None or len(dt) < 6:
        return None, None
    return dt[0:4], dt[4:6]


def format_partition_file(year, month, chunk_index):
    return f"year-{year}-month-{month}-part-{chunk_index:05d}.csv"


def format_single_partition_file(year, month):
    return f"year-{year}-month-{month}.csv"


def format_bytes(size_bytes):
    units = ["B", "KB", "MB", "GB", "TB"]
    size = float(size_bytes)
    for unit in units:
        if size < 1024.0 or unit == units[-1]:
            return f"{size:.1f}{unit}"
        size /= 1024.0


class PartitionMetadataBuilder:
    def __init__(self, year, month, partition_root):
        self.year = year
        self.month = month
        self.partition_root = partition_root
        self.record_count = 0
        self.date_min = None
        self.date_max = None
        self.elements = set()
        self.has_empty_qflag = False
        self.file_count = 0
        self.total_size_bytes = 0
        self.file_paths = []

    def resolved_element(self):
        if len(self.elements) == 1:
            return next(iter(self.elements))
        return ""

    def add_record(self, record):
        self.record_count += 1
        dt = record["dt"]
        if dt:
            if self.date_min is None or dt < self.date_min:
                self.date_min = dt
            if self.date_max is None or dt > self.date_max:
                self.date_max = dt
        element = record.get("element")
        if element:
            self.elements.add(element)
        if record.get("q_flag") is None or record.get("q_flag") == "":
            self.has_empty_qflag = True

    def add_file(self, hdfs_file, size_bytes):
        self.file_count += 1
        self.total_size_bytes += size_bytes
        self.file_paths.append(hdfs_file)

    def to_hbase_rows(self):
        rowkey = f"partition|layout=partitions|year={self.year}|month={self.month}"
        element_value = self.resolved_element()
        values = {
            "metadata:layout": "partitions",
            "metadata:year": self.year,
            "metadata:month": self.month,
            "metadata:element": element_value,
            "metadata:partition_columns": "year,month",
            "metadata:partition_values": f"{self.year},{self.month}",
            "metadata:elements": ",".join(sorted(self.elements)) if self.elements else "",
            "metadata:has_empty_qflag": "true" if self.has_empty_qflag else "false",
            "metadata:qflag_mode": "empty_supported" if self.has_empty_qflag else "non_empty_only",
            "metadata:record_count": str(self.record_count),
            "metadata:date_min": self.date_min or "",
            "metadata:date_max": self.date_max or "",
            "partition_info:year": self.year,
            "partition_info:month": self.month,
            "partition_info:element": element_value,
            "partition_info:path": self.partition_root,
            "partition_info:hdfs_path": self.partition_root,
            "partition_info:file_count": str(self.file_count),
            "partition_info:file_paths": ",".join(self.file_paths),
            "partition_info:total_size_bytes": str(self.total_size_bytes),
        }
        return rowkey, values


def build_hbase_shell_script(table_name, rows):
    commands = []
    for rowkey, columns in rows:
        for column_family_qualifier, value in columns.items():
            family, qualifier = column_family_qualifier.split(':', 1)
            commands.append(
                f"put '{table_name}', {escape_hbase(rowkey)}, '{family}:{qualifier}', {escape_hbase(value)}"
            )
    return "\n".join(commands) + "\n"


def chunk_rows(rows, batch_size):
    for index in range(0, len(rows), batch_size):
        yield rows[index:index + batch_size], index


def recreate_hbase_table(table_name):
    with tempfile.NamedTemporaryFile(mode='w', suffix='.hbase', delete=False) as tmp:
        tmp.write(f"disable '{table_name}';\n")
        tmp.write(f"drop '{table_name}';\n")
        tmp.write("exit\n")
        tmp_path = tmp.name

    try:
        try:
            run_command(["hbase", "shell", tmp_path])
        except RuntimeError:
            pass
    finally:
        os.remove(tmp_path)

    with tempfile.NamedTemporaryFile(mode='w', suffix='.hbase', delete=False) as tmp:
        tmp.write(f"create '{table_name}', 'metadata', 'partition_info';\n")
        tmp.write("exit\n")
        tmp_path = tmp.name

    try:
        run_command(["hbase", "shell", tmp_path])
    finally:
        os.remove(tmp_path)


def write_hbase_metadata(table_name, rows, recreate_table=False, batch_size=25):
    if recreate_table:
        recreate_hbase_table(table_name)

    total_rows = len(rows)
    total_batches = max(1, (total_rows + batch_size - 1) // batch_size)

    for batch_number, (batch_rows, start_index) in enumerate(chunk_rows(rows, batch_size), start=1):
        end_index = start_index + len(batch_rows)
        log_info(
            f"HBase metadata batch {batch_number}/{total_batches}: rows {start_index + 1}-{end_index} of {total_rows}"
        )
        script = build_hbase_shell_script(table_name, batch_rows)
        with tempfile.NamedTemporaryFile(mode='w', suffix='.hbase', delete=False) as tmp:
            tmp.write(script)
            tmp.write("exit\n")
            tmp_path = tmp.name

        try:
            run_command(["hbase", "shell", tmp_path])
        finally:
            os.remove(tmp_path)

    log_info(f"HBase metadata write complete: {total_rows} row(s) written to {table_name}")


class PartitionWriter:
    def __init__(self, year, month, partition_root):
        self.year = year
        self.month = month
        self.partition_root = partition_root
        self.metadata = PartitionMetadataBuilder(year, month, partition_root)
        self.chunk_index = 0
        self.current_local_path = None
        self.current_local_file = None
        self.current_bytes = 0

    def append_line(self, raw_line):
        parsed = parse_csv_line(raw_line)
        if parsed is None:
            return
        self.metadata.add_record(parsed)
        encoded = raw_line.encode("utf-8")
        if self.current_local_file is None:
            self.current_local_path = Path(tempfile.gettempdir()) / (
                f"tmp-part-{self.year}-{self.month}-{self.chunk_index:05d}.csv"
            )
            self.current_local_file = self.current_local_path.open("wb")
            self.current_bytes = 0
        self.current_local_file.write(encoded)
        self.current_bytes += len(encoded)

    def should_flush(self, target_size_bytes):
        return self.current_local_file is not None and self.current_bytes >= target_size_bytes

    def flush(self, dry_run=False):
        if self.current_local_file is None:
            return
        self.current_local_file.close()
        file_name = format_partition_file(self.year, self.month, self.chunk_index)
        local_path = self.current_local_path
        hdfs_target = f"{self.partition_root}/{file_name}"
        if not dry_run:
            upload_local_file(str(local_path), hdfs_target)
            size_bytes = hdfs_stat_size(hdfs_target)
        else:
            size_bytes = local_path.stat().st_size
        self.metadata.add_file(hdfs_target, size_bytes)
        log_info(
            f"Created chunk {file_name} for year={self.year} month={self.month} size={format_bytes(size_bytes)}"
        )
        local_path.unlink()
        self.chunk_index += 1
        self.current_local_path = None
        self.current_local_file = None
        self.current_bytes = 0

    def finalize(self, dry_run=False):
        self.flush(dry_run=dry_run)
        if self.chunk_index == 0:
            raise RuntimeError(f"No partition file generated for year={self.year}, month={self.month}")
        if self.metadata.file_count == 1:
            current_path = self.metadata.file_paths[0]
            final_path = f"{self.partition_root}/{format_single_partition_file(self.year, self.month)}"
            if current_path != final_path:
                if not dry_run:
                    hdfs_move_path(current_path, final_path)
                self.metadata.file_paths[0] = final_path


def process_files(input_root, hdfs_input_root, hdfs_root, target_size_bytes, dry_run=False, has_header=False):
    partition_writers = {}
    hbase_rows = []

    def finalize_partitions_older_than(current_partition_key):
        completed_keys = [
            partition_key
            for partition_key in sorted(partition_writers)
            if partition_key < current_partition_key
        ]
        for partition_key in completed_keys:
            writer = partition_writers.pop(partition_key)
            year, month = partition_key
            writer.finalize(dry_run=dry_run)
            hbase_rows.append(writer.metadata.to_hbase_rows())
            log_info(
                f"Completed partition year={year} month={month}: files={writer.metadata.file_count}, size={format_bytes(writer.metadata.total_size_bytes)}"
            )

    def append_record_line(raw_line):
        record = parse_csv_line(raw_line)
        if record is None:
            return
        year, month = compute_year_month(record["dt"])
        if year is None or month is None:
            return
        partition_key = (year, month)
        writer = partition_writers.get(partition_key)
        if writer is None:
            finalize_partitions_older_than(partition_key)
            partition_root = f"{hdfs_root}/year={year}/month={month}"
            if not dry_run:
                ensure_hdfs_dir(partition_root)
            log_info(f"Preparing partition year={year} month={month} -> {partition_root}")
            writer = PartitionWriter(year, month, partition_root)
            partition_writers[partition_key] = writer
        writer.append_line(raw_line)
        if writer.should_flush(target_size_bytes):
            writer.flush(dry_run=dry_run)

    if hdfs_input_root is not None:
        csv_files = list_hdfs_csv_files(hdfs_input_root)
        total_files = len(csv_files)
        if total_files == 0:
            raise RuntimeError(f"No CSV files found under HDFS input root {hdfs_input_root}")
        log_info(f"Scanning {total_files} CSV file(s) under HDFS input root {hdfs_input_root} with target chunk size {format_bytes(target_size_bytes)}")
    else:
        input_root = Path(input_root).expanduser().resolve()
        assert input_root.exists(), f"Input root {input_root} does not exist"
        csv_files = sorted(input_root.rglob("*.csv"))
        total_files = len(csv_files)
        if total_files == 0:
            raise RuntimeError(f"No CSV files found under input root {input_root}")
        log_info(f"Scanning {total_files} CSV file(s) under {input_root} with target chunk size {format_bytes(target_size_bytes)}")

    for file_index, csv_file in enumerate(csv_files, start=1):
        log_info(f"[{file_index}/{total_files}] Reading {csv_file}")

        if hdfs_input_root is not None:
            lines = hdfs_cat_lines(csv_file)
            iterator = iter(lines)
            first_line = next(iterator, None)
            if first_line is None:
                continue
            remaining_lines = iterator
        else:
            csv_path = Path(csv_file)
            with csv_path.open("r", encoding="utf-8", errors="replace") as f:
                first_line = f.readline()
                if first_line == "":
                    continue
                if is_header_line(first_line):
                    log_info(f"[{file_index}/{total_files}] Detected header in {csv_file}")
                else:
                    append_record_line(first_line)
                for line in f:
                    append_record_line(line)
                continue

        if is_header_line(first_line):
            log_info(f"[{file_index}/{total_files}] Detected header in {csv_file}")
        else:
            append_record_line(first_line)

        for line in remaining_lines:
            append_record_line(line)

    if not partition_writers:
        raise RuntimeError("No valid CSV records found under input root.")

    log_info(f"Scan complete. Finalizing {len(partition_writers)} partition(s).")
    for (year, month), writer in sorted(partition_writers.items()):
        writer.finalize(dry_run=dry_run)
        hbase_rows.append(writer.metadata.to_hbase_rows())
        log_info(
            f"Completed partition year={year} month={month}: files={writer.metadata.file_count}, size={format_bytes(writer.metadata.total_size_bytes)}"
        )

    return hbase_rows


def parse_args():
    parser = argparse.ArgumentParser(description="Repartition CSVs into HDFS and write HBase metadata.")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--local-input", help="Local directory containing raw CSV files.")
    group.add_argument("--hdfs-input", help="HDFS directory containing raw CSV files.")
    parser.add_argument("--hdfs-root", default="/data/ghcn/partitions", help="HDFS base path for partitions.")
    parser.add_argument("--hbase-table", default="partition_catalog", help="HBase metadata table name.")
    parser.add_argument("--target-size-mb", type=int, default=128, help="Target HDFS file size in MB.")
    parser.add_argument("--clean", action="store_true", help="Delete target HDFS path and recreate HBase metadata table.")
    parser.add_argument("--dry-run", action="store_true", help="Show actions without modifying HDFS or HBase.")
    parser.add_argument("--skip-hbase", action="store_true", help="Skip HBase metadata writes.")
    parser.add_argument("--has-header", action="store_true", help="Skip header line in each CSV file.")
    return parser.parse_args()


def main():
    args = parse_args()
    target_size_bytes = args.target_size_mb * 1024 * 1024

    if args.clean and not args.dry_run:
        print(f"[INFO] Cleaning HDFS target path {args.hdfs_root}")
        hdfs_delete_path(args.hdfs_root)

    if args.clean and not args.skip_hbase and not args.dry_run:
        print(f"[INFO] Recreating HBase table {args.hbase_table}")

    if args.dry_run:
        print("[DRY RUN] No changes will be written to HDFS or HBase.")

    partitioning_start = time.perf_counter()
    rows = process_files(
        input_root=args.local_input,
        hdfs_input_root=getattr(args, 'hdfs_input', None),
        hdfs_root=args.hdfs_root,
        target_size_bytes=target_size_bytes,
        dry_run=args.dry_run,
        has_header=args.has_header,
    )
    partitioning_elapsed = time.perf_counter() - partitioning_start

    hbase_elapsed = 0.0
    if not args.skip_hbase and not args.dry_run:
        hbase_start = time.perf_counter()
        write_hbase_metadata(args.hbase_table, rows, recreate_table=args.clean)
        hbase_elapsed = time.perf_counter() - hbase_start
    total_elapsed = partitioning_elapsed + hbase_elapsed

    print(f"[RESULT] Generated metadata rows: {len(rows)}")
    for rowkey, columns in rows:
        print(f"  rowkey={rowkey}, file_count={columns['partition_info:file_count']}, total_size_bytes={columns['partition_info:total_size_bytes']}")
    print(f"[TIMING] partitioning_seconds={partitioning_elapsed:.3f}")
    print(f"[TIMING] hbase_seconds={hbase_elapsed:.3f}")
    print(f"[TIMING] total_seconds={total_elapsed:.3f}")


if __name__ == "__main__":
    main()
