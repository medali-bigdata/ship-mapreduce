#!/usr/bin/env python3
import argparse
import csv
import os
import subprocess
import tempfile
from pathlib import Path


PARTITION_COLUMNS = ["region", "country", "age_group", "salary_band"]


def log(message):
    print(f"[INFO] {message}", flush=True)


def run_command(args, capture_output=False):
    result = subprocess.run(args, text=True, capture_output=capture_output)
    if result.returncode != 0:
        raise RuntimeError(
            f"Command failed: {' '.join(args)}\n"
            f"stdout={result.stdout}\nstderr={result.stderr}"
        )
    return result


def hdfs_mkdir(path):
    run_command(["hdfs", "dfs", "-mkdir", "-p", path])


def hdfs_delete(path):
    run_command(["hdfs", "dfs", "-rm", "-r", "-f", path])


def hdfs_put(local_path, hdfs_path):
    run_command(["hdfs", "dfs", "-put", "-f", str(local_path), hdfs_path])


def hdfs_size(path):
    result = run_command(["hdfs", "dfs", "-stat", "%b", path], capture_output=True)
    return int(result.stdout.strip())


def escape_hbase(value):
    text = "" if value is None else str(value)
    text = text.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{text}'"


def safe_name(value):
    return str(value).replace(" ", "_").replace("/", "_")


def build_hdfs_dir(hdfs_root, columns, values):
    path = hdfs_root
    for column, value in zip(columns, values):
        path += f"/{column}={safe_name(value)}"
    return path


class PartitionWriter:
    def __init__(self, values, hdfs_root):
        self.values = values
        self.hdfs_dir = self.build_hdfs_dir(hdfs_root)
        self.local_path = Path(tempfile.gettempdir()) / (
            "customers-" + "-".join(safe_name(v) for v in values) + ".csv"
        )
        self.handle = self.local_path.open("w", encoding="utf-8", newline="")
        self.writer = None
        self.record_count = 0
        self.purchase_sum = 0.0
        self.salary_sum = 0.0
        self.age_min = None
        self.age_max = None
        self.segments = set()
        self.file_path = f"{self.hdfs_dir}/customers.csv"
        self.total_size_bytes = 0

    def build_hdfs_dir(self, hdfs_root):
        return build_hdfs_dir(hdfs_root, PARTITION_COLUMNS, self.values)

    def append(self, row, fieldnames):
        if self.writer is None:
            self.writer = csv.DictWriter(self.handle, fieldnames=fieldnames)
            self.writer.writeheader()
        self.writer.writerow(row)
        self.record_count += 1
        self.purchase_sum += float(row["purchase_amount"])
        self.salary_sum += float(row["salary"])
        age = int(row["age"])
        self.age_min = age if self.age_min is None else min(self.age_min, age)
        self.age_max = age if self.age_max is None else max(self.age_max, age)
        self.segments.add(row["segment"])

    def close_and_upload(self, dry_run=False):
        self.handle.close()
        if self.record_count == 0:
            self.local_path.unlink(missing_ok=True)
            return
        if not dry_run:
            hdfs_mkdir(self.hdfs_dir)
            hdfs_put(self.local_path, self.file_path)
            self.total_size_bytes = hdfs_size(self.file_path)
            self.local_path.unlink(missing_ok=True)
        else:
            self.total_size_bytes = self.local_path.stat().st_size
        log(f"partition={self.values} records={self.record_count} path={self.hdfs_dir}")

    def hbase_row(self):
        return build_hbase_row(self.values, [self], len(PARTITION_COLUMNS), self.hdfs_dir)


def build_hbase_row(values, writers, depth, hdfs_dir):
    columns = PARTITION_COLUMNS[:depth]
    prefix_values = values[:depth]
    predicates = [f"{column}={value}" for column, value in zip(columns, prefix_values)]
    rowkey = "partition|layout=partitions|" + "|".join(predicates)
    record_count = sum(writer.record_count for writer in writers)
    total_size_bytes = sum(writer.total_size_bytes for writer in writers)
    file_paths = []
    segments = set()
    age_min = None
    age_max = None
    purchase_sum = 0.0
    salary_sum = 0.0

    for writer in writers:
        file_paths.append(writer.file_path)
        segments.update(writer.segments)
        purchase_sum += writer.purchase_sum
        salary_sum += writer.salary_sum
        age_min = writer.age_min if age_min is None else min(age_min, writer.age_min)
        age_max = writer.age_max if age_max is None else max(age_max, writer.age_max)

    hbase_columns = {
        "metadata:layout": "partitions",
        "metadata:partition_columns": ",".join(columns),
        "metadata:partition_values": ",".join(prefix_values),
        "metadata:record_count": str(record_count),
        "metadata:avg_purchase_amount": f"{purchase_sum / record_count:.2f}",
        "metadata:avg_salary": f"{salary_sum / record_count:.2f}",
        "metadata:age_min": str(age_min),
        "metadata:age_max": str(age_max),
        "metadata:segments": ",".join(sorted(segments)),
        "partition_info:path": hdfs_dir,
        "partition_info:hdfs_path": hdfs_dir,
        "partition_info:file_count": str(len(file_paths)),
        "partition_info:file_paths": ",".join(file_paths),
        "partition_info:total_size_bytes": str(total_size_bytes),
    }

    for column, value in zip(columns, prefix_values):
        hbase_columns[f"metadata:{column}"] = value
        hbase_columns[f"partition_info:{column}"] = value

    return rowkey, hbase_columns


def build_prefix_rows(writers, hdfs_root):
    rows = []
    for depth in range(1, len(PARTITION_COLUMNS) + 1):
        groups = {}
        for writer in writers:
            prefix = writer.values[:depth]
            groups.setdefault(prefix, []).append(writer)
        for prefix, group_writers in sorted(groups.items()):
            hdfs_dir = build_hdfs_dir(hdfs_root, PARTITION_COLUMNS[:depth], prefix)
            rows.append(build_hbase_row(prefix, group_writers, depth, hdfs_dir))
    return rows


def write_hbase(table_name, rows):
    with tempfile.NamedTemporaryFile(mode="w", suffix=".hbase", delete=False) as tmp:
        for rowkey, columns in rows:
            for column, value in sorted(columns.items()):
                tmp.write(f"put '{table_name}', {escape_hbase(rowkey)}, '{column}', {escape_hbase(value)}\n")
        tmp.write("exit\n")
        script_path = tmp.name
    try:
        run_command(["hbase", "shell", script_path])
    finally:
        os.remove(script_path)


def prepare(args):
    input_path = Path(args.local_csv).expanduser().resolve()
    if not input_path.exists():
        raise RuntimeError(f"Input CSV does not exist: {input_path}")

    if args.clean and not args.dry_run:
        hdfs_delete(args.hdfs_root)

    writers = {}
    with input_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        required = set(PARTITION_COLUMNS + ["customer_id", "age", "salary", "purchase_amount", "segment"])
        missing = required.difference(reader.fieldnames or [])
        if missing:
            raise RuntimeError(f"Missing required columns: {sorted(missing)}")

        for row in reader:
            values = tuple(row[column] for column in PARTITION_COLUMNS)
            writer = writers.get(values)
            if writer is None:
                writer = PartitionWriter(values, args.hdfs_root)
                writers[values] = writer
            writer.append(row, reader.fieldnames)

    sorted_writers = sorted(writers.values(), key=lambda item: item.values)
    for writer in sorted_writers:
        writer.close_and_upload(dry_run=args.dry_run)

    rows = build_prefix_rows(sorted_writers, args.hdfs_root)

    if not args.skip_hbase and not args.dry_run:
        write_hbase(args.hbase_table, rows)

    print(f"[RESULT] generated {len(rows)} HBase metadata row(s)")
    for rowkey, columns in rows[:20]:
        print(f"{rowkey} -> {columns['partition_info:path']}")
    if len(rows) > 20:
        print(f"... {len(rows) - 20} more row(s)")


def parse_args():
    parser = argparse.ArgumentParser(description="Prepare customer HDFS partitions and HBase metadata.")
    parser.add_argument("--local-csv", required=True)
    parser.add_argument("--hdfs-root", default="/data/customers/partitions")
    parser.add_argument("--hbase-table", default="partition_metadata")
    parser.add_argument("--clean", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--skip-hbase", action="store_true")
    return parser.parse_args()


def main():
    prepare(parse_args())


if __name__ == "__main__":
    main()
