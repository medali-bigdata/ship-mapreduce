#!/usr/bin/env python3
import argparse
import os
import subprocess
import tempfile
from pathlib import Path


VENDOR_INDEX = 0
PICKUP_DATETIME_INDEX = 1
TRIP_DISTANCE_INDEX = 4
PICKUP_ZONE_INDEX = 7
FARE_AMOUNT_INDEX = 10
TIP_AMOUNT_INDEX = 13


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


def parse_record(line):
    if not line.strip() or line.startswith("VendorID,"):
        return None

    fields = line.rstrip("\n").split(",", -1)
    if len(fields) <= TIP_AMOUNT_INDEX:
        return None

    pickup_dt = fields[PICKUP_DATETIME_INDEX].strip()
    if len(pickup_dt) < 7:
        return None

    year = pickup_dt[0:4]
    month = pickup_dt[5:7]
    if not year.isdigit() or not month.isdigit():
        return None

    return {
        "line": line if line.endswith("\n") else line + "\n",
        "year": year,
        "month": month,
        "vendor": fields[VENDOR_INDEX].strip(),
        "pickup_date": pickup_dt[0:10],
        "pickup_zone": fields[PICKUP_ZONE_INDEX].strip(),
    }


def format_bytes(size_bytes):
    units = ["B", "KB", "MB", "GB", "TB"]
    size = float(size_bytes)
    for unit in units:
        if size < 1024.0 or unit == units[-1]:
            return f"{size:.1f}{unit}"
        size /= 1024.0
    return f"{size_bytes}B"


class PartitionWriter:
    def __init__(self, key, hdfs_dir, file_name, layout, partition_columns):
        self.key = key
        self.hdfs_dir = hdfs_dir
        self.file_name = file_name
        self.layout = layout
        self.partition_columns = partition_columns
        self.local_path = Path(tempfile.gettempdir()) / f"taxi-{layout}-{'-'.join(key)}.csv"
        self.handle = self.local_path.open("w", encoding="utf-8")
        self.record_count = 0
        self.date_min = None
        self.date_max = None
        self.vendors = set()
        self.pickup_zones = set()
        self.hdfs_file = f"{hdfs_dir}/{file_name}"
        self.total_size_bytes = 0

    def append(self, record):
        self.handle.write(record["line"])
        self.record_count += 1
        self.vendors.add(record["vendor"])
        self.pickup_zones.add(record["pickup_zone"])
        pickup_date = record["pickup_date"]
        if self.date_min is None or pickup_date < self.date_min:
            self.date_min = pickup_date
        if self.date_max is None or pickup_date > self.date_max:
            self.date_max = pickup_date

    def close_and_upload(self, dry_run=False):
        self.handle.close()
        if self.record_count == 0:
            self.local_path.unlink(missing_ok=True)
            return

        if not dry_run:
            hdfs_mkdir(self.hdfs_dir)
            hdfs_put(self.local_path, self.hdfs_file)
            self.total_size_bytes = hdfs_size(self.hdfs_file)
            self.local_path.unlink(missing_ok=True)
        else:
            self.total_size_bytes = self.local_path.stat().st_size

        log(
            f"{self.layout} partition {self.key}: records={self.record_count}, "
            f"size={format_bytes(self.total_size_bytes)}, path={self.hdfs_file}"
        )

    def hbase_row(self):
        columns = self.partition_columns.split(",")
        values = list(self.key)
        predicates = [f"{column}={value}" for column, value in zip(columns, values)]
        rowkey = f"partition|layout={self.layout}|" + "|".join(predicates)

        hbase_columns = {
            "metadata:layout": self.layout,
            "metadata:partition_columns": self.partition_columns,
            "metadata:partition_values": ",".join(values),
            "metadata:record_count": str(self.record_count),
            "metadata:date_min": self.date_min or "",
            "metadata:date_max": self.date_max or "",
            "metadata:vendors": ",".join(sorted(self.vendors)),
            "metadata:pickup_zones": ",".join(sorted(self.pickup_zones)),
            "partition_info:path": self.hdfs_file if self.layout == "raw" else self.hdfs_dir,
            "partition_info:hdfs_path": self.hdfs_file if self.layout == "raw" else self.hdfs_dir,
            "partition_info:file_count": "1",
            "partition_info:file_paths": self.hdfs_file,
            "partition_info:total_size_bytes": str(self.total_size_bytes),
        }

        for column, value in zip(columns, values):
            hbase_columns[f"metadata:{column}"] = value
            hbase_columns[f"partition_info:{column}"] = value

        return rowkey, hbase_columns


def build_hbase_script(table_name, rows):
    commands = []
    for rowkey, columns in rows:
        for column, value in sorted(columns.items()):
            commands.append(
                f"put '{table_name}', {escape_hbase(rowkey)}, '{column}', {escape_hbase(value)}"
            )
    return "\n".join(commands) + "\n"


def write_hbase(table_name, rows):
    script = build_hbase_script(table_name, rows)
    with tempfile.NamedTemporaryFile(mode="w", suffix=".hbase", delete=False) as tmp:
        tmp.write(script)
        tmp.write("exit\n")
        script_path = tmp.name

    try:
        run_command(["hbase", "shell", script_path])
    finally:
        os.remove(script_path)


def year_file_name(year, anonymous):
    if anonymous:
        return f"file-{int(year) % 100:02d}.csv"
    return f"{year}.csv"


def get_or_create_writer(writers, record, args, layout):
    if layout == "raw":
        key = (record["year"],)
        hdfs_dir = args.raw_hdfs_root
        file_name = year_file_name(record["year"], args.anonymous_year_files)
        partition_columns = "year"
    elif layout == "partitions":
        if args.include_vendor:
            key = (record["year"], record["month"], record["vendor"])
            hdfs_dir = (
                f"{args.partition_hdfs_root}/year={record['year']}/"
                f"month={record['month']}/vendor={record['vendor']}"
            )
            file_name = f"taxi-{record['year']}-{record['month']}-vendor-{record['vendor']}.csv"
            partition_columns = "year,month,vendor"
        else:
            key = (record["year"], record["month"])
            hdfs_dir = f"{args.partition_hdfs_root}/year={record['year']}/month={record['month']}"
            file_name = f"taxi-{record['year']}-{record['month']}.csv"
            partition_columns = "year,month"
    else:
        raise ValueError(f"Unsupported layout: {layout}")

    writer_key = (layout,) + key
    if writer_key not in writers:
        writers[writer_key] = PartitionWriter(key, hdfs_dir, file_name, layout, partition_columns)
    return writers[writer_key]


def selected_layouts(layout):
    if layout == "both":
        return ["raw", "partitions"]
    return [layout]


def prepare(args):
    input_path = Path(args.local_csv).expanduser().resolve()
    if not input_path.exists():
        raise RuntimeError(f"Input CSV does not exist: {input_path}")

    if args.clean and not args.dry_run:
        for path in {args.raw_hdfs_root, args.partition_hdfs_root}:
            hdfs_delete(path)

    writers = {}
    layouts = selected_layouts(args.layout)
    log(f"Reading {input_path}")

    with input_path.open("r", encoding="utf-8", errors="replace") as handle:
        for line in handle:
            record = parse_record(line)
            if record is None:
                continue
            for layout in layouts:
                writer = get_or_create_writer(writers, record, args, layout)
                writer.append(record)

    if not writers:
        raise RuntimeError("No valid Taxi CSV records were found.")

    rows = []
    for writer in sorted(writers.values(), key=lambda item: (item.layout, item.key)):
        writer.close_and_upload(dry_run=args.dry_run)
        rows.append(writer.hbase_row())

    if not args.skip_hbase and not args.dry_run:
        write_hbase(args.hbase_table, rows)

    log(f"Generated {len(rows)} HBase metadata row(s).")
    for rowkey, columns in rows:
        print(
            f"rowkey={rowkey} "
            f"path={columns['partition_info:path']} "
            f"records={columns['metadata:record_count']} "
            f"size={columns['partition_info:total_size_bytes']}"
        )


def parse_args():
    parser = argparse.ArgumentParser(
        description="Prepare NYC Taxi HDFS layouts and HBase partition metadata."
    )
    parser.add_argument("--local-csv", required=True, help="Local TLC yellow taxi CSV file.")
    parser.add_argument(
        "--layout",
        choices=["raw", "partitions", "both"],
        default="both",
        help="Write yearly raw files, monthly partitions, or both.",
    )
    parser.add_argument("--raw-hdfs-root", default="/data/nyc_taxi/raw")
    parser.add_argument("--partition-hdfs-root", default="/data/nyc_taxi/partitions")
    parser.add_argument("--hbase-table", default="partition_metadata")
    parser.add_argument(
        "--anonymous-year-files",
        action="store_true",
        help="Name yearly files file-25.csv instead of 2025.csv to prove HBase owns the mapping.",
    )
    parser.add_argument(
        "--include-vendor",
        action="store_true",
        help="Add vendor as a third partition level: year,month,vendor.",
    )
    parser.add_argument("--clean", action="store_true", help="Delete Taxi HDFS target roots first.")
    parser.add_argument("--dry-run", action="store_true", help="Do not write HDFS/HBase.")
    parser.add_argument("--skip-hbase", action="store_true", help="Only write HDFS files.")
    return parser.parse_args()


def main():
    prepare(parse_args())


if __name__ == "__main__":
    main()
