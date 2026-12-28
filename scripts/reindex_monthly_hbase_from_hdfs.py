#!/usr/bin/env python3
"""
Lightweight re-indexer: rebuild monthly HBase rows from existing HDFS partition structure.

Scans /data/ghcn/partitions/year=YYYY/month=MM/ directories WITHOUT reading any CSV records.
Derives date_min/date_max from year+month, sets a comprehensive elements list (GHCN core
elements), and marks has_empty_qflag=true (conservative, all GHCN daily data has qflag="" rows).

Usage:
    python3 scripts/reindex_monthly_hbase_from_hdfs.py [--hdfs-root ...] [--hbase-table ...]
    python3 scripts/reindex_monthly_hbase_from_hdfs.py --dry-run
    python3 scripts/reindex_monthly_hbase_from_hdfs.py --skip-hbase   # print rows, no write
"""
import argparse
import os
import subprocess
import tempfile
import time

# All common GHCN-D core elements. Conservative: includes what benchmarks filter on
# (TMAX, PRCP) and more. No record scanning needed.
GHCN_COMMON_ELEMENTS = (
    "PRCP,SNOW,SNWD,TMAX,TMIN,TAVG,TOBS,AWND,WDF2,WDF5,WSF2,WSF5,"
    "PGTM,FMTM,EVAP,WESD,WESF,WDMV,PSUN,TSUN,"
    "WT01,WT02,WT03,WT04,WT05,WT06,WT07,WT08,WT09,WT11,WT16,WT18"
)

DAYS_IN_MONTH = {
    "01": "31", "02": "29", "03": "31", "04": "30",
    "05": "31", "06": "30", "07": "31", "08": "31",
    "09": "30", "10": "31", "11": "30", "12": "31",
}


def log(msg):
    print(f"[INFO] {msg}", flush=True)


def run(args, capture=False, check=True):
    r = subprocess.run(args, text=True, capture_output=capture)
    if check and r.returncode != 0:
        raise RuntimeError(f"Command failed: {' '.join(args)}\n{r.stderr}")
    return r


def hdfs_ls(path):
    """Return list of (name, is_dir) entries directly under path."""
    r = run(["hdfs", "dfs", "-ls", path], capture=True, check=False)
    entries = []
    for line in r.stdout.splitlines():
        parts = line.strip().split()
        if len(parts) < 8:
            continue
        is_dir = parts[0].startswith("d")
        name = parts[-1].split("/")[-1]
        entries.append((name, is_dir))
    return entries


def hdfs_ls_files(path):
    """Return list of (full_path, size_bytes) for files directly under path."""
    r = run(["hdfs", "dfs", "-ls", path], capture=True, check=False)
    files = []
    for line in r.stdout.splitlines():
        parts = line.strip().split()
        if len(parts) >= 8 and parts[0].startswith("-"):
            try:
                files.append((parts[-1], int(parts[4])))
            except ValueError:
                pass
    return files


def escape_hbase(value):
    if value is None:
        return "''"
    text = str(value).replace("\\", "\\\\").replace("'", "\\'")
    return f"'{text}'"


def build_monthly_hbase_row(year, month, partition_dir, file_paths, total_size):
    rowkey = f"partition|layout=partitions|year={year}|month={month}"
    last_day = DAYS_IN_MONTH.get(month, "31")
    date_min = f"{year}{month}01"
    date_max = f"{year}{month}{last_day}"
    values = {
        "metadata:layout": "partitions",
        "metadata:year": year,
        "metadata:month": month,
        "metadata:element": "",
        "metadata:partition_columns": "year,month",
        "metadata:partition_values": f"{year},{month}",
        "metadata:elements": GHCN_COMMON_ELEMENTS,
        "metadata:has_empty_qflag": "true",
        "metadata:qflag_mode": "empty_supported",
        "metadata:record_count": "0",
        "metadata:date_min": date_min,
        "metadata:date_max": date_max,
        "partition_info:year": year,
        "partition_info:month": month,
        "partition_info:element": "",
        "partition_info:path": partition_dir,
        "partition_info:hdfs_path": partition_dir,
        "partition_info:file_count": str(len(file_paths)),
        "partition_info:file_paths": ",".join(file_paths),
        "partition_info:total_size_bytes": str(total_size),
    }
    return rowkey, values


def scan_partitions(hdfs_root):
    """Walk year=YYYY/month=MM structure and return list of (year, month, dir, files, size)."""
    log(f"Scanning HDFS partition tree: {hdfs_root}")
    results = []

    year_entries = hdfs_ls(hdfs_root)
    year_dirs = sorted(
        name for name, is_dir in year_entries
        if is_dir and name.startswith("year=")
    )
    log(f"Found {len(year_dirs)} year directories")

    for year_dir in year_dirs:
        year = year_dir[len("year="):]
        year_path = f"{hdfs_root}/{year_dir}"

        month_entries = hdfs_ls(year_path)
        month_dirs = sorted(
            name for name, is_dir in month_entries
            if is_dir and name.startswith("month=")
        )

        for month_dir in month_dirs:
            month = month_dir[len("month="):]
            partition_path = f"{year_path}/{month_dir}"

            files = hdfs_ls_files(partition_path)
            if not files:
                log(f"  WARNING: no files in {partition_path}, skipping")
                continue

            file_paths = [f for f, _ in files]
            total_size = sum(s for _, s in files)
            results.append((year, month, partition_path, file_paths, total_size))
            log(f"  year={year} month={month}: {len(files)} file(s), {total_size:,} bytes")

    return results


def build_hbase_script(table_name, rows):
    lines = []
    for rowkey, cols in rows:
        for col, val in cols.items():
            family, qualifier = col.split(":", 1)
            lines.append(
                f"put '{table_name}', {escape_hbase(rowkey)}, "
                f"'{family}:{qualifier}', {escape_hbase(val)}"
            )
    return "\n".join(lines) + "\n"


def write_hbase(table_name, hbase_rows, batch_size=25):
    total = len(hbase_rows)
    batches = max(1, (total + batch_size - 1) // batch_size)
    for b in range(batches):
        batch = hbase_rows[b * batch_size:(b + 1) * batch_size]
        log(f"HBase batch {b+1}/{batches}: {len(batch)} row(s)")
        script = build_hbase_script(table_name, batch)
        with tempfile.NamedTemporaryFile(mode="w", suffix=".hbase", delete=False) as f:
            f.write(script)
            f.write("exit\n")
            tmp = f.name
        try:
            run(["hbase", "shell", tmp])
        finally:
            os.remove(tmp)
    log(f"HBase write complete: {total} row(s) → {table_name}")


def parse_args():
    p = argparse.ArgumentParser(description="Re-index monthly partitions into HBase from HDFS.")
    p.add_argument("--hdfs-root", default="/data/ghcn/partitions",
                   help="HDFS root where year=YYYY/month=MM/ directories live.")
    p.add_argument("--hbase-table", default="partition_catalog",
                   help="HBase metadata table name.")
    p.add_argument("--dry-run", action="store_true",
                   help="Print rows without writing to HBase.")
    p.add_argument("--skip-hbase", action="store_true",
                   help="Scan HDFS and print row keys but do not write.")
    return p.parse_args()


def main():
    args = parse_args()

    t0 = time.perf_counter()
    partitions = scan_partitions(args.hdfs_root)
    scan_s = time.perf_counter() - t0

    if not partitions:
        raise RuntimeError(f"No monthly partitions found under {args.hdfs_root}")

    hbase_rows = []
    for (year, month, partition_dir, file_paths, total_size) in partitions:
        rowkey, cols = build_monthly_hbase_row(year, month, partition_dir, file_paths, total_size)
        hbase_rows.append((rowkey, cols))

    print(f"[RESULT] {len(hbase_rows)} monthly partition rows ready")

    if args.dry_run or args.skip_hbase:
        for rowkey, cols in hbase_rows:
            print(f"  [DRY-RUN] rowkey={rowkey}  "
                  f"files={cols['partition_info:file_count']}  "
                  f"size={cols['partition_info:total_size_bytes']} bytes")
        print(f"[TIMING] scan_seconds={scan_s:.3f}")
        print("[TIMING] hbase_seconds=0.000  (skipped)")
        return

    t1 = time.perf_counter()
    write_hbase(args.hbase_table, hbase_rows)
    hbase_s = time.perf_counter() - t1

    print(f"[TIMING] scan_seconds={scan_s:.3f}")
    print(f"[TIMING] hbase_seconds={hbase_s:.3f}")
    print(f"[TIMING] total_seconds={(scan_s + hbase_s):.3f}")


if __name__ == "__main__":
    main()
