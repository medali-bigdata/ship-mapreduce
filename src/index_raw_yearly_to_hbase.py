#!/usr/bin/env python3
"""
Index yearly raw GHCN files into HBase with directory-based HDFS layout.

HDFS layout produced:
    {hdfs_output}/year=YYYY/{filename.csv}

HBase row key:
    partition|layout=raw|year=YYYY

partition_info:hdfs_path stores the DIRECTORY path (year=YYYY/), not the file.
The Java InputFormat resolves directories to leaf files via expandToLeafFiles().

Metadata population is a LIGHTWEIGHT scan: no record reading.
Only HDFS directory listing and file size stat are used.
This is architecturally correct because the pruning mechanism only needs
the partition key → HDFS path mapping. Record-level statistics
(count, date range) are not used by the InputFormat.

Timing output (for Table 7):
    [TIMING] upload_seconds          -- HDFS ingestion phase
    [TIMING] hbase_seconds           -- HBase population phase (lightweight)
    [TIMING] total_seconds
"""
import argparse
import os
import subprocess
import tempfile
import time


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


def ensure_hdfs_dir(path):
    run_command(["hdfs", "dfs", "-mkdir", "-p", path])


def upload_local_file(local_path, hdfs_target):
    run_command(["hdfs", "dfs", "-put", "-f", local_path, hdfs_target])


def hdfs_stat_size(path):
    result = run_command(["hdfs", "dfs", "-stat", "%b", path], capture_output=True)
    return int(result.stdout.strip())


def hdfs_list_files(hdfs_dir):
    """Return list of (path, size_bytes) for files directly under hdfs_dir."""
    result = run_command(["hdfs", "dfs", "-ls", hdfs_dir], capture_output=True)
    files = []
    for line in result.stdout.splitlines():
        parts = line.strip().split()
        if len(parts) >= 8 and parts[0].startswith("-"):
            try:
                size = int(parts[4])
                path = parts[-1]
                files.append((path, size))
            except (ValueError, IndexError):
                pass
    return files


def escape_hbase(value):
    if value is None:
        return "''"
    text = str(value)
    text = text.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{text}'"


def list_local_csv_files(local_dir):
    """Return sorted list of local CSV file paths."""
    files = []
    for name in os.listdir(local_dir):
        if name.lower().endswith(".csv"):
            files.append(os.path.join(local_dir, name))
    return sorted(files)


def build_hbase_row(year, hdfs_year_dir, hdfs_file, total_size_bytes):
    """
    Build HBase row for one yearly partition.
    Stores what the pruning mechanism needs:
      - partition key (year)
      - date_min/date_max derived from year (needed by GenericPartitionFilter
        for month-range checks on raw layout — no record reading required)
      - HDFS directory path
    No record-level statistics are collected.
    """
    rowkey = f"partition|layout=raw|year={year}"
    # Derived date bounds — allows GenericPartitionFilter.rawDateRangeContainsMonth()
    # to correctly evaluate month predicates without reading any records.
    date_min = f"{year}0101"
    date_max = f"{year}1231"
    values = {
        "metadata:layout": "raw",
        "metadata:year": year,
        "metadata:partition_columns": "year",
        "metadata:partition_values": year,
        "metadata:date_min": date_min,
        "metadata:date_max": date_max,
        # Directory path — InputFormat expands to leaf files via expandToLeafFiles()
        "partition_info:year": year,
        "partition_info:path": hdfs_year_dir,
        "partition_info:hdfs_path": hdfs_year_dir,
        "partition_info:file_paths": hdfs_file,
        "partition_info:file_count": "1",
        "partition_info:total_size_bytes": str(total_size_bytes),
    }
    return rowkey, values


def build_hbase_shell_script(table_name, rows):
    commands = []
    for rowkey, columns in rows:
        for col, value in columns.items():
            family, qualifier = col.split(":", 1)
            commands.append(
                f"put '{table_name}', {escape_hbase(rowkey)}, "
                f"'{family}:{qualifier}', {escape_hbase(value)}"
            )
    return "\n".join(commands) + "\n"


def recreate_hbase_table(table_name):
    for script_lines, check in [
        ([f"disable '{table_name}';", f"drop '{table_name}';", "exit"], False),
        ([f"create '{table_name}', 'metadata', 'partition_info';", "exit"], True),
    ]:
        with tempfile.NamedTemporaryFile(mode="w", suffix=".hbase", delete=False) as tmp:
            tmp.write("\n".join(script_lines) + "\n")
            tmp_path = tmp.name
        try:
            run_command(["hbase", "shell", tmp_path], check=check)
        except RuntimeError:
            pass
        finally:
            os.remove(tmp_path)


def write_hbase_metadata(table_name, rows, recreate_table=False):
    if recreate_table:
        recreate_hbase_table(table_name)
    script = build_hbase_shell_script(table_name, rows)
    with tempfile.NamedTemporaryFile(mode="w", suffix=".hbase", delete=False) as tmp:
        tmp.write(script)
        tmp.write("exit\n")
        tmp_path = tmp.name
    try:
        run_command(["hbase", "shell", tmp_path])
    finally:
        os.remove(tmp_path)
    log_info(f"HBase write complete: {len(rows)} row(s) → {table_name}")


def upload_phase(local_files, hdfs_output_root):
    """
    Upload each local CSV into year=YYYY/ directory in HDFS.
    Returns list of (year, hdfs_dir, hdfs_file, filename, size) tuples.
    """
    results = []
    for local_path in local_files:
        filename = os.path.basename(local_path)
        year = os.path.splitext(filename)[0]
        hdfs_year_dir = f"{hdfs_output_root}/year={year}"
        hdfs_file = f"{hdfs_year_dir}/{filename}"

        log_info(f"Uploading year={year}: {local_path} → {hdfs_file}")
        ensure_hdfs_dir(hdfs_year_dir)
        upload_local_file(local_path, hdfs_file)
        size = hdfs_stat_size(hdfs_file)
        log_info(f"  Uploaded {size:,} bytes")
        results.append((year, hdfs_year_dir, hdfs_file, filename, size))
    return results


def hbase_phase(uploaded, table_name, recreate_table=False):
    """
    Lightweight metadata population: HDFS directory listing only.
    No record reading. Runs in seconds regardless of file size.
    """
    rows = []
    for (year, hdfs_year_dir, hdfs_file, filename, size) in uploaded:
        row = build_hbase_row(year, hdfs_year_dir, hdfs_file, size)
        rows.append(row)
        log_info(f"Indexed year={year}: dir={hdfs_year_dir}, size={size:,} bytes")

    print(f"[RESULT] Generated {len(rows)} HBase row(s)")
    for rowkey, cols in rows:
        print(f"  rowkey={rowkey}  hdfs_dir={cols['partition_info:hdfs_path']}"
              f"  size={cols['partition_info:total_size_bytes']} bytes")

    write_hbase_metadata(table_name, rows, recreate_table=recreate_table)
    return rows


def reconstruct_uploaded_from_hdfs(local_files, hdfs_output_root):
    """Reconstruct upload list from existing HDFS structure (for --skip-upload)."""
    uploaded = []
    for local_path in local_files:
        filename = os.path.basename(local_path)
        year = os.path.splitext(filename)[0]
        hdfs_year_dir = f"{hdfs_output_root}/year={year}"
        hdfs_file = f"{hdfs_year_dir}/{filename}"
        size = hdfs_stat_size(hdfs_file)
        uploaded.append((year, hdfs_year_dir, hdfs_file, filename, size))
    return uploaded


def parse_args():
    parser = argparse.ArgumentParser(
        description="Upload yearly GHCN CSVs to HDFS (year=YYYY/ layout) and index into HBase."
    )
    parser.add_argument(
        "--local-input", default="/home/u1/ghcn_data",
        help="Local directory containing yearly CSV files (e.g. 2007.csv … 2026.csv)."
    )
    parser.add_argument(
        "--hdfs-output", default="/data/ghcn/raw",
        help="HDFS root where year=YYYY/ directories will be created."
    )
    parser.add_argument(
        "--hbase-table", default="partition_catalog",
        help="HBase metadata table name."
    )
    parser.add_argument(
        "--clean", action="store_true",
        help="Recreate the HBase table before writing."
    )
    parser.add_argument(
        "--skip-upload", action="store_true",
        help="Skip HDFS upload phase (assume files already uploaded)."
    )
    parser.add_argument(
        "--skip-hbase", action="store_true",
        help="Dry run: print rows without writing to HBase."
    )
    return parser.parse_args()


def main():
    args = parse_args()
    local_files = list_local_csv_files(args.local_input)
    if not local_files:
        raise RuntimeError(f"No CSV files found in {args.local_input}")
    log_info(f"Found {len(local_files)} local CSV file(s) in {args.local_input}")

    # ── Phase 1 : HDFS upload ─────────────────────────────────────────────────
    upload_seconds = 0.0
    if not args.skip_upload:
        t0 = time.perf_counter()
        uploaded = upload_phase(local_files, args.hdfs_output)
        upload_seconds = time.perf_counter() - t0
        log_info(f"HDFS upload phase complete in {upload_seconds:.1f}s")
    else:
        log_info("Skipping HDFS upload (--skip-upload). Reconstructing from HDFS...")
        uploaded = reconstruct_uploaded_from_hdfs(local_files, args.hdfs_output)
        log_info(f"Reconstructed {len(uploaded)} partition(s) from HDFS.")

    # ── Phase 2 : HBase lightweight population ────────────────────────────────
    hbase_seconds = 0.0
    if not args.skip_hbase:
        t0 = time.perf_counter()
        hbase_phase(uploaded, args.hbase_table, recreate_table=args.clean)
        hbase_seconds = time.perf_counter() - t0
        log_info(f"HBase population complete in {hbase_seconds:.1f}s")
    else:
        log_info("Skipping HBase write (--skip-hbase).")
        for (year, hdfs_year_dir, hdfs_file, filename, size) in uploaded:
            row = build_hbase_row(year, hdfs_year_dir, hdfs_file, size)
            print(f"  [DRY-RUN] rowkey={row[0]}")

    total_seconds = upload_seconds + hbase_seconds
    print(f"[TIMING] upload_seconds={upload_seconds:.3f}")
    print(f"[TIMING] hbase_seconds={hbase_seconds:.3f}  "
          f"(lightweight: directory listing only, no record scan)")
    print(f"[TIMING] total_seconds={total_seconds:.3f}")


if __name__ == "__main__":
    main()
