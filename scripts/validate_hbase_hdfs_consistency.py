#!/usr/bin/env python3
"""
validate_hbase_hdfs_consistency.py
Cross-validation utility: HBase catalog vs HDFS partition layout.

Detects three categories:
  🔴 Orphan HBase entries  — rowKey in HBase but HDFS path missing
  🟡 Orphan HDFS partitions — partition dir in HDFS but no HBase entry
  ✅ Consistent entries     — present on both sides

Exit codes:
  0 — 100% consistent
  1 — inconsistencies detected

Usage examples:
  python3 scripts/validate_hbase_hdfs_consistency.py --mode yearly
  python3 scripts/validate_hbase_hdfs_consistency.py --mode monthly
  python3 scripts/validate_hbase_hdfs_consistency.py --mode yearly --mode monthly
  python3 scripts/validate_hbase_hdfs_consistency.py --mode all --verbose
  python3 scripts/validate_hbase_hdfs_consistency.py --mode yearly --root /data/ghcn/raw --table partition_catalog
"""
import argparse
import os
import re
import subprocess
import sys
import tempfile
import time


# ── Helpers ───────────────────────────────────────────────────────────────────

def log(msg, quiet=False):
    if not quiet:
        print(f"[INFO] {msg}", flush=True)


def run(args, capture=True, check=False):
    r = subprocess.run(args, text=True, capture_output=capture)
    return r


def hdfs_exists(path):
    r = run(["hdfs", "dfs", "-test", "-e", path])
    return r.returncode == 0


def hdfs_ls(path):
    """Return list of (name, is_dir) entries directly under path."""
    r = run(["hdfs", "dfs", "-ls", path])
    entries = []
    for line in r.stdout.splitlines():
        parts = line.strip().split()
        if len(parts) < 8:
            continue
        is_dir = parts[0].startswith("d")
        name = parts[-1].split("/")[-1]
        entries.append((name, is_dir))
    return entries


# ── HBase scan ────────────────────────────────────────────────────────────────

def hbase_scan(table, rowkey_prefix):
    """
    Scan HBase table for rows whose rowKey starts with rowkey_prefix.
    Returns dict: rowkey -> hdfs_path (from partition_info:hdfs_path or partition_info:path).
    """
    stop_prefix = rowkey_prefix[:-1] + chr(ord(rowkey_prefix[-1]) + 1)
    script = (
        f"scan '{table}', {{"
        f"STARTROW => '{rowkey_prefix}', "
        f"STOPROW => '{stop_prefix}', "
        f"COLUMNS => ['partition_info:hdfs_path', 'partition_info:path']}}\n"
        "exit\n"
    )
    with tempfile.NamedTemporaryFile(mode="w", suffix=".hbase", delete=False) as f:
        f.write(script)
        tmp = f.name

    try:
        r = run(["hbase", "shell", tmp])
    finally:
        os.remove(tmp)

    result = {}
    current_rowkey = None
    # HBase shell output format:
    #  partition|layout=raw|year=2005    column=partition_info:hdfs_path, ... value=/data/ghcn/raw/year=2005
    for line in r.stdout.splitlines():
        line = line.strip()
        # Line starting a new row
        m_row = re.match(r'^(\S.*?)\s+column=(partition_info:(?:hdfs_path|path)),.*value=(.+)$', line)
        if m_row:
            current_rowkey = m_row.group(1).strip()
            hdfs_path = m_row.group(3).strip()
            # Only store the first occurrence (hdfs_path takes priority over path)
            if current_rowkey not in result:
                result[current_rowkey] = hdfs_path
            continue
        # Continuation line (same row, different column)
        m_cont = re.match(r'^column=(partition_info:(?:hdfs_path|path)),.*value=(.+)$', line)
        if m_cont and current_rowkey:
            col = m_cont.group(1)
            val = m_cont.group(2).strip()
            if col == "partition_info:hdfs_path":  # prefer hdfs_path
                result[current_rowkey] = val

    return result


# ── HDFS partition scan ───────────────────────────────────────────────────────

def scan_hdfs_yearly(hdfs_root):
    """
    List year=YYYY directories under hdfs_root.
    Returns dict: expected_rowkey -> hdfs_path
    """
    partitions = {}
    entries = hdfs_ls(hdfs_root)
    for name, is_dir in entries:
        if is_dir and name.startswith("year="):
            year = name[len("year="):]
            rowkey = f"partition|layout=raw|year={year}"
            partitions[rowkey] = f"{hdfs_root}/{name}"
    return partitions


def scan_hdfs_monthly(hdfs_root):
    """
    List year=YYYY/month=MM directories under hdfs_root.
    Returns dict: expected_rowkey -> hdfs_path
    """
    partitions = {}
    year_entries = hdfs_ls(hdfs_root)
    for year_name, is_dir in year_entries:
        if not (is_dir and year_name.startswith("year=")):
            continue
        year = year_name[len("year="):]
        year_path = f"{hdfs_root}/{year_name}"
        month_entries = hdfs_ls(year_path)
        for month_name, is_dir2 in month_entries:
            if not (is_dir2 and month_name.startswith("month=")):
                continue
            month = month_name[len("month="):]
            rowkey = f"partition|layout=partitions|year={year}|month={month}"
            partitions[rowkey] = f"{year_path}/{month_name}"
    return partitions


# ── Consistency check ─────────────────────────────────────────────────────────

def check_consistency(mode_label, hbase_rows, hdfs_partitions, max_display, verbose, quiet):
    """
    Compare HBase entries vs HDFS partitions.
    hbase_rows     : dict rowkey -> hdfs_path  (from HBase)
    hdfs_partitions: dict rowkey -> hdfs_path  (from HDFS scan)
    Returns: (n_consistent, n_orphan_hbase, n_orphan_hdfs)
    """
    all_keys = set(hbase_rows) | set(hdfs_partitions)
    consistent   = []
    orphan_hbase = []   # in HBase, missing in HDFS
    orphan_hdfs  = []   # in HDFS, missing in HBase

    for key in sorted(all_keys):
        in_hbase = key in hbase_rows
        in_hdfs  = key in hdfs_partitions

        if in_hbase and in_hdfs:
            # Extra check: does the HDFS path stored in HBase actually exist?
            stored_path = hbase_rows[key]
            if hdfs_exists(stored_path):
                consistent.append((key, stored_path))
            else:
                orphan_hbase.append((key, stored_path, "HBase path no longer exists in HDFS"))
        elif in_hbase and not in_hdfs:
            stored_path = hbase_rows[key]
            if hdfs_exists(stored_path):
                # Path exists in HDFS but is not in the expected partition tree structure
                orphan_hbase.append((key, stored_path, "not in expected partition tree"))
            else:
                orphan_hbase.append((key, stored_path, "HDFS path missing"))
        else:  # in HDFS, not in HBase
            orphan_hdfs.append((key, hdfs_partitions[key]))

    n_total      = len(all_keys)
    n_consistent = len(consistent)
    n_ob         = len(orphan_hbase)
    n_oh         = len(orphan_hdfs)
    pct          = 100.0 * n_consistent / n_total if n_total else 100.0

    # ── Report ──
    sep = "─" * 60
    print(f"\n{sep}")
    print(f"  CATALOG CONSISTENCY — {mode_label.upper()}")
    print(sep)
    print(f"  HBase entries scanned  : {len(hbase_rows):>6}")
    print(f"  HDFS partitions found  : {len(hdfs_partitions):>6}")
    print(f"  ✅ Consistent          : {n_consistent:>6}  ({pct:.1f}%)")
    print(f"  🔴 Orphan HBase        : {n_ob:>6}  (HBase entry → HDFS path missing)")
    print(f"  🟡 Orphan HDFS         : {n_oh:>6}  (HDFS partition not in HBase)")
    print(sep)

    if n_ob > 0:
        print(f"\n  🔴 Orphan HBase entries (first {min(n_ob, max_display)}/{n_ob}):")
        for key, path, reason in orphan_hbase[:max_display]:
            print(f"     [{reason}]")
            print(f"       rowKey : {key}")
            print(f"       path   : {path}")
        if n_ob > max_display:
            print(f"     … and {n_ob - max_display} more.")

    if n_oh > 0:
        print(f"\n  🟡 Orphan HDFS partitions (first {min(n_oh, max_display)}/{n_oh}):")
        for key, path in orphan_hdfs[:max_display]:
            print(f"       expected rowKey : {key}")
            print(f"       HDFS path       : {path}")
        if n_oh > max_display:
            print(f"     … and {n_oh - max_display} more.")

    if verbose and n_consistent > 0:
        print(f"\n  ✅ Consistent entries ({n_consistent}):")
        for key, path in consistent:
            print(f"       {key}  →  {path}")

    print()
    return n_consistent, n_ob, n_oh


# ── Main ──────────────────────────────────────────────────────────────────────

def parse_args():
    parser = argparse.ArgumentParser(
        description="Cross-validate HBase catalog against HDFS partition layout."
    )
    parser.add_argument(
        "--mode", choices=["yearly", "monthly", "all"], default="all",
        help="Validation mode: yearly, monthly, or all (default: all)."
    )
    parser.add_argument(
        "--table", default="partition_catalog",
        help="HBase table name (default: partition_catalog)."
    )
    parser.add_argument(
        "--root-yearly", default="/data/ghcn/raw",
        help="HDFS root for yearly partitions (default: /data/ghcn/raw)."
    )
    parser.add_argument(
        "--root-monthly", default="/data/ghcn/partitions",
        help="HDFS root for monthly partitions (default: /data/ghcn/partitions)."
    )
    parser.add_argument(
        "--max-display", type=int, default=20,
        help="Max inconsistencies to display per category (default: 20)."
    )
    parser.add_argument(
        "--verbose", action="store_true",
        help="Also list all consistent entries."
    )
    parser.add_argument(
        "--quiet", action="store_true",
        help="Suppress [INFO] progress messages; show only the final report."
    )
    return parser.parse_args()


def main():
    args = parse_args()
    t_start = time.time()

    total_inconsistencies = 0
    run_yearly  = args.mode in ("yearly",  "all")
    run_monthly = args.mode in ("monthly", "all")

    # ── Yearly ────────────────────────────────────────────────────────────────
    if run_yearly:
        log(f"Scanning HBase table '{args.table}' — yearly layout …", args.quiet)
        hbase_yearly = hbase_scan(args.table, "partition|layout=raw|year=")
        log(f"  {len(hbase_yearly)} yearly rowKey(s) found in HBase.", args.quiet)

        log(f"Scanning HDFS yearly partitions under {args.root_yearly} …", args.quiet)
        hdfs_yearly = scan_hdfs_yearly(args.root_yearly)
        log(f"  {len(hdfs_yearly)} year= directories found in HDFS.", args.quiet)

        nc, nob, noh = check_consistency(
            "yearly (layout=raw)",
            hbase_yearly, hdfs_yearly,
            args.max_display, args.verbose, args.quiet
        )
        total_inconsistencies += nob + noh

    # ── Monthly ───────────────────────────────────────────────────────────────
    if run_monthly:
        log(f"Scanning HBase table '{args.table}' — monthly layout …", args.quiet)
        hbase_monthly = hbase_scan(args.table, "partition|layout=partitions|year=")
        log(f"  {len(hbase_monthly)} monthly rowKey(s) found in HBase.", args.quiet)

        log(f"Scanning HDFS monthly partitions under {args.root_monthly} …", args.quiet)
        hdfs_monthly = scan_hdfs_monthly(args.root_monthly)
        log(f"  {len(hdfs_monthly)} month= directories found in HDFS.", args.quiet)

        nc, nob, noh = check_consistency(
            "monthly (layout=partitions)",
            hbase_monthly, hdfs_monthly,
            args.max_display, args.verbose, args.quiet
        )
        total_inconsistencies += nob + noh

    # ── Summary ───────────────────────────────────────────────────────────────
    elapsed = time.time() - t_start
    print(f"{'═' * 60}")
    if total_inconsistencies == 0:
        print(f"  RESULT  ✅  Catalog 100% consistent  ({elapsed:.1f}s)")
    else:
        print(f"  RESULT  🔴  {total_inconsistencies} inconsistency(-ies) detected  ({elapsed:.1f}s)")
    print(f"{'═' * 60}\n")

    sys.exit(0 if total_inconsistencies == 0 else 1)


if __name__ == "__main__":
    main()
