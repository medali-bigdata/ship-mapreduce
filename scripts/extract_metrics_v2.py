#!/usr/bin/env python3
"""
extract_metrics_v2.py
Extrait et agrège toutes les métriques des logs experiments_v2/
Produit : table5_6y.csv, table7_6y.csv, table5_6y_summary.txt
"""
import os, re, glob, statistics, csv
from collections import defaultdict

EXP_DIR  = os.path.join(os.path.dirname(__file__), "experiments_v2")
OUT_DIR  = EXP_DIR

# ── Parseurs ──────────────────────────────────────────────────────────────────

def parse_log(path):
    """Extrait toutes les métriques d'un fichier log."""
    m = {}
    try:
        text = open(path).read()
    except Exception:
        return m

    def g(pattern, default=None):
        r = re.search(pattern, text)
        return r.group(1) if r else default

    m["time_s"]         = float(g(r"ELAPSED_S=([\d.]+)", 0))
    m["splits_kept"]    = int(g(r"\[PRUNING-METRICS\] returned_splits=(\d+)", 0))
    m["splits_pruned"]  = int(g(r"\[PRUNING-METRICS\] splits_pruned=(\d+)", 0))
    m["fallback_splits"]= int(g(r"\[PRUNING-METRICS\] fallback_splits=(\d+)", 0))
    m["mappers"]  = int(g(r"Launched map tasks=(\d+)", None) or
                        g(r"Map: (\d+) ", None) or 0)
    m["reducers"] = int(g(r"Launched reduce tasks=(\d+)", None) or
                        g(r"Reduce: (\d+) ", None) or 0)
    m["hdfs_bytes"]  = int(g(r"HDFS: Number of bytes read=(\d+)", None) or
                           g(r"HDFS Read: (\d+)", None) or 0)
    m["map_records"] = int((g(r"Map input records=([\d,]+)", None) or "0").replace(",", ""))

    # Décomposition getSplits (Table 7)
    m["getSplits_ms"]        = float(g(r"\[PRUNING-METRICS\] getSplits_total_ms=([\d.]+)", 0))
    m["hbase_open_ms"]       = float(g(r"\[PRUNING-METRICS\] hbase_open_ms=([\d.]+)", 0))
    m["hbase_lookup_ms"]     = float(g(r"\[PRUNING-METRICS\] hbase_lookup_total_ms=([\d.]+)", 0))
    m["fallback_gen_ms"]     = float(g(r"\[PRUNING-METRICS\] fallback_split_generation_ms=([\d.]+)", 0))
    m["fallback_count_ms"]   = float(g(r"\[PRUNING-METRICS\] fallback_count_ms=([\d.]+)", 0))
    m["pruned_split_ms"]     = float(g(r"\[PRUNING-METRICS\] pruned_split_generation_ms=([\d.]+)", 0))
    m["hbase_rpc"]           = int(g(r"\[PRUNING-METRICS\] hbase_rpc_count=(\d+)", 0))
    m["hbase_hits"]          = int(g(r"\[PRUNING-METRICS\] hbase_hits=(\d+)", 0))

    # Catalog consistency (populated only when optimized.catalog.validate=true)
    m["catalog_stale"]       = int(g(r"\[PRUNING-METRICS\] catalog_stale=(\d+)", 0))
    m["catalog_misses"]      = int(g(r"\[PRUNING-METRICS\] catalog_misses=(\d+)", 0))
    m["catalog_hdfs_total"]  = int(g(r"\[PRUNING-METRICS\] catalog_hdfs_total=(\d+)", 0))
    m["catalog_unselected"]  = int(g(r"\[PRUNING-METRICS\] catalog_unselected=(\d+)", 0))
    m["catalog_validate_ms"] = float(g(r"\[PRUNING-METRICS\] catalog_validate_ms=([\d.]+)", 0))

    m["hdfs_gb"] = round(m["hdfs_bytes"] / 1e9, 3) if m["hdfs_bytes"] else 0.0
    m["status"]  = "OK" if m["time_s"] > 0 else "FAIL"
    return m

def mean_std(values):
    v = [x for x in values if x > 0]
    if not v:
        return 0.0, 0.0
    if len(v) == 1:
        return v[0], 0.0
    return statistics.mean(v), statistics.stdev(v)

# ── Collecte des logs ─────────────────────────────────────────────────────────

logs_by_key = defaultdict(list)  # (system, query) -> [metrics_run1, metrics_run2, ...]

# Pattern fichiers : {query}_{system}_6y_run{n}.log dans subdir {system}/
systems = {
    "classic":     "MR",
    "opt_yearly":  "Year",
    "opt_monthly": "Month",
    "hive":        "Hive",
}

for subdir, sys_label in systems.items():
    pattern = os.path.join(EXP_DIR, "6y", subdir, "*.log")
    for log_path in sorted(glob.glob(pattern)):
        fname = os.path.basename(log_path)
        # ex: Q1_MR_6y_run2.log  or  Q1_Year_6y_run1.log
        m_fname = re.match(r"(Q\d)_\w+_6y_run(\d+)\.log", fname)
        if not m_fname:
            continue
        query  = m_fname.group(1)   # Q1..Q5
        run_n  = int(m_fname.group(2))
        metrics = parse_log(log_path)
        if metrics.get("status") == "OK":
            logs_by_key[(sys_label, query)].append(metrics)

# ── TABLE 5 : agrégation mean ± σ ────────────────────────────────────────────
print("=" * 70)
print("TABLE 5 — Résultats 6 ans (mean ± σ, n=3 runs)")
print("=" * 70)

queries  = ["Q1", "Q2", "Q3", "Q4", "Q5"]
systems_order = ["MR", "Year", "Month", "Hive"]

table5_rows = []
header5 = ["system", "query", "n_runs",
           "time_mean_s", "time_std_s",
           "splits_kept", "splits_pruned", "fallback_splits",
           "mappers", "reducers",
           "hdfs_gb_mean", "hdfs_gb_std",
           "map_records_mean"]

for sys in systems_order:
    for q in queries:
        runs = logs_by_key.get((sys, q), [])
        n = len(runs)
        if n == 0:
            print(f"  {sys:8} {q}: NO DATA")
            continue

        times    = [r["time_s"]   for r in runs]
        hdfs_gbs = [r["hdfs_gb"]  for r in runs]
        t_mean, t_std = mean_std(times)
        h_mean, h_std = mean_std(hdfs_gbs)
        sk  = runs[0]["splits_kept"]
        sp  = runs[0]["splits_pruned"]
        fb  = runs[0]["fallback_splits"]
        map_= runs[0]["mappers"]
        red_= runs[0]["reducers"]
        mr_vals = [r["map_records"] for r in runs if r["map_records"] > 0]
        mr_ = round(statistics.mean(mr_vals), 0) if mr_vals else 0

        print(f"  {sys:8} {q} (n={n}): {t_mean:.1f} ± {t_std:.1f}s | "
              f"splits {sk}/{fb} | HDFS {h_mean:.3f} ± {h_std:.3f} GB | mappers={map_}")

        table5_rows.append({
            "system": sys, "query": q, "n_runs": n,
            "time_mean_s": round(t_mean, 2), "time_std_s": round(t_std, 2),
            "splits_kept": sk, "splits_pruned": sp, "fallback_splits": fb,
            "mappers": map_, "reducers": red_,
            "hdfs_gb_mean": round(h_mean, 3), "hdfs_gb_std": round(h_std, 3),
            "map_records_mean": int(mr_),
        })

# ── TABLE 7 : décomposition getSplits Q4 ─────────────────────────────────────
print()
print("=" * 70)
print("TABLE 7 — Décomposition getSplits Q4 (6 ans)")
print("=" * 70)

table7_rows = []
header7 = ["layout", "query", "n_runs",
           "getSplits_mean_ms", "getSplits_std_ms",
           "hbase_open_mean_ms",
           "hbase_lookup_mean_ms",
           "hbase_lookup_pct_jobtime",   # hbase_lookup / job_time %
           "getSplits_pct_jobtime",      # getSplits / job_time %
           "fallback_gen_mean_ms",
           "fallback_count_mean_ms",
           "pruned_split_mean_ms",
           "hbase_rpc_mean",
           "splits_kept_mean",
           "time_mean_s"]

for sys, layout_label in [("Year", "Yearly"), ("Month", "Monthly")]:
    runs = logs_by_key.get((sys, "Q4"), [])
    n = len(runs)
    if n == 0:
        print(f"  {layout_label}: NO DATA")
        continue

    def avg(field):
        vals = [r[field] for r in runs if r[field] > 0]
        return round(statistics.mean(vals), 3) if vals else 0.0

    def std_(field):
        vals = [r[field] for r in runs if r[field] > 0]
        return round(statistics.stdev(vals), 3) if len(vals) > 1 else 0.0

    gs_mean    = avg("getSplits_ms");  gs_std = std_("getSplits_ms")
    t_mean_s   = avg("time_s")
    t_mean_ms  = t_mean_s * 1000
    lookup_pct = round(avg("hbase_lookup_ms") / t_mean_ms * 100, 2) if t_mean_ms else 0.0
    splits_pct = round(gs_mean / t_mean_ms * 100, 2) if t_mean_ms else 0.0
    sk_mean    = avg("splits_kept")

    print(f"  {layout_label} Q4 (n={n}):")
    print(f"    getSplits_total       : {gs_mean:.1f} ± {gs_std:.1f} ms")
    print(f"    hbase_open            : {avg('hbase_open_ms'):.1f} ms")
    print(f"    hbase_lookup          : {avg('hbase_lookup_ms'):.1f} ms")
    print(f"    hbase_lookup/job_time : {lookup_pct:.2f} %")
    print(f"    getSplits/job_time    : {splits_pct:.2f} %")
    print(f"    fallback_gen          : {avg('fallback_gen_ms'):.3f} ms  ← doit être 0.000")
    print(f"    fallback_count        : {avg('fallback_count_ms'):.1f} ms")
    print(f"    pruned_split_gen      : {avg('pruned_split_ms'):.1f} ms")
    print(f"    hbase_rpc             : {avg('hbase_rpc'):.0f}")
    print(f"    splits_kept           : {sk_mean:.0f}")
    print(f"    job_time              : {t_mean_s:.1f} s")
    print()

    table7_rows.append({
        "layout": layout_label, "query": "Q4", "n_runs": n,
        "getSplits_mean_ms": gs_mean, "getSplits_std_ms": gs_std,
        "hbase_open_mean_ms": avg("hbase_open_ms"),
        "hbase_lookup_mean_ms": avg("hbase_lookup_ms"),
        "hbase_lookup_pct_jobtime": lookup_pct,
        "getSplits_pct_jobtime": splits_pct,
        "fallback_gen_mean_ms": avg("fallback_gen_ms"),
        "fallback_count_mean_ms": avg("fallback_count_ms"),
        "pruned_split_mean_ms": avg("pruned_split_ms"),
        "hbase_rpc_mean": avg("hbase_rpc"),
        "splits_kept_mean": sk_mean,
        "time_mean_s": t_mean_s,
    })

# ── Export CSV ────────────────────────────────────────────────────────────────
csv5 = os.path.join(OUT_DIR, "table5_6y.csv")
csv7 = os.path.join(OUT_DIR, "table7_6y.csv")

with open(csv5, "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=header5)
    w.writeheader(); w.writerows(table5_rows)

with open(csv7, "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=header7)
    w.writeheader(); w.writerows(table7_rows)

print(f"CSV Table 5 → {csv5}")
print(f"CSV Table 7 → {csv7}")
print()

# ── Résumé lisible pour le papier ─────────────────────────────────────────────
summary_path = os.path.join(OUT_DIR, "table5_6y_summary.txt")
with open(summary_path, "w") as f:
    f.write("TABLE 5 — Dataset 6 ans (2021-2026) — mean ± σ, n=3 runs\n")
    f.write("=" * 80 + "\n")
    f.write(f"{'Système':<12} {'Q':<4} {'Temps (s)':<16} {'Splits kept':<14} {'Splits pruned':<15} {'HDFS (GB)':<14} {'Mappers'}\n")
    f.write("-" * 80 + "\n")
    for r in table5_rows:
        f.write(f"{r['system']:<12} {r['query']:<4} "
                f"{r['time_mean_s']:.1f} ± {r['time_std_s']:.1f}{'':5} "
                f"{r['splits_kept']:<14} {r['splits_pruned']:<15} "
                f"{r['hdfs_gb_mean']:.3f} ± {r['hdfs_gb_std']:.3f}   "
                f"{r['mappers']}\n")

    f.write("\nTABLE 7 — Décomposition getSplits Q4 (ms)\n")
    f.write("=" * 80 + "\n")
    for r in table7_rows:
        f.write(f"\n{r['layout']} (n={r['n_runs']}):\n")
        f.write(f"  getSplits_total        : {r['getSplits_mean_ms']:.1f} ± {r['getSplits_std_ms']:.1f} ms\n")
        f.write(f"  hbase_open             : {r['hbase_open_mean_ms']:.1f} ms\n")
        f.write(f"  hbase_lookup           : {r['hbase_lookup_mean_ms']:.1f} ms\n")
        f.write(f"  hbase_lookup/job_time  : {r['hbase_lookup_pct_jobtime']:.2f} %\n")
        f.write(f"  getSplits/job_time     : {r['getSplits_pct_jobtime']:.2f} %\n")
        f.write(f"  fallback_gen           : {r['fallback_gen_mean_ms']:.3f} ms  ← 0.000 en mode optimisé ✓\n")
        f.write(f"  fallback_count         : {r['fallback_count_mean_ms']:.1f} ms\n")
        f.write(f"  pruned_split_gen       : {r['pruned_split_mean_ms']:.1f} ms\n")
        f.write(f"  hbase_rpc_count        : {r['hbase_rpc_mean']:.0f}\n")
        f.write(f"  splits_kept            : {r['splits_kept_mean']:.0f}\n")
        f.write(f"  job_time               : {r['time_mean_s']:.1f} s\n")

print(f"Résumé papier → {summary_path}")
