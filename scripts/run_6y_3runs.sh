#!/usr/bin/env bash
# run_6y_3runs.sh — 6-year 3-run benchmarks for Table 5
# No function calls via $(), no tee, no pipefail traps on hadoop output.
# All hadoop/hive output goes directly to individual log files.

LOGDIR="/tmp/6y_results"
mkdir -p "$LOGDIR"

JAR_C="/home/u1/hadoop-classic-jobs/target/hadoop-classic-jobs-1.0-SNAPSHOT.jar"
JAR_O="/home/u1/ghcn-mapreduce-optimized/target/ghcn-mapreduce-optimized-1.0-SNAPSHOT.jar"
PKG_C="com.example.hadoop.classic"
PKG_O="com.example.hadoop.optimized.jobs"
HBASE_TABLE="partition_catalog"
RAW="/data/ghcn/raw"
PART="/data/ghcn/partitions"
OUT="/user/u1/bench6y"

PRUNE="-Doptimized.pruning.enabled=true -Doptimized.hbase.metadata.table=${HBASE_TABLE} -Doptimized.fallback.enabled=false"
M04="-Doptimized.filter.keys=year,month -Doptimized.filter.year=2025 -Doptimized.filter.month=04"
Q4Y="-Doptimized.filter.keys=year,month -Doptimized.filter.year=2025 -Doptimized.filter.month.from=4 -Doptimized.filter.month.to=6"
Q5Y="-Doptimized.filter.keys=year -Doptimized.filter.year=2025"

HIVE_HDR="SET hive.execution.engine=mr; SET hive.input.format=org.apache.hadoop.hive.ql.io.HiveInputFormat; SET hive.auto.convert.join=false; SET hive.vectorized.execution.enabled=false; USE climate;"

CSV="$LOGDIR/results.csv"
echo "system,workload,run,time_s,mappers,reducers,hdfs_bytes,splits_kept,splits_pruned,map_records" > "$CSV"

ts() { date '+%H:%M:%S'; }

# ── generic MR runner (no subshell, no capture) ──────────────────────────────
run_mr() {
    local LABEL="$1" JAR="$2" CLASS="$3" INPUT="$4" EXTRA="$5" RUN="$6" SYS="$7"
    local OUTDIR="$OUT/${LABEL}_r${RUN}"
    local LOGF="$LOGDIR/${LABEL}_r${RUN}.log"

    echo "[$(ts)] START $SYS $LABEL run $RUN"
    hdfs dfs -rm -r -f "$OUTDIR" > /dev/null 2>&1 || true

    local T0 T1
    T0=$(date +%s%3N)
    # shellcheck disable=SC2086
    hadoop jar "$JAR" "$CLASS" $EXTRA "$INPUT" "$OUTDIR" > "$LOGF" 2>&1
    local RC=$?
    T1=$(date +%s%3N)

    local ELAPSED
    ELAPSED=$(python3 -c "print(f'{($T1-$T0)/1000:.2f}')")

    if [[ $RC -ne 0 ]]; then
        echo "[$(ts)] FAILED $LABEL r$RUN (rc=$RC) — see $LOGF"
        echo "${SYS},${LABEL},${RUN},FAILED,-,-,-,-,-,-" >> "$CSV"
        return
    fi

    local MAP RED HDFS MR SK SP
    MAP=$(grep -oP "Launched map tasks=\K[0-9]+"      "$LOGF" | tail -1 || echo "-")
    RED=$(grep -oP "Launched reduce tasks=\K[0-9]+"   "$LOGF" | tail -1 || echo "-")
    HDFS=$(grep -oP "Number of bytes read=\K[0-9]+"   "$LOGF" | tail -1 || echo "-")
    MR=$(grep -oP "Map input records=\K[0-9,]+"       "$LOGF" | tail -1 | tr -d ',' || echo "-")
    SK=$(grep -oP "returned_splits=\K[0-9]+"          "$LOGF" | tail -1 || echo "-")
    SP=$(grep -oP "splits_pruned=\K[0-9]+"            "$LOGF" | tail -1 || echo "-")

    echo "${SYS},${LABEL},${RUN},${ELAPSED},${MAP},${RED},${HDFS},${SK},${SP},${MR}" >> "$CSV"
    echo "[$(ts)] DONE  $SYS $LABEL run $RUN = ${ELAPSED}s"
}

# ── generic Hive runner ───────────────────────────────────────────────────────
run_hive() {
    local LABEL="$1" QUERY="$2" RUN="$3"
    local OUTDIR="$OUT/${LABEL}_r${RUN}"
    local LOGF="$LOGDIR/${LABEL}_r${RUN}.log"

    echo "[$(ts)] START hive $LABEL run $RUN"
    hdfs dfs -rm -r -f "$OUTDIR" > /dev/null 2>&1 || true

    local T0 T1
    T0=$(date +%s%3N)
    hive -e "${HIVE_HDR} INSERT OVERWRITE DIRECTORY '${OUTDIR}' ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' ${QUERY}" \
        > "$LOGF" 2>&1
    local RC=$?
    T1=$(date +%s%3N)

    local ELAPSED
    ELAPSED=$(python3 -c "print(f'{($T1-$T0)/1000:.2f}')")

    if [[ $RC -ne 0 ]]; then
        echo "[$(ts)] FAILED $LABEL r$RUN (rc=$RC)"
        echo "hive,${LABEL},${RUN},FAILED,-,-,-,-,-,-" >> "$CSV"
        return
    fi

    local MAP RED HDFS
    MAP=$(grep -oP  "Launched map tasks=\K[0-9]+"     "$LOGF" | tail -1 || echo "-")
    RED=$(grep -oP  "Launched reduce tasks=\K[0-9]+"  "$LOGF" | tail -1 || echo "-")
    HDFS=$(grep -oP "Number of bytes read=\K[0-9]+"   "$LOGF" | tail -1 || echo "-")

    echo "hive,${LABEL},${RUN},${ELAPSED},${MAP},${RED},${HDFS},-,-,-" >> "$CSV"
    echo "[$(ts)] DONE  hive $LABEL run $RUN = ${ELAPSED}s"
}

echo "======= 6-year 3-run benchmarks — $(date) ======="

# ═══ PHASE 1 — Classical MR ══════════════════════════════════════════════════
echo "[$(ts)] ===== PHASE 1: Classical MR ====="
for R in 1 2 3; do
    run_mr "Q1_MR" "$JAR_C" "${PKG_C}.CountByDayJob"       "$RAW" "" "$R" "classic"
    run_mr "Q2_MR" "$JAR_C" "${PKG_C}.AvgTmaxByStationJob" "$RAW" "" "$R" "classic"
    run_mr "Q3_MR" "$JAR_C" "${PKG_C}.MaxPrcpByDayJob"     "$RAW" "" "$R" "classic"
    run_mr "Q4_MR" "$JAR_C" "${PKG_C}.MaxPrcpByDayQ4Job"   "$RAW" "" "$R" "classic"
    run_mr "Q5_MR" "$JAR_C" "${PKG_C}.MaxPrcpByDayQ5Job"   "$RAW" "" "$R" "classic"
done

# ═══ PHASE 2 — HBase Yearly ══════════════════════════════════════════════════
echo "[$(ts)] ===== PHASE 2: HBase Yearly ====="
for R in 1 2 3; do
    run_mr "Q1_Year" "$JAR_O" "${PKG_O}.CountByDayJob"       "$RAW" "$PRUNE $M04" "$R" "hbase_year"
    run_mr "Q2_Year" "$JAR_O" "${PKG_O}.AvgTmaxByStationJob" "$RAW" "$PRUNE $M04" "$R" "hbase_year"
    run_mr "Q3_Year" "$JAR_O" "${PKG_O}.MaxPrcpByDayJob"     "$RAW" "$PRUNE $M04" "$R" "hbase_year"
    run_mr "Q4_Year" "$JAR_O" "${PKG_O}.MaxPrcpByDayJob"     "$RAW" "$PRUNE $Q4Y" "$R" "hbase_year"
    run_mr "Q5_Year" "$JAR_O" "${PKG_O}.MaxPrcpByDayQ5Job"   "$RAW" "$PRUNE $Q5Y" "$R" "hbase_year"
done

# ═══ PHASE 3 — HBase Monthly ═════════════════════════════════════════════════
echo "[$(ts)] ===== PHASE 3: HBase Monthly ====="
for R in 1 2 3; do
    run_mr "Q1_Month" "$JAR_O" "${PKG_O}.CountByDayJob"       "$PART" "$PRUNE $M04" "$R" "hbase_month"
    run_mr "Q2_Month" "$JAR_O" "${PKG_O}.AvgTmaxByStationJob" "$PART" "$PRUNE $M04" "$R" "hbase_month"
    run_mr "Q3_Month" "$JAR_O" "${PKG_O}.MaxPrcpByDayJob"     "$PART" "$PRUNE $M04" "$R" "hbase_month"
    run_mr "Q4_Month" "$JAR_O" "${PKG_O}.MaxPrcpByDayJob"     "$PART" "$PRUNE $Q4Y" "$R" "hbase_month"
    run_mr "Q5_Month" "$JAR_O" "${PKG_O}.MaxPrcpByDayQ5Job"   "$PART" "$PRUNE $Q5Y" "$R" "hbase_month"
done

# ═══ PHASE 4 — Hive ══════════════════════════════════════════════════════════
echo "[$(ts)] ===== PHASE 4: Hive ====="
Q1_SQL="SELECT date, COUNT(*) FROM ghcn WHERE year=2025 AND month=4 GROUP BY date"
Q2_SQL="SELECT station_id, AVG(value) FROM ghcn WHERE year=2025 AND month=4 AND element='TMAX' GROUP BY station_id"
Q3_SQL="SELECT date, MAX(value) FROM ghcn WHERE year=2025 AND month=4 AND element='PRCP' GROUP BY date"
Q4_SQL="SELECT date, MAX(value) FROM ghcn WHERE year=2025 AND month BETWEEN 4 AND 6 AND element='PRCP' GROUP BY date"
Q5_SQL="SELECT date, MAX(value) FROM ghcn WHERE year=2025 AND element='PRCP' GROUP BY date"

for R in 1 2 3; do
    run_hive "Q1_Hive" "$Q1_SQL" "$R"
    run_hive "Q2_Hive" "$Q2_SQL" "$R"
    run_hive "Q3_Hive" "$Q3_SQL" "$R"
    run_hive "Q4_Hive" "$Q4_SQL" "$R"
    run_hive "Q5_Hive" "$Q5_SQL" "$R"
done

# ═══ STATS ════════════════════════════════════════════════════════════════════
echo "[$(ts)] ===== COMPUTING STATISTICS ====="
python3 - <<'PYEOF'
import csv, math, sys
from collections import defaultdict

rows = defaultdict(list)
with open("/tmp/6y_results/results.csv") as f:
    for r in csv.DictReader(f):
        if r["time_s"] == "FAILED":
            continue
        key = (r["system"], r["workload"])
        rows[key].append(float(r["time_s"]))

STATS = "/tmp/6y_results/table5_stats.txt"
with open(STATS, "w") as out:
    out.write("Table 5 — 6-year subset — mean ± σ (n=3 runs)\n\n")
    order = [
        ("classic",    ["Q1_MR","Q2_MR","Q3_MR","Q4_MR","Q5_MR"]),
        ("hbase_year", ["Q1_Year","Q2_Year","Q3_Year","Q4_Year","Q5_Year"]),
        ("hbase_month",["Q1_Month","Q2_Month","Q3_Month","Q4_Month","Q5_Month"]),
        ("hive",       ["Q1_Hive","Q2_Hive","Q3_Hive","Q4_Hive","Q5_Hive"]),
    ]
    for sys, wloads in order:
        out.write(f"=== {sys} ===\n")
        for wl in wloads:
            vals = rows.get((sys, wl), [])
            if not vals:
                out.write(f"  {wl}: NO DATA\n")
                continue
            n = len(vals)
            mean = sum(vals)/n
            sd = math.sqrt(sum((x-mean)**2 for x in vals)/(n-1)) if n>1 else 0.0
            out.write(f"  {wl}: {mean:.0f} ± {sd:.0f}  [n={n}, runs={[f'{v:.2f}' for v in vals]}]\n")
        out.write("\n")

with open(STATS) as f:
    print(f.read())
PYEOF

echo "[$(ts)] ===== DONE ====="
echo "CSV : /tmp/6y_results/results.csv"
echo "Stats: /tmp/6y_results/table5_stats.txt"
