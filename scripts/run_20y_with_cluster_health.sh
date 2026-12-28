#!/usr/bin/env bash
# run_20y_with_cluster_health.sh — 20-year 3-run benchmarks + cluster health monitoring

set -uo pipefail

LOGDIR="/tmp/20y_results_v2"
mkdir -p "$LOGDIR"

JAR_C="/home/u1/hadoop-classic-jobs/target/hadoop-classic-jobs-1.0-SNAPSHOT.jar"
JAR_O="/home/u1/ghcn-mapreduce-optimized/target/ghcn-mapreduce-optimized-1.0-SNAPSHOT.jar"
PKG_C="com.example.hadoop.classic"
PKG_O="com.example.hadoop.optimized.jobs"
HBASE_TABLE="partition_catalog"
RAW="/data/ghcn/raw"
PART="/data/ghcn/partitions"
OUT="/user/u1/bench20y_v2"

PRUNE="-Doptimized.pruning.enabled=true -Doptimized.hbase.metadata.table=${HBASE_TABLE} -Doptimized.fallback.enabled=false"
M04="-Doptimized.filter.keys=year,month -Doptimized.filter.year=2025 -Doptimized.filter.month=04"
M04_TMAX="-Doptimized.filter.keys=year,month -Doptimized.filter.year=2025 -Doptimized.filter.month=04"
Q4Y="-Doptimized.filter.keys=year,month -Doptimized.filter.year=2025 -Doptimized.filter.month.from=4 -Doptimized.filter.month.to=6"
Q5Y="-Doptimized.filter.keys=year -Doptimized.filter.year=2025"

HIVE_HDR="SET hive.execution.engine=mr; SET hive.input.format=org.apache.hadoop.hive.ql.io.HiveInputFormat; SET hive.auto.convert.join=false; SET hive.vectorized.execution.enabled=false; USE climate;"

CSV="$LOGDIR/results.csv"
TABLE6="$LOGDIR/table6_q4_pruning.csv"
CLUSTER_LOG="$LOGDIR/cluster_health.log"

echo "system,workload,run,time_s,mappers,reducers,hdfs_bytes,splits_kept,splits_pruned,map_records,yarn_healthy,yarn_total,hdfs_live,hdfs_dead" > "$CSV"
echo "workload,run,hbase_rpcs,hbase_open_ms,hbase_lookup_ms,fallback_split_generation_ms,fallback_count_ms,pruned_split_generation_ms,getsplits_total_ms,splits_kept,splits_pruned" > "$TABLE6"
echo "=== Cluster Health Log — $(date) ===" > "$CLUSTER_LOG"

ts() { date '+%H:%M:%S'; }

# Capture cluster health and return: yarn_healthy yarn_total hdfs_live hdfs_dead
snapshot_cluster() {
    local label="$1"
    local timestamp
    timestamp=$(date '+%Y-%m-%d %H:%M:%S')

    # YARN nodes
    local yarn_out
    yarn_out=$(yarn node -list -all 2>/dev/null)
    local yarn_total yarn_healthy yarn_unhealthy
    yarn_total=$(echo "$yarn_out" | grep -c "RUNNING\|UNHEALTHY\|LOST\|REBOOTED\|DECOMMISSIONED" || echo 0)
    yarn_healthy=$(echo "$yarn_out" | grep -c "RUNNING" || echo 0)
    yarn_unhealthy=$((yarn_total - yarn_healthy))

    # HDFS datanodes
    local hdfs_out
    hdfs_out=$(hdfs dfsadmin -report 2>/dev/null)
    local hdfs_live hdfs_dead
    hdfs_live=$(echo "$hdfs_out" | grep -oP "Live datanodes \(\K[0-9]+" || echo 0)
    hdfs_dead=$(echo "$hdfs_out" | grep -oP "Dead datanodes \(\K[0-9]+" || echo 0)

    # Log to file
    {
        echo "[$timestamp] [$label]"
        echo "  YARN: ${yarn_healthy}/${yarn_total} healthy  (unhealthy=$yarn_unhealthy)"
        echo "  HDFS: ${hdfs_live} live  /  ${hdfs_dead} dead"
        echo "$yarn_out" | grep -v "^Total" | head -15 | sed 's/^/    /'
        echo ""
    } >> "$CLUSTER_LOG"

    echo "${yarn_healthy} ${yarn_total} ${hdfs_live} ${hdfs_dead}"
}

run_mr() {
    local label="$1" jar="$2" class="$3" input="$4" extra="$5" run="$6" sys="$7"
    local outdir="$OUT/${label}_r${run}"
    local logf="$LOGDIR/${label}_r${run}.log"

    # Capture cluster state before this run
    read -r yarn_h yarn_t hdfs_l hdfs_d <<< "$(snapshot_cluster "BEFORE_${sys}_${label}_r${run}")"

    echo "[$(ts)] START $sys $label run $run  |  YARN=${yarn_h}/${yarn_t}  HDFS=${hdfs_l} live"
    hdfs dfs -rm -r -f "$outdir" > /dev/null 2>&1 || true

    local t0 t1 rc elapsed
    t0=$(date +%s%3N)
    # shellcheck disable=SC2086
    hadoop jar "$jar" "$class" $extra "$input" "$outdir" > "$logf" 2>&1
    rc=$?
    t1=$(date +%s%3N)
    elapsed=$(python3 -c "print(f'{($t1-$t0)/1000:.2f}')")

    if [[ $rc -ne 0 ]]; then
        echo "[$(ts)] FAILED $label r$run (rc=$rc) — see $logf"
        echo "${sys},${label},${run},FAILED,-,-,-,-,-,-,${yarn_h},${yarn_t},${hdfs_l},${hdfs_d}" >> "$CSV"
        return
    fi

    local map red hdfs mr sk sp
    map=$(grep -oP "Launched map tasks=\K[0-9]+" "$logf" | tail -1 || echo "-")
    red=$(grep -oP "Launched reduce tasks=\K[0-9]+" "$logf" | tail -1 || echo "-")
    hdfs=$(grep -oP "HDFS: Number of bytes read=\K[0-9]+" "$logf" | tail -1 || echo "-")
    mr=$(grep -oP "Map input records=\K[0-9,]+" "$logf" | tail -1 | tr -d ',' || echo "-")
    sk=$(grep -oP "returned_splits=\K[0-9]+" "$logf" | tail -1 || echo "-")
    sp=$(grep -oP "splits_pruned=\K[0-9]+" "$logf" | tail -1 || echo "-")

    echo "${sys},${label},${run},${elapsed},${map},${red},${hdfs},${sk},${sp},${mr},${yarn_h},${yarn_t},${hdfs_l},${hdfs_d}" >> "$CSV"
    echo "[$(ts)] DONE  $sys $label run $run = ${elapsed}s  [YARN=${yarn_h}/${yarn_t}, HDFS=${hdfs_l}]"

    if [[ "$label" == "Q4_Year" || "$label" == "Q4_Month" ]]; then
        local rpc open_ms lookup_ms fallback_gen fallback_count pruned_gen getsplits
        rpc=$(grep -oP "hbase_rpc_count=\K[0-9]+" "$logf" | tail -1 || echo "-")
        open_ms=$(grep -oP "hbase_open_ms=\K[0-9.]+" "$logf" | tail -1 || echo "-")
        lookup_ms=$(grep -oP "hbase_lookup_total_ms=\K[0-9.]+" "$logf" | tail -1 || echo "-")
        fallback_gen=$(grep -oP "fallback_split_generation_ms=\K[0-9.]+" "$logf" | tail -1 || echo "-")
        fallback_count=$(grep -oP "fallback_count_ms=\K[0-9.]+" "$logf" | tail -1 || echo "-")
        pruned_gen=$(grep -oP "pruned_split_generation_ms=\K[0-9.]+" "$logf" | tail -1 || echo "-")
        getsplits=$(grep -oP "getSplits_total_ms=\K[0-9.]+" "$logf" | tail -1 || echo "-")
        echo "${label},${run},${rpc},${open_ms},${lookup_ms},${fallback_gen},${fallback_count},${pruned_gen},${getsplits},${sk},${sp}" >> "$TABLE6"
    fi
}

run_hive() {
    local label="$1" query="$2" run="$3"
    local outdir="$OUT/${label}_r${run}"
    local logf="$LOGDIR/${label}_r${run}.log"

    read -r yarn_h yarn_t hdfs_l hdfs_d <<< "$(snapshot_cluster "BEFORE_hive_${label}_r${run}")"

    echo "[$(ts)] START hive $label run $run  |  YARN=${yarn_h}/${yarn_t}  HDFS=${hdfs_l} live"
    hdfs dfs -rm -r -f "$outdir" > /dev/null 2>&1 || true

    local t0 t1 rc elapsed
    t0=$(date +%s%3N)
    env -u DEBUG -u JDK_JAVA_OPTIONS -u JAVA_TOOL_OPTIONS -u _JAVA_OPTIONS -u HADOOP_CLIENT_OPTS -u HIVE_MAIN_CLIENT_DEBUG_OPTS -u HIVE_CHILD_CLIENT_DEBUG_OPTS \
      hive -e "${HIVE_HDR} INSERT OVERWRITE DIRECTORY '${outdir}' ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' ${query}" > "$logf" 2>&1
    rc=$?
    t1=$(date +%s%3N)
    elapsed=$(python3 -c "print(f'{($t1-$t0)/1000:.2f}')")

    if [[ $rc -ne 0 ]]; then
        echo "[$(ts)] FAILED $label r$run (rc=$rc)"
        echo "hive,${label},${run},FAILED,-,-,-,-,-,-,${yarn_h},${yarn_t},${hdfs_l},${hdfs_d}" >> "$CSV"
        return
    fi

    local map red hdfs
    local parse_hive
    parse_hive() { grep -oP "$1" "$logf" | tail -1 || echo "-"; }
    map=$(parse_hive "Hadoop job information for Stage-[0-9]+: number of mappers: \K[0-9]+")
    red=$(parse_hive "number of reducers: \K[0-9]+")
    hdfs=$(parse_hive "HDFS Read: \K[0-9]+")

    echo "hive,${label},${run},${elapsed},${map},${red},${hdfs},-,-,-,${yarn_h},${yarn_t},${hdfs_l},${hdfs_d}" >> "$CSV"
    echo "[$(ts)] DONE  hive $label run $run = ${elapsed}s  [YARN=${yarn_h}/${yarn_t}]"
}

echo "======= 20-year 3-run benchmarks WITH cluster health — $(date) ======="

# Initial cluster snapshot
echo ""
echo "=== CLUSTER STATE AT START ==="
snapshot_cluster "START" > /dev/null
tail -6 "$CLUSTER_LOG"
echo ""

echo "[$(ts)] ===== PHASE 1: Classical MR ====="
for r in 1 2 3; do
    run_mr "Q1_MR" "$JAR_C" "${PKG_C}.CountByDayJob"        "$RAW" "" "$r" "classic"
    run_mr "Q2_MR" "$JAR_C" "${PKG_C}.AvgTmaxByStationJob"  "$RAW" "" "$r" "classic"
    run_mr "Q3_MR" "$JAR_C" "${PKG_C}.MaxPrcpByDayJob"      "$RAW" "" "$r" "classic"
    run_mr "Q4_MR" "$JAR_C" "${PKG_C}.MaxPrcpByDayQ4Job"    "$RAW" "" "$r" "classic"
    run_mr "Q5_MR" "$JAR_C" "${PKG_C}.MaxPrcpByDayQ5Job"    "$RAW" "" "$r" "classic"
done

echo "[$(ts)] ===== PHASE 2: HBase Yearly ====="
for r in 1 2 3; do
    run_mr "Q1_Year" "$JAR_O" "${PKG_O}.CountByDayJob"       "$RAW" "$PRUNE -Doptimized.input.layout=raw $M04"       "$r" "hbase_year"
    run_mr "Q2_Year" "$JAR_O" "${PKG_O}.AvgTmaxByStationJob" "$RAW" "$PRUNE -Doptimized.input.layout=raw $M04_TMAX"  "$r" "hbase_year"
    run_mr "Q3_Year" "$JAR_O" "${PKG_O}.MaxPrcpByDayJob"     "$RAW" "$PRUNE -Doptimized.input.layout=raw $M04"       "$r" "hbase_year"
    run_mr "Q4_Year" "$JAR_O" "${PKG_O}.MaxPrcpByDayJob"     "$RAW" "$PRUNE -Doptimized.input.layout=raw $Q4Y"       "$r" "hbase_year"
    run_mr "Q5_Year" "$JAR_O" "${PKG_O}.MaxPrcpByDayJob"     "$RAW" "$PRUNE -Doptimized.input.layout=raw $Q5Y"       "$r" "hbase_year"
done

echo "[$(ts)] ===== PHASE 3: HBase Monthly ====="
for r in 1 2 3; do
    run_mr "Q1_Month" "$JAR_O" "${PKG_O}.CountByDayJob"       "$PART" "$PRUNE -Doptimized.input.layout=partitions $M04"       "$r" "hbase_month"
    run_mr "Q2_Month" "$JAR_O" "${PKG_O}.AvgTmaxByStationJob" "$PART" "$PRUNE -Doptimized.input.layout=partitions $M04_TMAX"  "$r" "hbase_month"
    run_mr "Q3_Month" "$JAR_O" "${PKG_O}.MaxPrcpByDayJob"     "$PART" "$PRUNE -Doptimized.input.layout=partitions $M04"       "$r" "hbase_month"
    run_mr "Q4_Month" "$JAR_O" "${PKG_O}.MaxPrcpByDayJob"     "$PART" "$PRUNE -Doptimized.input.layout=partitions $Q4Y"       "$r" "hbase_month"
    run_mr "Q5_Month" "$JAR_O" "${PKG_O}.MaxPrcpByDayJob"     "$PART" "$PRUNE -Doptimized.input.layout=partitions $Q5Y"       "$r" "hbase_month"
done

echo "[$(ts)] ===== PHASE 4: Hive ====="
Q1_SQL="SELECT dt, COUNT(*) FROM ghcn WHERE year=2025 AND month=4 GROUP BY dt"
Q2_SQL="SELECT id, AVG(value) FROM ghcn WHERE year=2025 AND month=4 AND element='TMAX' AND qflag='' GROUP BY id"
Q3_SQL="SELECT dt, MAX(value) FROM ghcn WHERE year=2025 AND month=4 AND element='PRCP' AND qflag='' GROUP BY dt"
Q4_SQL="SELECT dt, MAX(value) FROM ghcn WHERE year=2025 AND month BETWEEN 4 AND 6 AND element='PRCP' AND qflag='' GROUP BY dt"
Q5_SQL="SELECT dt, MAX(value) FROM ghcn WHERE year=2025 AND element='PRCP' AND qflag='' GROUP BY dt"

for r in 1 2 3; do
    run_hive "Q1_Hive" "$Q1_SQL" "$r"
    run_hive "Q2_Hive" "$Q2_SQL" "$r"
    run_hive "Q3_Hive" "$Q3_SQL" "$r"
    run_hive "Q4_Hive" "$Q4_SQL" "$r"
    run_hive "Q5_Hive" "$Q5_SQL" "$r"
done

# Final cluster snapshot
echo ""
echo "=== CLUSTER STATE AT END ==="
snapshot_cluster "END" > /dev/null
tail -6 "$CLUSTER_LOG"

# Compute statistics
python3 - <<'PYEOF'
import csv, math
from collections import defaultdict

rows = defaultdict(list)
cluster_info = {}

with open("/tmp/20y_results_v2/results.csv") as f:
    for r in csv.DictReader(f):
        if r["time_s"] == "FAILED":
            continue
        key = (r["system"], r["workload"])
        rows[key].append(float(r["time_s"]))
        cluster_info[key] = (r.get("yarn_healthy","?"), r.get("yarn_total","?"),
                              r.get("hdfs_live","?"), r.get("hdfs_dead","?"))

stats = "/tmp/20y_results_v2/table5_stats.txt"
with open(stats, "w") as out:
    out.write("Table 5 — 20-year dataset — mean ± σ (n=3 runs)\n")
    out.write(f"{'System':<15} {'Workload':<12} {'Mean(s)':>8} {'σ':>6} {'n':>3}  Runs\n")
    out.write("-" * 80 + "\n")
    order = [
        ("classic",     ["Q1_MR",    "Q2_MR",    "Q3_MR",    "Q4_MR",    "Q5_MR"   ]),
        ("hbase_year",  ["Q1_Year",  "Q2_Year",  "Q3_Year",  "Q4_Year",  "Q5_Year" ]),
        ("hbase_month", ["Q1_Month", "Q2_Month", "Q3_Month", "Q4_Month", "Q5_Month"]),
        ("hive",        ["Q1_Hive",  "Q2_Hive",  "Q3_Hive",  "Q4_Hive",  "Q5_Hive"]),
    ]
    for system, workloads in order:
        out.write(f"\n=== {system} ===\n")
        for workload in workloads:
            vals = rows.get((system, workload), [])
            ci = cluster_info.get((system, workload), ("?","?","?","?"))
            if not vals:
                out.write(f"  {workload:<12}: NO DATA\n")
                continue
            mean = sum(vals) / len(vals)
            sd = math.sqrt(sum((x-mean)**2 for x in vals)/(len(vals)-1)) if len(vals) > 1 else 0.0
            runs_str = ", ".join(f"{v:.1f}" for v in vals)
            cluster_str = f"YARN={ci[0]}/{ci[1]} HDFS={ci[2]}live/{ci[3]}dead"
            out.write(f"  {workload:<12}: {mean:6.0f} ± {sd:4.0f}  [n={len(vals)}, runs=[{runs_str}]]  [{cluster_str}]\n")

print(open(stats).read())
PYEOF

echo ""
echo "Results : $LOGDIR/results.csv"
echo "Table5  : $LOGDIR/table5_stats.txt"
echo "Table6  : $LOGDIR/table6_q4_pruning.csv"
echo "Cluster : $LOGDIR/cluster_health.log"
