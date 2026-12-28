#!/usr/bin/env bash
# run_classic_benchmarks.sh
# Runs Q1-Q5 with classical MapReduce (no pruning, full scan).
# Captures metrics for Table 5.
#
# Usage: ./scripts/run_classic_benchmarks.sh
# Input : /data/ghcn/raw  (20 yearly files in year=YYYY/ subdirectories)

set -euo pipefail

SCRIPTS_DIR="$(cd "$(dirname "$0")" && pwd)"
LOG_DIR="$SCRIPTS_DIR/table7_logs"
RESULT_FILE="$LOG_DIR/classic_benchmarks.txt"

JAR="/home/u1/hadoop-classic-jobs/target/hadoop-classic-jobs-1.0-SNAPSHOT.jar"
PKG="com.example.hadoop.classic"
HDFS_INPUT="/data/ghcn/raw"
OUTPUT_BASE="/user/u1/classic_output"

mkdir -p "$LOG_DIR"

log() { echo "[$(date '+%H:%M:%S')] $*"; }
die() { echo "[ERROR] $*" >&2; exit 1; }

[[ -f "$JAR" ]] || die "JAR not found: $JAR"

# Recursive listing required since files are in year=YYYY/ subdirectories
# recursive now set in Java code

run_job() {
    local label="$1"
    local job_class="$2"
    local output="$OUTPUT_BASE/$label"

    hdfs dfs -rm -r -f "$output" 2>/dev/null || true

    local log_file="$LOG_DIR/${label}.log"
    log "--- $label ---"

    local t_start t_end elapsed_ms elapsed_s
    t_start=$(date +%s%3N)

    hadoop jar "$JAR" "${PKG}.${job_class}" \
        "$HDFS_INPUT" "$output" \
        2>&1 | tee "$log_file"

    t_end=$(date +%s%3N)
    elapsed_ms=$(( t_end - t_start ))
    elapsed_s=$(python3 -c "print(f'{$elapsed_ms/1000:.2f}')")

    # Extract MR counters
    local mappers reducers hdfs_read map_records total_splits
    mappers=$(grep    "Launched map tasks="    "$log_file" | tail -1 | grep -oP "=\K[0-9]+" || echo "-")
    reducers=$(grep   "Launched reduce tasks=" "$log_file" | tail -1 | grep -oP "=\K[0-9]+" || echo "-")
    hdfs_read=$(grep  "HDFS Read:"             "$log_file" | tail -1 | grep -oP "HDFS: Number of bytes read=\K[0-9]+" || echo "-")
    map_records=$(grep "Map input records="    "$log_file" | tail -1 | grep -oP "=\K[0-9,]+" | tr -d ',' || echo "-")
    total_splits=$mappers   # classical MR: 1 mapper per split

    log "  Time=${elapsed_s}s | mappers=${mappers} | reducers=${reducers} | hdfs_read=${hdfs_read}B | map_records=${map_records}"

    echo "${label}|${elapsed_s}|${total_splits}|0|${total_splits}|${mappers}|${reducers}|${hdfs_read}|${map_records}" \
        >> "$RESULT_FILE"
    echo ""
}

echo "Classic MR benchmarks – $(date '+%Y-%m-%d %H:%M:%S')" > "$RESULT_FILE"
echo "label|time_s|splits_kept|splits_pruned|total_splits|mappers|reducers|hdfs_read_bytes|map_input_records" >> "$RESULT_FILE"

log "========================================================"
log "  Classical MapReduce – full scan (input: $HDFS_INPUT)"
log "========================================================"

# Q1 – CountByDay (April 2025) — predicate hardcoded in mapper
run_job "Q1_MR" "CountByDayJob"

# Q2 – AvgTmaxByStation (April 2025 + TMAX)
run_job "Q2_MR" "AvgTmaxByStationJob"

# Q3 – MaxPrcpByDay (April 2025 + PRCP)
run_job "Q3_MR" "MaxPrcpByDayJob"

# Q4 – MaxPrcpByDay (April-June 2025 + PRCP) — separate job required
run_job "Q4_MR" "MaxPrcpByDayQ4Job"

# Q5 – MaxPrcpByDay (full year 2025 + PRCP) — separate job required
run_job "Q5_MR" "MaxPrcpByDayQ5Job"

# Summary
echo ""
echo "╔═══════════════╦══════════╦══════════╦══════════╦══════════╦═══════════╗"
echo "║ Workload      ║ Time (s) ║ Splits   ║ Mappers  ║ Reducers ║ HDFS Read ║"
echo "╠═══════════════╬══════════╬══════════╬══════════╬══════════╬═══════════╣"
tail -n +3 "$RESULT_FILE" | while IFS='|' read -r label time sk sp tot map red hdfs mr; do
    printf "║ %-13s ║ %-8s ║ %-8s ║ %-8s ║ %-8s ║ %-9s ║\n" \
        "$label" "$time" "$tot" "$map" "$red" "$hdfs"
done
echo "╚═══════════════╩══════════╩══════════╩══════════╩══════════╩═══════════╝"
log "Résultats → $RESULT_FILE"
