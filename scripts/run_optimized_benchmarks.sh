#!/usr/bin/env bash
# run_optimized_benchmarks.sh
# Runs Q1–Q5 for HBase yearly pruning and HBase monthly pruning.
# Captures metrics for Table 5 and Table 6.
#
# Table 5 metrics captured per run:
#   - Execution time (s)
#   - Splits kept / pruned
#   - Mappers / Reducers
#   - HDFS Read (bytes)
#   - Map Input Records
#
# Table 6 metrics captured for Q4 (both configurations):
#   - HBase RPCs
#   - HBase open (ms), HBase lookup (ms), getSplits() total (ms)
#   - HBase lookup / job time (%), getSplits() / job time (%)
#   - Splits kept
#
# Usage: ./scripts/run_optimized_benchmarks.sh
# Prerequisites: measure_table7.sh must have completed (HDFS data + HBase populated).

set -euo pipefail

SCRIPTS_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT_DIR="$(cd "$SCRIPTS_DIR/.." && pwd)"
LOG_DIR="$SCRIPTS_DIR/table7_logs"
RESULT_FILE="$LOG_DIR/optimized_benchmarks.txt"
TABLE6_FILE="$LOG_DIR/table6_results.txt"

JAR="$ROOT_DIR/target/ghcn-mapreduce-optimized-1.0-SNAPSHOT.jar"
HBASE_TABLE="partition_catalog"
OUTPUT_BASE="/user/u1/optimized_output"

HDFS_RAW="/data/ghcn/raw"
HDFS_MONTHLY="/data/ghcn/partitions"

PKG="com.example.hadoop.optimized.jobs"

mkdir -p "$LOG_DIR"

log()  { echo "[$(date '+%H:%M:%S')] $*"; }
die()  { echo "[ERROR] $*" >&2; exit 1; }

[[ -f "$JAR" ]] || die "JAR not found: $JAR. Run: mvn -f $ROOT_DIR/pom.xml package -q"

# ── Common pruning flags ───────────────────────────────────────────────────────
PRUNE_FLAGS="-Doptimized.pruning.enabled=true \
  -Doptimized.hbase.metadata.table=$HBASE_TABLE \
  -Doptimized.fallback.enabled=false"

# ── Helpers ───────────────────────────────────────────────────────────────────

run_job() {
    local label="$1"      # e.g. "Q1_Year"
    local job_class="$2"  # e.g. "com.example.hadoop.optimized.jobs.CountByDayJob"
    local input="$3"      # HDFS input path
    local filters="$4"    # -D flags for filters
    local output="$OUTPUT_BASE/$label"

    hdfs dfs -rm -r -f "$output" 2>/dev/null || true

    local log_file="$LOG_DIR/${label}.log"
    log "--- $label ---"

    local t_start t_end elapsed_ms
    t_start=$(date +%s%3N)

    hadoop jar "$JAR" "${job_class}" \
        $PRUNE_FLAGS \
        $filters \
        "$input" "$output" \
        2>&1 | tee "$log_file"

    t_end=$(date +%s%3N)
    elapsed_ms=$(( t_end - t_start ))
    local elapsed_s
    elapsed_s=$(python3 -c "print(f'{$elapsed_ms/1000:.2f}')")

    # ── Table 5 metrics ───────────────────────────────────────────────────────
    local splits_kept splits_pruned fallback_splits mappers reducers hdfs_read map_records

    splits_kept=$(grep    "\[PRUNING-METRICS\] returned_splits="    "$log_file" | tail -1 | grep -oP "=\K[0-9]+" || echo "-")
    splits_pruned=$(grep  "\[PRUNING-METRICS\] splits_pruned="      "$log_file" | tail -1 | grep -oP "=\K[0-9]+" || echo "-")
    fallback_splits=$(grep "\[PRUNING-METRICS\] fallback_splits="   "$log_file" | tail -1 | grep -oP "=\K[0-9]+" || echo "-")
    mappers=$(grep   "Launched map tasks="                           "$log_file" | tail -1 | grep -oP "=\K[0-9]+" || echo "-")
    reducers=$(grep  "Launched reduce tasks="                        "$log_file" | tail -1 | grep -oP "=\K[0-9]+" || echo "-")
    hdfs_read=$(grep "HDFS Read:"                                    "$log_file" | tail -1 | grep -oP "HDFS: Number of bytes read=\K[0-9]+" || echo "-")
    map_records=$(grep "Map input records="                          "$log_file" | tail -1 | grep -oP "=\K[0-9,]+" | tr -d ',' || echo "-")

    log "  Time=${elapsed_s}s | splits_kept=${splits_kept}/${fallback_splits} | mappers=${mappers} | reducers=${reducers} | hdfs_read=${hdfs_read}B | map_records=${map_records}"

    echo "${label}|${elapsed_s}|${splits_kept}|${splits_pruned}|${fallback_splits}|${mappers}|${reducers}|${hdfs_read}|${map_records}" \
        >> "$RESULT_FILE"

    # ── Table 6 metrics (Q4 only) ─────────────────────────────────────────────
    if [[ "$label" == Q4* ]]; then
        local rpc hbase_open hbase_lookup get_splits_ms
        rpc=$(grep          "\[PRUNING-METRICS\] hbase_rpc_count="           "$log_file" | tail -1 | grep -oP "=\K[0-9]+" || echo "-")
        hbase_open=$(grep   "\[PRUNING-METRICS\] hbase_open_ms="             "$log_file" | tail -1 | grep -oP "=\K[0-9.]+" || echo "-")
        hbase_lookup=$(grep "\[PRUNING-METRICS\] hbase_lookup_total_ms="     "$log_file" | tail -1 | grep -oP "=\K[0-9.]+" || echo "-")
        get_splits_ms=$(grep "\[PRUNING-METRICS\] getSplits_total_ms="       "$log_file" | tail -1 | grep -oP "=\K[0-9.]+" || echo "-")

        # Percentages relative to total job time
        local lookup_pct splits_pct
        lookup_pct=$(python3 -c "print(f'{float(\"${hbase_lookup}\")/($elapsed_ms)*100:.2f}')" 2>/dev/null || echo "-")
        splits_pct=$(python3  -c "print(f'{float(\"${get_splits_ms}\")/($elapsed_ms)*100:.2f}')" 2>/dev/null || echo "-")

        echo "${label}|rpc=${rpc}|hbase_open=${hbase_open}ms|hbase_lookup=${hbase_lookup}ms|get_splits=${get_splits_ms}ms|lookup_pct=${lookup_pct}%|splits_pct=${splits_pct}%|splits_kept=${splits_kept}" \
            >> "$TABLE6_FILE"

        log "  [TABLE6] RPCs=${rpc} | open=${hbase_open}ms | lookup=${hbase_lookup}ms | getSplits=${get_splits_ms}ms | lookup%=${lookup_pct} | getSplits%=${splits_pct}"
    fi
    echo ""
}

# ── Initialisation ────────────────────────────────────────────────────────────
echo "Optimized benchmarks – $(date '+%Y-%m-%d %H:%M:%S')" > "$RESULT_FILE"
echo "label|time_s|splits_kept|splits_pruned|fallback_splits|mappers|reducers|hdfs_read_bytes|map_input_records" >> "$RESULT_FILE"

echo "Table 6 – $(date '+%Y-%m-%d %H:%M:%S')" > "$TABLE6_FILE"

log "========================================================"
log "  HBase YEARLY pruning  (input: $HDFS_RAW)"
log "========================================================"

# Q1 – CountByDay, April 2025
run_job "Q1_Year" "$PKG.CountByDayJob" "$HDFS_RAW" \
    "-Doptimized.input.layout=raw \
     -Doptimized.filter.keys=year,month \
     -Doptimized.filter.year=2025 \
     -Doptimized.filter.month=04"

# Q2 – AvgTmaxByStation, April 2025
run_job "Q2_Year" "$PKG.AvgTmaxByStationJob" "$HDFS_RAW" \
    "-Doptimized.input.layout=raw \
     -Doptimized.filter.keys=year,month,element \
     -Doptimized.filter.year=2025 \
     -Doptimized.filter.month=04 \
     -Doptimized.filter.element=TMAX"

# Q3 – MaxPrcpByDay, April 2025
run_job "Q3_Year" "$PKG.MaxPrcpByDayJob" "$HDFS_RAW" \
    "-Doptimized.input.layout=raw \
     -Doptimized.filter.keys=year,month \
     -Doptimized.filter.year=2025 \
     -Doptimized.filter.month=04"

# Q4 – MaxPrcpByDay, April–June 2025  [→ Table 6]
run_job "Q4_Year" "$PKG.MaxPrcpByDayJob" "$HDFS_RAW" \
    "-Doptimized.input.layout=raw \
     -Doptimized.filter.keys=year,month \
     -Doptimized.filter.year=2025 \
     -Doptimized.filter.month.from=4 \
     -Doptimized.filter.month.to=6"

# Q5 – MaxPrcpByDay, full year 2025
run_job "Q5_Year" "$PKG.MaxPrcpByDayJob" "$HDFS_RAW" \
    "-Doptimized.input.layout=raw \
     -Doptimized.filter.keys=year \
     -Doptimized.filter.year=2025"

log "========================================================"
log "  HBase MONTHLY pruning  (input: $HDFS_MONTHLY)"
log "========================================================"

# Q1 – CountByDay, April 2025
run_job "Q1_Month" "$PKG.CountByDayJob" "$HDFS_MONTHLY" \
    "-Doptimized.input.layout=raw \
     -Doptimized.filter.keys=year,month \
     -Doptimized.filter.year=2025 \
     -Doptimized.filter.month=04"

# Q2 – AvgTmaxByStation, April 2025
run_job "Q2_Month" "$PKG.AvgTmaxByStationJob" "$HDFS_MONTHLY" \
    "-Doptimized.input.layout=raw \
     -Doptimized.filter.keys=year,month,element \
     -Doptimized.filter.year=2025 \
     -Doptimized.filter.month=04 \
     -Doptimized.filter.element=TMAX"

# Q3 – MaxPrcpByDay, April 2025
run_job "Q3_Month" "$PKG.MaxPrcpByDayJob" "$HDFS_MONTHLY" \
    "-Doptimized.input.layout=raw \
     -Doptimized.filter.keys=year,month \
     -Doptimized.filter.year=2025 \
     -Doptimized.filter.month=04"

# Q4 – MaxPrcpByDay, April–June 2025  [→ Table 6]
run_job "Q4_Month" "$PKG.MaxPrcpByDayJob" "$HDFS_MONTHLY" \
    "-Doptimized.input.layout=raw \
     -Doptimized.filter.keys=year,month \
     -Doptimized.filter.year=2025 \
     -Doptimized.filter.month.from=4 \
     -Doptimized.filter.month.to=6"

# Q5 – MaxPrcpByDay, full year 2025
run_job "Q5_Month" "$PKG.MaxPrcpByDayJob" "$HDFS_MONTHLY" \
    "-Doptimized.input.layout=raw \
     -Doptimized.filter.keys=year,month \
     -Doptimized.filter.year=2025 \
     -Doptimized.filter.month.from=1 \
     -Doptimized.filter.month.to=12"

# ── Table 5 summary ───────────────────────────────────────────────────────────
echo ""
echo "╔═══════════════════════════╦══════════╦═══════════╦══════════╦══════════╦═══════════╗"
echo "║ Workload                  ║ Time (s) ║ Splits    ║ Mappers  ║ Reducers ║ HDFS Read ║"
echo "╠═══════════════════════════╬══════════╬═══════════╬══════════╬══════════╬═══════════╣"
tail -n +3 "$RESULT_FILE" | while IFS='|' read -r label time sk sp fb map red hdfs mr; do
    printf "║ %-25s ║ %-8s ║ %-9s ║ %-8s ║ %-8s ║ %-9s ║\n" \
        "$label" "$time" "${sk}/${fb}" "$map" "$red" "$hdfs"
done
echo "╚═══════════════════════════╩══════════╩═══════════╩══════════╩══════════╩═══════════╝"

echo ""
log "Table 5 results → $RESULT_FILE"
log "Table 6 results → $TABLE6_FILE"
log "Logs détaillés  → $LOG_DIR/Q*.log"
