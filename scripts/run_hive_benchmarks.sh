#!/usr/bin/env bash
# run_hive_benchmarks.sh
# Runs the 5 GHCN analytical workloads (Q1–Q5) on Hive and measures execution time.
#
# Prerequisites:
#   - /data/ghcn/partitions must be populated (run measure_table7.sh first)
#   - Hive table created (run create_hive_table.hql first)
#
# Usage: ./scripts/run_hive_benchmarks.sh [output_dir]
# Default output_dir: /user/u1/hive_output

set -euo pipefail

HIVE_ENV_CLEAN=(
  env
  -u JDK_JAVA_OPTIONS
  -u JAVA_TOOL_OPTIONS
  -u _JAVA_OPTIONS
  -u DEBUG
  -u HADOOP_CLIENT_OPTS
  -u HIVE_MAIN_CLIENT_DEBUG_OPTS
  -u HIVE_CHILD_CLIENT_DEBUG_OPTS
)

OUTPUT_BASE="${1:-/user/u1/hive_output}"
HIVE_TABLE="${2:-ghcn}"
SCRIPTS_DIR="$(cd "$(dirname "$0")" && pwd)"
LOG_DIR="$SCRIPTS_DIR/table7_logs"
RESULT_FILE="$LOG_DIR/hive_benchmarks.txt"

mkdir -p "$LOG_DIR"

log()  { echo "[$(date '+%H:%M:%S')] $*"; }
die()  { echo "[ERROR] $*" >&2; exit 1; }

# Hive settings (consistent with paper Section 5.1)
HIVE_SETTINGS="
SET hive.execution.engine=mr;
SET hive.input.format=org.apache.hadoop.hive.ql.io.HiveInputFormat;
SET hive.auto.convert.join=false;
SET hive.vectorized.execution.enabled=false;
USE climate;
"

run_query() {
    local qname="$1"
    local query="$2"
    local output_path="$OUTPUT_BASE/$qname"

    # Clean previous output
    hdfs dfs -rm -r -f "$output_path" 2>/dev/null || true

    log "=== $qname ==="
    local t_start t_end elapsed

    t_start=$(date +%s%3N)
    "${HIVE_ENV_CLEAN[@]}" hive -e "${HIVE_SETTINGS}
INSERT OVERWRITE DIRECTORY '${output_path}'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
${query}
" 2>&1 | tee "$LOG_DIR/${qname}.log"
    t_end=$(date +%s%3N)

    elapsed=$(( t_end - t_start ))
    local elapsed_s
    elapsed_s=$(python3 -c "print(f'{$elapsed/1000:.2f}')")

    # Extract counters from Hive/MR log
    local mappers reducers hdfs_read
    mappers=$(grep -oP "Launched map tasks=\K[0-9]+"   "$LOG_DIR/${qname}.log" | tail -1 || echo "-")
    reducers=$(grep -oP "Launched reduce tasks=\K[0-9]+" "$LOG_DIR/${qname}.log" | tail -1 || echo "-")
    hdfs_read=$(grep -oP "HDFS: Number of bytes read=\K[0-9]+"           "$LOG_DIR/${qname}.log" | tail -1 || echo "-")

    log "  Time     : ${elapsed_s}s"
    log "  Mappers  : ${mappers}"
    log "  Reducers : ${reducers}"
    log "  HDFS Read: ${hdfs_read} bytes"
    echo ""

    echo "${qname} | time=${elapsed_s}s | mappers=${mappers} | reducers=${reducers} | hdfs_read_bytes=${hdfs_read}" \
        >> "$RESULT_FILE"
}

# ── Initialisation ────────────────────────────────────────────────────────────
log "Hive benchmark – 5 workloads Q1–Q5"
log "Output HDFS : $OUTPUT_BASE"
echo "Hive benchmarks – $(date '+%Y-%m-%d %H:%M:%S')" > "$RESULT_FILE"
echo "" >> "$RESULT_FILE"

# ── Q1 : CountByDay (April 2025) ─────────────────────────────────────────────
run_query "Q1_CountByDay" \
    "SELECT dt, COUNT(*) FROM ${HIVE_TABLE} WHERE year=2025 AND month=4 GROUP BY dt"

# ── Q2 : AvgTmaxByStation (April 2025) ───────────────────────────────────────
run_query "Q2_AvgTmaxByStation" \
    "SELECT id, AVG(value) FROM ${HIVE_TABLE} WHERE year=2025 AND month=4 AND element='TMAX' AND qflag='' GROUP BY id"

# ── Q3 : MaxPrcpByDay (April 2025) ───────────────────────────────────────────
run_query "Q3_MaxPrcpByDay" \
    "SELECT dt, MAX(value) FROM ${HIVE_TABLE} WHERE year=2025 AND month=4 AND element='PRCP' AND qflag='' GROUP BY dt"

# ── Q4 : MaxPrcpByDay (Q2 2025 – April to June) ──────────────────────────────
run_query "Q4_MaxPrcpByDay_Q2" \
    "SELECT dt, MAX(value) FROM ${HIVE_TABLE} WHERE year=2025 AND month BETWEEN 4 AND 6 AND element='PRCP' AND qflag='' GROUP BY dt"

# ── Q5 : MaxPrcpByDay (full year 2025) ───────────────────────────────────────
run_query "Q5_MaxPrcpByDay_Year" \
    "SELECT dt, MAX(value) FROM ${HIVE_TABLE} WHERE year=2025 AND element='PRCP' AND qflag='' GROUP BY dt"

# ── Résumé ────────────────────────────────────────────────────────────────────
echo ""
echo "╔══════════════════════════════════════════════════════════════════╗"
echo "║              Hive Benchmark Results (Table 5)                    ║"
echo "╠═══════════════════╦═══════════╦══════════╦══════════╦═══════════╣"
printf "║ %-19s ║ %-9s ║ %-8s ║ %-8s ║ %-9s ║\n" "Workload" "Time (s)" "Mappers" "Reducers" "HDFS Read"
echo "╠═══════════════════╬═══════════╬══════════╬══════════╬═══════════╣"
while IFS='|' read -r qname time mappers reducers hdfs; do
    [[ -z "$qname" || "$qname" == Hive* ]] && continue
    printf "║ %-19s ║ %-9s ║ %-8s ║ %-8s ║ %-9s ║\n" \
        "$(echo "$qname" | xargs)" \
        "$(echo "$time"    | sed 's/time=//' | xargs)" \
        "$(echo "$mappers" | sed 's/mappers=//' | xargs)" \
        "$(echo "$reducers"| sed 's/reducers=//' | xargs)" \
        "$(echo "$hdfs"    | sed 's/hdfs_read_bytes=//' | xargs)"
done < "$RESULT_FILE"
echo "╚═══════════════════╩═══════════╩══════════╩══════════╩═══════════╝"

log "Résultats sauvegardés dans $RESULT_FILE"
log "Logs détaillés dans $LOG_DIR/Q*.log"
