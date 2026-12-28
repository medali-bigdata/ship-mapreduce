#!/usr/bin/env bash
# =============================================================================
# run_all_experiments_v2.sh
# Expérimentations complètes — Dataset 6 ans (2021-2026)
# 4 systèmes × 5 requêtes × 3 runs = 60 jobs
# Métriques : Table 5 (temps, splits, HDFS) + Table 7 (getSplits decomposition Q4)
# =============================================================================
set -uo pipefail

# ── Chemins ──────────────────────────────────────────────────────────────────
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
EXP_DIR="$ROOT/scripts/experiments_v2"
LOG_6Y="$EXP_DIR/6y"
PROGRESS="$EXP_DIR/progress.log"

OPT_JAR="$ROOT/target/ghcn-mapreduce-optimized-1.0-SNAPSHOT.jar"
CLASSIC_JAR="/home/u1/hadoop-classic-jobs/target/hadoop-classic-jobs-1.0-SNAPSHOT.jar"
PKG_OPT="com.example.hadoop.optimized.jobs"
PKG_CLS="com.example.hadoop.classic"

HDFS_RAW="/data/ghcn/raw"
HDFS_MONTHLY="/data/ghcn/partitions"
HBASE_TABLE="partition_catalog"
OUTPUT_BASE="/user/u1/exp_v2"

RUNS=3
SLEEP_BETWEEN_RUNS=30   # secondes
TIMEOUT=600             # secondes par job

# ── Vérifications ─────────────────────────────────────────────────────────────
[[ -f "$OPT_JAR"     ]] || { echo "[ERROR] JAR optimisé absent : $OPT_JAR";  exit 1; }
[[ -f "$CLASSIC_JAR" ]] || { echo "[ERROR] JAR classique absent : $CLASSIC_JAR"; exit 1; }

# ── Helpers ───────────────────────────────────────────────────────────────────
ts()  { date '+%Y-%m-%d %H:%M:%S'; }
log() { echo "[$(ts)] $*" | tee -a "$EXP_DIR/master.log"; }

progress() {
    local status="$1" label="$2"
    echo "$(ts)|${label}|${status}" >> "$PROGRESS"
}

extract_metrics() {
    local log_file="$1"
    # Retourne: time_s|splits_kept|splits_pruned|fallback_splits|mappers|reducers|hdfs_bytes|map_records
    local time_s splits_kept splits_pruned fallback_splits mappers reducers hdfs_bytes map_records

    time_s=$(grep       "^ELAPSED_S="                              "$log_file" 2>/dev/null | grep -oP "=\K.*" || echo "-")
    splits_kept=$(grep  "\[PRUNING-METRICS\] returned_splits="     "$log_file" | tail -1 | grep -oP "=\K[0-9]+" || echo "-")
    splits_pruned=$(grep "\[PRUNING-METRICS\] splits_pruned="      "$log_file" | tail -1 | grep -oP "=\K[0-9]+" || echo "-")
    fallback_splits=$(grep "\[PRUNING-METRICS\] fallback_splits="  "$log_file" | tail -1 | grep -oP "=\K[0-9]+" || echo "-")
    mappers=$(grep      "Launched map tasks="                       "$log_file" | tail -1 | grep -oP "=\K[0-9]+"    || echo "-")
    reducers=$(grep     "Launched reduce tasks="                    "$log_file" | tail -1 | grep -oP "=\K[0-9]+"    || echo "-")
    hdfs_bytes=$(grep   "HDFS: Number of bytes read="              "$log_file" | tail -1 | grep -oP "=\K[0-9]+"    || echo "-")
    map_records=$(grep  "Map input records="                        "$log_file" | tail -1 | grep -oP "=\K[0-9,]+" | tr -d ',' || echo "-")

    echo "${time_s}|${splits_kept}|${splits_pruned}|${fallback_splits}|${mappers}|${reducers}|${hdfs_bytes}|${map_records}"
}

extract_pruning_decomp() {
    # Table 7 : décomposition getSplits pour Q4
    local log_file="$1"
    local getSplits hbase_open hbase_lookup fallback_gen fallback_count pruned_gen rpc
    getSplits=$(grep   "\[PRUNING-METRICS\] getSplits_total_ms="            "$log_file" | tail -1 | grep -oP "=\K[0-9.]+" || echo "-")
    hbase_open=$(grep  "\[PRUNING-METRICS\] hbase_open_ms="                 "$log_file" | tail -1 | grep -oP "=\K[0-9.]+" || echo "-")
    hbase_lookup=$(grep "\[PRUNING-METRICS\] hbase_lookup_total_ms="        "$log_file" | tail -1 | grep -oP "=\K[0-9.]+" || echo "-")
    fallback_gen=$(grep "\[PRUNING-METRICS\] fallback_split_generation_ms=" "$log_file" | tail -1 | grep -oP "=\K[0-9.]+" || echo "-")
    fallback_count=$(grep "\[PRUNING-METRICS\] fallback_count_ms="          "$log_file" | tail -1 | grep -oP "=\K[0-9.]+" || echo "-")
    pruned_gen=$(grep  "\[PRUNING-METRICS\] pruned_split_generation_ms="    "$log_file" | tail -1 | grep -oP "=\K[0-9.]+" || echo "-")
    rpc=$(grep         "\[PRUNING-METRICS\] hbase_rpc_count="               "$log_file" | tail -1 | grep -oP "=\K[0-9]+"  || echo "-")
    echo "${getSplits}|${hbase_open}|${hbase_lookup}|${fallback_gen}|${fallback_count}|${pruned_gen}|${rpc}"
}

run_job() {
    local label="$1"      # ex: Q1_MR_6y
    local system="$2"     # classic | opt_yearly | opt_monthly | hive
    local run_n="$3"      # 1 2 3
    local job_cmd="$4"    # commande hadoop complète sauf output
    local output="${OUTPUT_BASE}/${label}_run${run_n}"
    local log_file="${LOG_6Y}/${system}/${label}_run${run_n}.log"

    hdfs dfs -rm -r -f "$output" 2>/dev/null || true

    log "  ► ${label} run${run_n}..."
    local t0 t1 elapsed_s status

    t0=$(date +%s%3N)
    if timeout "$TIMEOUT" bash -c "$job_cmd '$output'" > "$log_file" 2>&1; then
        status="OK"
    else
        status="FAIL"
    fi
    t1=$(date +%s%3N)
    elapsed_s=$(python3 -c "print(f'{($t1-$t0)/1000:.2f}')")
    echo "ELAPSED_S=${elapsed_s}" >> "$log_file"

    if [[ "$status" == "FAIL" ]]; then
        log "  ✗ ${label} run${run_n} FAILED (${elapsed_s}s) — retry..."
        progress "RETRY" "${label}_run${run_n}"
        hdfs dfs -rm -r -f "$output" 2>/dev/null || true
        t0=$(date +%s%3N)
        if timeout "$TIMEOUT" bash -c "$job_cmd '$output'" >> "$log_file" 2>&1; then
            status="OK"
        else
            status="FAIL"
        fi
        t1=$(date +%s%3N)
        elapsed_s=$(python3 -c "print(f'{($t1-$t0)/1000:.2f}')")
        echo "ELAPSED_S=${elapsed_s}" >> "$log_file"
    fi

    local metrics decomp
    metrics=$(extract_metrics "$log_file")
    log "  ${status} ${label} run${run_n} | ${elapsed_s}s | splits=$(echo "$metrics" | cut -d'|' -f2)/$(echo "$metrics" | cut -d'|' -f4) | hdfs=$(echo "$metrics" | cut -d'|' -f7)B"
    progress "$status" "${label}_run${run_n}"

    # Table 7 decomposition (Q4 optimisé uniquement)
    if [[ "$label" == Q4_Year* || "$label" == Q4_Month* ]]; then
        decomp=$(extract_pruning_decomp "$log_file")
        log "  [TABLE7] getSplits=$(echo "$decomp"|cut -d'|' -f1)ms | open=$(echo "$decomp"|cut -d'|' -f2)ms | lookup=$(echo "$decomp"|cut -d'|' -f3)ms | fallback_gen=$(echo "$decomp"|cut -d'|' -f4)ms | fallback_cnt=$(echo "$decomp"|cut -d'|' -f5)ms | pruned_gen=$(echo "$decomp"|cut -d'|' -f6)ms"
    fi

    hdfs dfs -rm -r -f "$output" 2>/dev/null || true
    sleep "$SLEEP_BETWEEN_RUNS"
}

# ── Initialisation ─────────────────────────────────────────────────────────────
mkdir -p "$EXP_DIR" "${LOG_6Y}/classic" "${LOG_6Y}/opt_yearly" "${LOG_6Y}/opt_monthly" "${LOG_6Y}/hive"

echo "# Expérimentations v2 — 6 ans — $(ts)" > "$PROGRESS"
echo "# timestamp|label|status" >> "$PROGRESS"

log "============================================================"
log " Expérimentations Phase 3 — Dataset 6 ans (2021-2026)"
log " ${RUNS} runs × 5 requêtes × 4 systèmes = $((RUNS*5*4)) jobs"
log "============================================================"

# =============================================================================
# 1. TABLE 7 EN PREMIER : Q4 optimisé yearly + monthly (validation rapide)
# =============================================================================
log ""
log "━━━ TABLE 7 : Décomposition getSplits Q4 (yearly + monthly) ━━━"

for run in $(seq 1 $RUNS); do
    run_job "Q4_Year_6y" "opt_yearly" "$run" \
        "hadoop jar $OPT_JAR $PKG_OPT.MaxPrcpByDayJob \
         -Doptimized.pruning.enabled=true \
         -Doptimized.hbase.metadata.table=$HBASE_TABLE \
         -Doptimized.fallback.enabled=false \
         -Doptimized.input.layout=raw \
         -Doptimized.filter.keys=year,month \
         -Doptimized.filter.year=2025 \
         -Doptimized.filter.month.from=4 \
         -Doptimized.filter.month.to=6 \
         $HDFS_RAW"
done

for run in $(seq 1 $RUNS); do
    run_job "Q4_Month_6y" "opt_monthly" "$run" \
        "hadoop jar $OPT_JAR $PKG_OPT.MaxPrcpByDayJob \
         -Doptimized.pruning.enabled=true \
         -Doptimized.hbase.metadata.table=$HBASE_TABLE \
         -Doptimized.fallback.enabled=false \
         -Doptimized.input.layout=partitions \
         -Doptimized.filter.keys=year,month \
         -Doptimized.filter.date.from=20250401 \
         -Doptimized.filter.date.to=20250630 \
         $HDFS_MONTHLY"
done

# =============================================================================
# 2. CLASSIC MR — full scan 6 ans
# =============================================================================
log ""
log "━━━ MR CLASSIQUE — Full scan 6 ans ━━━"

declare -A CLS_JOBS=(
    [Q1_MR_6y]="CountByDayJob"
    [Q2_MR_6y]="AvgTmaxByStationJob"
    [Q3_MR_6y]="MaxPrcpByDayJob"
    [Q4_MR_6y]="MaxPrcpByDayJob"
    [Q5_MR_6y]="MaxPrcpByDayJob"
)

for q in Q1_MR_6y Q2_MR_6y Q3_MR_6y Q4_MR_6y Q5_MR_6y; do
    job_class="${CLS_JOBS[$q]}"
    for run in $(seq 1 $RUNS); do
        run_job "$q" "classic" "$run" \
            "hadoop jar $CLASSIC_JAR ${PKG_CLS}.${job_class} $HDFS_RAW"
    done
done

# =============================================================================
# 3. MR OPTIMISÉ YEARLY — pruning par fichier annuel
# =============================================================================
log ""
log "━━━ MR OPTIMISÉ YEARLY ━━━"

declare -A YEAR_JOBS=(
    [Q1_Year_6y]="$PKG_OPT.CountByDayJob|-Doptimized.filter.keys=year,month -Doptimized.filter.year=2025 -Doptimized.filter.month=04"
    [Q2_Year_6y]="$PKG_OPT.AvgTmaxByStationJob|-Doptimized.filter.keys=year,month -Doptimized.filter.year=2025 -Doptimized.filter.month=04"
    [Q3_Year_6y]="$PKG_OPT.MaxPrcpByDayJob|-Doptimized.filter.keys=year,month -Doptimized.filter.year=2025 -Doptimized.filter.month=04"
    [Q4_Year_6y]="$PKG_OPT.MaxPrcpByDayJob|-Doptimized.filter.keys=year,month -Doptimized.filter.year=2025 -Doptimized.filter.month.from=4 -Doptimized.filter.month.to=6"
    [Q5_Year_6y]="$PKG_OPT.MaxPrcpByDayJob|-Doptimized.filter.keys=year -Doptimized.filter.year=2025"
)

for q in Q1_Year_6y Q2_Year_6y Q3_Year_6y Q4_Year_6y Q5_Year_6y; do
    IFS='|' read -r job_class filters <<< "${YEAR_JOBS[$q]}"
    for run in $(seq 1 $RUNS); do
        run_job "$q" "opt_yearly" "$run" \
            "hadoop jar $OPT_JAR ${job_class} \
             -Doptimized.pruning.enabled=true \
             -Doptimized.hbase.metadata.table=$HBASE_TABLE \
             -Doptimized.fallback.enabled=false \
             -Doptimized.input.layout=raw \
             ${filters} \
             $HDFS_RAW"
    done
done

# =============================================================================
# 4. MR OPTIMISÉ MONTHLY — pruning par partition mensuelle
# =============================================================================
log ""
log "━━━ MR OPTIMISÉ MONTHLY ━━━"

declare -A MONTH_JOBS=(
    [Q1_Month_6y]="$PKG_OPT.CountByDayJob|-Doptimized.filter.keys=year,month -Doptimized.filter.year=2025 -Doptimized.filter.month=04"
    [Q2_Month_6y]="$PKG_OPT.AvgTmaxByStationJob|-Doptimized.filter.keys=year,month,element -Doptimized.filter.year=2025 -Doptimized.filter.month=04 -Doptimized.filter.element=TMAX"
    [Q3_Month_6y]="$PKG_OPT.MaxPrcpByDayJob|-Doptimized.filter.keys=year,month -Doptimized.filter.year=2025 -Doptimized.filter.month=04"
    [Q4_Month_6y]="$PKG_OPT.MaxPrcpByDayJob|-Doptimized.filter.keys=year,month -Doptimized.filter.date.from=20250401 -Doptimized.filter.date.to=20250630"
    [Q5_Month_6y]="$PKG_OPT.MaxPrcpByDayJob|-Doptimized.filter.keys=year,month -Doptimized.filter.date.from=20250101 -Doptimized.filter.date.to=20251231"
)

for q in Q1_Month_6y Q2_Month_6y Q3_Month_6y Q4_Month_6y Q5_Month_6y; do
    IFS='|' read -r job_class filters <<< "${MONTH_JOBS[$q]}"
    for run in $(seq 1 $RUNS); do
        run_job "$q" "opt_monthly" "$run" \
            "hadoop jar $OPT_JAR ${job_class} \
             -Doptimized.pruning.enabled=true \
             -Doptimized.hbase.metadata.table=$HBASE_TABLE \
             -Doptimized.fallback.enabled=false \
             -Doptimized.input.layout=partitions \
             ${filters} \
             $HDFS_MONTHLY"
    done
done

# =============================================================================
# 5. HIVE — partition pruning SQL
# =============================================================================
log ""
log "━━━ HIVE ━━━"

HIVE_SETTINGS="SET hive.execution.engine=mr; SET hive.input.format=org.apache.hadoop.hive.ql.io.HiveInputFormat; SET hive.auto.convert.join=false; SET hive.vectorized.execution.enabled=false; SET mapreduce.input.fileinputformat.split.maxsize=134217728; SET mapred.max.split.size=134217728; USE climate;"

declare -A HIVE_SQL=(
    [Q1_Hive_6y]="SELECT dt, COUNT(*) FROM ghcn WHERE year=2025 AND month=4 GROUP BY dt"
    [Q2_Hive_6y]="SELECT id, AVG(value) FROM ghcn WHERE year=2025 AND month=4 AND element='TMAX' AND qflag='' GROUP BY id"
    [Q3_Hive_6y]="SELECT dt, MAX(value) FROM ghcn WHERE year=2025 AND month=4 AND element='PRCP' AND qflag='' GROUP BY dt"
    [Q4_Hive_6y]="SELECT dt, MAX(value) FROM ghcn WHERE year=2025 AND month BETWEEN 4 AND 6 AND element='PRCP' AND qflag='' GROUP BY dt"
    [Q5_Hive_6y]="SELECT dt, MAX(value) FROM ghcn WHERE year=2025 AND element='PRCP' AND qflag='' GROUP BY dt"
)

for q in Q1_Hive_6y Q2_Hive_6y Q3_Hive_6y Q4_Hive_6y Q5_Hive_6y; do
    sql="${HIVE_SQL[$q]}"
    output_path="${OUTPUT_BASE}/${q}"
    log_file="${LOG_6Y}/hive/${q}.log"
    for run in $(seq 1 $RUNS); do
        log_file="${LOG_6Y}/hive/${q}_run${run}.log"
        hdfs dfs -rm -r -f "${output_path}_run${run}" 2>/dev/null || true
        log "  ► ${q} run${run}..."
        t0=$(date +%s%3N)
        if timeout "$TIMEOUT" hive -e "${HIVE_SETTINGS} INSERT OVERWRITE DIRECTORY '${output_path}_run${run}' ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' ${sql}" > "$log_file" 2>&1; then
            status="OK"
        else
            status="FAIL"
        fi
        t1=$(date +%s%3N)
        elapsed_s=$(python3 -c "print(f'{($t1-$t0)/1000:.2f}')")
        echo "ELAPSED_S=${elapsed_s}" >> "$log_file"

        mappers=$(grep -oP "Launched map tasks=\K[0-9]+"    "$log_file" | tail -1 || echo "-")
        reducers=$(grep -oP "Launched reduce tasks=\K[0-9]+" "$log_file" | tail -1 || echo "-")
        hdfs_b=$(grep   "HDFS: Number of bytes read="        "$log_file" | tail -1 | grep -oP "=\K[0-9]+" || echo "-")

        log "  ${status} ${q} run${run} | ${elapsed_s}s | mappers=${mappers} | reducers=${reducers} | hdfs=${hdfs_b}B"
        progress "$status" "${q}_run${run}"
        hdfs dfs -rm -r -f "${output_path}_run${run}" 2>/dev/null || true
        sleep "$SLEEP_BETWEEN_RUNS"
    done
done

# =============================================================================
# RÉSUMÉ FINAL
# =============================================================================
log ""
log "============================================================"
log " TERMINÉ — $(ts)"
total_ok=$(grep -c "|OK$" "$PROGRESS" 2>/dev/null || echo 0)
total_fail=$(grep -c "|FAIL$" "$PROGRESS" 2>/dev/null || echo 0)
log " Jobs OK   : $total_ok"
log " Jobs FAIL : $total_fail"
log " Logs      : $LOG_6Y"
log "============================================================"
log ""
log "Prochaine étape : extraire les métriques"
log "  python3 scripts/extract_metrics_v2.py"
