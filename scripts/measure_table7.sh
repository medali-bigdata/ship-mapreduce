#!/usr/bin/env bash
# measure_table7.sh
# Mesure le coût de setup one-time pour Table 7 (GHCN dataset).
#
# Une seule table HBase générique : partition_catalog
# Le row key encode le layout : partition|layout=raw|year=YYYY
#                               partition|layout=partitions|year=YYYY|month=MM
#
# Phases chronométrées :
#   [Yearly]  P1 = upload local → /data/ghcn/raw/year=YYYY/   (index_raw_yearly_to_hbase.py)
#             P2 = scan fichiers + écriture HBase              (index_raw_yearly_to_hbase.py)
#   [Monthly] P3 = repartitionnement HDFS                      (repartition_hdfs_and_write_hbase_metadata.py)
#             P4 = population métadonnées HBase                (repartition_hdfs_and_write_hbase_metadata.py)
#
# La table HBase est pré-créée AVANT les chronomètres.
# La taille yearly est mesurée après P1+P2, avant P3+P4.
# La taille monthly = taille totale après P3+P4 − taille yearly.
#
# Usage : ./scripts/measure_table7.sh [LOCAL_DATASET]
# Défaut LOCAL_DATASET=/home/u1/ghcn_data

set -euo pipefail

# ── Configuration ─────────────────────────────────────────────────────────────
LOCAL_DATASET="${1:-/home/u1/ghcn_data}"
HDFS_RAW="/data/ghcn/raw"
HDFS_MONTHLY="/data/ghcn/partitions"
TABLE="partition_catalog"
SCRIPTS_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT_DIR="$(cd "$SCRIPTS_DIR/.." && pwd)"
LOG_DIR="$SCRIPTS_DIR/table7_logs"
YEARLY_SCRIPT="$ROOT_DIR/src/index_raw_yearly_to_hbase.py"
MONTHLY_SCRIPT="$SCRIPTS_DIR/repartition_hdfs_and_write_hbase_metadata.py"

mkdir -p "$LOG_DIR"

# ── Helpers ───────────────────────────────────────────────────────────────────
log()    { echo "[$(date '+%H:%M:%S')] $*"; }
die()    { echo "[ERROR] $*" >&2; exit 1; }
to_min() { python3 -c "print(f'{$1/60:.2f}')"; }
to_kb()  { python3 -c "print(f'{$1/1024:.1f}')"; }

hbase_script() {
    local tmp
    tmp=$(mktemp --suffix=.hbase)
    cat > "$tmp"
    hbase shell "$tmp" 2>/dev/null || true
    rm -f "$tmp"
}

flush_and_measure() {
    hbase_script <<EOF
flush '$TABLE'
exit
EOF
    sleep 5
    hdfs dfs -du -s "/hbase/data/default/$TABLE" 2>/dev/null | awk '{print $1}'
}

[[ -f "$YEARLY_SCRIPT" ]]  || die "Script manquant : $YEARLY_SCRIPT"
[[ -f "$MONTHLY_SCRIPT" ]] || die "Script manquant : $MONTHLY_SCRIPT"
[[ -d "$LOCAL_DATASET" ]]  || die "Dataset local introuvable : $LOCAL_DATASET"

# ── Phase 0 : Nettoyage HDFS + HBase ─────────────────────────────────────────
log "=== PHASE 0 : Nettoyage ==="

log "  Suppression HDFS $HDFS_RAW et $HDFS_MONTHLY ..."
hdfs dfs -rm -r -f "$HDFS_RAW"     2>/dev/null || true
hdfs dfs -rm -r -f "$HDFS_MONTHLY" 2>/dev/null || true

log "  Suppression des anciennes tables HBase ..."
hbase_script <<'EOF'
disable 'partition_catalog'
drop    'partition_catalog'
disable 'ghcn_meta_yearly'
drop    'ghcn_meta_yearly'
disable 'ghcn_meta_monthly'
drop    'ghcn_meta_monthly'
disable 'partition_metadata'
drop    'partition_metadata'
exit
EOF

log "  Création de la table HBase $TABLE ..."
hbase_script <<EOF
create '$TABLE', 'metadata', 'partition_info'
exit
EOF

log "  Création des répertoires HDFS ..."
hdfs dfs -mkdir -p "$HDFS_RAW"
hdfs dfs -mkdir -p "$HDFS_MONTHLY"

log "=== Phase 0 terminée ==="
echo ""

# ── Phase 1+2 : Yearly – Upload HDFS + indexation HBase ──────────────────────
log "=== PHASE 1+2 : Yearly – Upload local→HDFS (year=YYYY/) + HBase metadata ==="
log "  Source locale : $LOCAL_DATASET"
log "  Destination   : $HDFS_RAW/year=YYYY/"
log "  Table HBase   : $TABLE"

python3 "$YEARLY_SCRIPT" \
    --local-input  "$LOCAL_DATASET" \
    --hdfs-output  "$HDFS_RAW" \
    --hbase-table  "$TABLE" \
    --clean \
    2>&1 | tee "$LOG_DIR/yearly_run.log"

YEARLY_HDFS_S=$(awk  -F= '/\[TIMING\] upload_seconds/{print $2}'              "$LOG_DIR/yearly_run.log" | tail -1)
YEARLY_SCAN_S=$(awk  -F= '/\[TIMING\] scan_seconds/{print $2}'                "$LOG_DIR/yearly_run.log" | tail -1)
YEARLY_HBASE_WRITE_S=$(awk -F= '/\[TIMING\] hbase_write_seconds/{print $2}'   "$LOG_DIR/yearly_run.log" | tail -1)
YEARLY_HBASE_S=$(awk -F= '/\[TIMING\] total_hbase_phase_seconds/{print $2}'   "$LOG_DIR/yearly_run.log" | tail -1 | awk '{print $1}')

log "  -> Upload HDFS  : ${YEARLY_HDFS_S}s"
log "  -> HBase phase  : ${YEARLY_HBASE_S}s  (scan=${YEARLY_SCAN_S}s + write=${YEARLY_HBASE_WRITE_S}s)"

# Mesure taille HBase après yearly seulement
log "  Mesure taille HBase (yearly rows uniquement) ..."
YEARLY_BYTES=$(flush_and_measure)
log "  -> Yearly metadata size : ${YEARLY_BYTES} octets"
echo ""

# ── Phase 3+4 : Monthly – Repartitionnement HDFS + HBase ─────────────────────
log "=== PHASE 3+4 : Monthly – Repartitionnement HDFS + HBase metadata ==="
log "  Source HDFS   : $HDFS_RAW  (layout year=YYYY/, scan récursif)"
log "  Destination   : $HDFS_MONTHLY"
log "  Table HBase   : $TABLE"
log "  (timings internes partitioning_seconds / hbase_seconds utilisés)"

python3 "$MONTHLY_SCRIPT" \
    --hdfs-input    "$HDFS_RAW" \
    --hdfs-root     "$HDFS_MONTHLY" \
    --hbase-table   "$TABLE" \
    --target-size-mb 128 \
    2>&1 | tee "$LOG_DIR/monthly_run.log"

MONTHLY_HDFS_S=$(awk  -F= '/\[TIMING\] partitioning_seconds/{print $2}' "$LOG_DIR/monthly_run.log" | tail -1)
MONTHLY_HBASE_S=$(awk -F= '/\[TIMING\] hbase_seconds/{print $2}'         "$LOG_DIR/monthly_run.log" | tail -1)

log "  -> HDFS repartitioning : ${MONTHLY_HDFS_S}s"
log "  -> HBase population    : ${MONTHLY_HBASE_S}s"

# Mesure taille totale puis calcul portion monthly
log "  Mesure taille HBase (table complète, yearly + monthly) ..."
TOTAL_BYTES=$(flush_and_measure)
MONTHLY_BYTES=$(( TOTAL_BYTES - YEARLY_BYTES ))
log "  -> Total table : ${TOTAL_BYTES} octets"
log "  -> Monthly metadata size (total − yearly) : ${MONTHLY_BYTES} octets"
echo ""

# ── Conversions pour Table 7 ──────────────────────────────────────────────────
YEARLY_HDFS_MIN=$(to_min  "$YEARLY_HDFS_S")
YEARLY_HBASE_MIN=$(to_min "$YEARLY_HBASE_S")
YEARLY_TOTAL_MIN=$(python3 -c "print(f'{(float(\"$YEARLY_HDFS_S\")+float(\"$YEARLY_HBASE_S\"))/60:.2f}')")
YEARLY_SIZE_KB=$(to_kb "$YEARLY_BYTES")

MONTHLY_HDFS_MIN=$(python3  -c "print(f'{float(\"$MONTHLY_HDFS_S\")/60:.2f}')")
MONTHLY_HBASE_MIN=$(python3 -c "print(f'{float(\"$MONTHLY_HBASE_S\")/60:.2f}')")
MONTHLY_TOTAL_MIN=$(python3 -c "print(f'{(float(\"$MONTHLY_HDFS_S\")+float(\"$MONTHLY_HBASE_S\"))/60:.2f}')")
MONTHLY_SIZE_KB=$(to_kb "$MONTHLY_BYTES")

# ── Table 7 ───────────────────────────────────────────────────────────────────
echo ""
echo "╔══════════════════════════════════════════════════════════════════════╗"
echo "║         Table 7 – One-time metadata setup cost (GHCN dataset)       ║"
echo "╠═══════════════════════════════════╦══════════════════╦══════════════╣"
printf "║ %-33s ║ %-16s ║ %-12s ║\n" "Step" "Yearly part."    "Monthly part."
echo "╠═══════════════════════════════════╬══════════════════╬══════════════╣"
printf "║ %-33s ║ ~%-15s ║ ~%-11s ║\n" "HDFS ingestion"            "${YEARLY_HDFS_MIN} min"   "${MONTHLY_HDFS_MIN} min"
printf "║ %-33s ║ ~%-15s ║ ~%-11s ║\n" "HBase metadata population" "${YEARLY_HBASE_MIN} min"  "${MONTHLY_HBASE_MIN} min"
printf "║ %-33s ║ ~%-15s ║ ~%-11s ║\n" "Total setup time"          "${YEARLY_TOTAL_MIN} min"  "${MONTHLY_TOTAL_MIN} min"
printf "║ %-33s ║ ~%-15s ║ ~%-11s ║\n" "HBase metadata size"       "${YEARLY_SIZE_KB} KB"     "${MONTHLY_SIZE_KB} KB"
echo "╚═══════════════════════════════════╩══════════════════╩══════════════╝"
echo ""

# ── Résultats bruts ───────────────────────────────────────────────────────────
RESULT_FILE="$LOG_DIR/table7_results.txt"
{
    echo "Table 7 results – $(date '+%Y-%m-%d %H:%M:%S')"
    echo "HBase table : $TABLE"
    echo ""
    echo "Yearly HDFS upload           : ${YEARLY_HDFS_S} s  = ${YEARLY_HDFS_MIN} min"
    echo "Yearly HBase metadata        : ${YEARLY_HBASE_S} s = ${YEARLY_HBASE_MIN} min"
    echo "  (scan=${YEARLY_SCAN_S}s, hbase_write=${YEARLY_HBASE_WRITE_S}s)"
    echo "Yearly total                 : ${YEARLY_TOTAL_MIN} min"
    echo "Yearly HBase size            : ${YEARLY_BYTES} B = ${YEARLY_SIZE_KB} KB"
    echo ""
    echo "Monthly HDFS repartitioning  : ${MONTHLY_HDFS_S} s  = ${MONTHLY_HDFS_MIN} min"
    echo "Monthly HBase metadata       : ${MONTHLY_HBASE_S} s = ${MONTHLY_HBASE_MIN} min"
    echo "Monthly total                : ${MONTHLY_TOTAL_MIN} min"
    echo "Monthly HBase size           : ${MONTHLY_BYTES} B = ${MONTHLY_SIZE_KB} KB"
} | tee "$RESULT_FILE"

log "Résultats sauvegardés dans $RESULT_FILE"
log "Logs détaillés dans $LOG_DIR/"
