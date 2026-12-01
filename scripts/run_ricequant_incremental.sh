#!/usr/bin/env bash
set -Eeuo pipefail

# Crontab entry point for every implemented RiceQuant incremental dataset.
# Calendar and instrument snapshots are dependencies and are added by the
# runner automatically, so they must not be scheduled as separate jobs.
PROJECT_DIR="${PROJECT_DIR:-/data/flc/code/quant/tushare-integration}"
RUNNER="$PROJECT_DIR/scripts/run_ricequant_jobs.sh"
DWD_RUNNER="${RICEQUANT_DWD_RUNNER:-$PROJECT_DIR/scripts/run_ricequant_dwd.sh}"
INCLUDE_TICK="${RICEQUANT_INCLUDE_TICK:-1}"
INCLUDE_MATRIX="${RICEQUANT_INCLUDE_MATRIX:-0}"
LOG_DIR="${RICEQUANT_LOG_DIR:-$PROJECT_DIR/logs}"
CRON_LOG="${RICEQUANT_CRON_LOG_FILE:-$LOG_DIR/ricequant-incremental-cron-$(date +%Y%m%d).log}"

mkdir -p "$LOG_DIR"
exec >>"$CRON_LOG" 2>&1

echo "[$(date '+%F %T')] RiceQuant incremental cron wrapper started. include_tick=$INCLUDE_TICK include_matrix=$INCLUDE_MATRIX"

if [[ ! -x "$RUNNER" ]]; then
  echo "RiceQuant runner is missing or not executable: $RUNNER" >&2
  exit 1
fi

case "$INCLUDE_TICK" in
  0|1) ;;
  *)
    echo "RICEQUANT_INCLUDE_TICK must be 0 or 1" >&2
    exit 2
    ;;
esac

case "$INCLUDE_MATRIX" in
  0|1) ;;
  *) echo "RICEQUANT_INCLUDE_MATRIX must be 0 or 1" >&2; exit 2 ;;
esac

datasets=(
  option_instruments
  option_contract_property
  option_daily
  index_daily
  index_components
  index_weights
  index_weights_ex
  stock_daily
  stock_minute
  stock_ex_factor
  stock_split
  stock_dividend_info
  stock_connect_holding_details
  fund_holdings
  financial_income
  financial_balance
  financial_cashflow
  financial_metric
  concept_catalog
  concept_members
  concept_snapshot
  industry_mapping
  industry_members
  industry_snapshot
  sector_snapshot
)

# Explicit rollout keeps existing production images compatible with this host
# script. Enable only after selecting an image containing these contracts.
matrix_datasets=(
  stock_turnover_rate
  stock_shares
  stock_valuation
  stock_connect
  stock_securities_margin
  stock_holder_number
  stock_abnormal
  stock_abnormal_detail
  stock_main_shareholder
  stock_main_floatholder
)
if [[ "$INCLUDE_MATRIX" == "1" ]]; then
  datasets+=("${matrix_datasets[@]}")
fi

if [[ "$INCLUDE_TICK" == "1" ]]; then
  datasets+=(tick)
fi

args=(incremental)
for dataset in "${datasets[@]}"; do
  args+=(--dataset "$dataset")
done

status=0
"$RUNNER" "${args[@]}" || status=$?

if [[ "$status" == "0" ]]; then
  "$DWD_RUNNER" || status=$?
else
  echo "[$(date '+%F %T')] Skipping RiceQuant DWD sync because ingestion failed."
fi

echo "[$(date '+%F %T')] RiceQuant incremental cron wrapper finished. exit_code=$status"
exit "$status"
