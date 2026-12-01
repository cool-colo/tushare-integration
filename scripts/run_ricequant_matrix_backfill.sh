#!/usr/bin/env bash
set -Eeuo pipefail

PROJECT_DIR="${PROJECT_DIR:-/data/flc/code/quant/tushare-integration}"
RUNNER="${RICEQUANT_RUNNER:-$PROJECT_DIR/scripts/run_ricequant_jobs.sh}"
DWD_RUNNER="${RICEQUANT_DWD_RUNNER:-$PROJECT_DIR/scripts/run_ricequant_dwd.sh}"
# Default applies to this NEW helper's children only, not existing cron jobs.
export RICEQUANT_IMAGE="${RICEQUANT_IMAGE:-tushare-integration:ricequant-matrix}"
range_start="2015-01-01"
range_end=""
scope_args=()
while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --start|--end|--instrument)
      [[ "$#" -ge 2 ]] || { echo "$1 requires a value" >&2; exit 2; }
      case "$1" in
        --start) range_start="$2" ;;
        --end) range_end="$2" ;;
        --instrument) scope_args+=(--instrument "$2") ;;
      esac
      shift 2
      ;;
    *) echo "Usage: $0 --end YYYY-MM-DD [--start YYYY-MM-DD] [--instrument CODE ...]" >&2; exit 2 ;;
  esac
done
[[ -n "$range_end" ]] || { echo "--end is required; reuse the same end date when resuming" >&2; exit 2; }
[[ -x "$RUNNER" && -x "$DWD_RUNNER" ]] || { echo "RiceQuant runners must be executable" >&2; exit 1; }

datasets=(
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
args=(backfill --start "$range_start" --end "$range_end")
dwd_args=()
for dataset in "${datasets[@]}"; do
  args+=(--dataset "$dataset")
  dwd_args+=(--table "dwd_ricequant_${dataset}")
done
echo "RiceQuant matrix backfill range=$range_start..$range_end image=$RICEQUANT_IMAGE"
# Failure/quota pause exits here: never build DWD from an incomplete bundle.
"$RUNNER" "${args[@]}" "${scope_args[@]}"
"$DWD_RUNNER" "${dwd_args[@]}"
