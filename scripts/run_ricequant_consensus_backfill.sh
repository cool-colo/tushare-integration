#!/usr/bin/env bash
set -Eeuo pipefail
PROJECT_DIR="${PROJECT_DIR:-/data/flc/code/quant/tushare-integration}"
RUNNER="${RICEQUANT_RUNNER:-$PROJECT_DIR/scripts/run_ricequant_jobs.sh}"
DWD_RUNNER="${RICEQUANT_DWD_RUNNER:-$PROJECT_DIR/scripts/run_ricequant_dwd.sh}"
export RICEQUANT_IMAGE="${RICEQUANT_IMAGE:-tushare-integration:ricequant-consensus-fix}"
range_start="2015-01-01"
range_end=""
datasets=()
scope_args=()
date_rule=""
while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --start|--end|--dataset|--instrument|--consensus-date-rule|--consensus-report-range)
      [[ "$#" -ge 2 ]] || { echo "$1 requires a value" >&2; exit 2; }
      case "$1" in
        --start) range_start="$2" ;;
        --end) range_end="$2" ;;
        --dataset)
          case "$2" in stock_consensus_indicator|stock_consensus_comp_indicators) datasets+=("$2") ;;
            *) echo "Unknown consensus dataset: $2" >&2; exit 2 ;; esac ;;
        --consensus-date-rule) date_rule="$2"; scope_args+=("$1" "$2") ;;
        *) scope_args+=("$1" "$2") ;;
      esac
      shift 2 ;;
    *) echo "Usage: $0 --end DATE [--start DATE] [--dataset stock_consensus_NAME] [--instrument CODE] [--consensus-date-rule rice_create_tm|rpt_dt] [--consensus-report-range 0|3]" >&2; exit 2 ;;
  esac
done
[[ -n "$range_end" ]] || { echo "--end is required; repeat the same command to resume" >&2; exit 2; }
if [[ "${#datasets[@]}" == "0" ]]; then
  datasets=(stock_consensus_indicator stock_consensus_comp_indicators)
fi
args=(backfill --start "$range_start" --end "$range_end")
dwd_args=()
for dataset in "${datasets[@]}"; do
  args+=(--dataset "$dataset")
  dwd_args+=(--table "dwd_ricequant_$dataset")
done
echo "RiceQuant consensus backfill range=$range_start..$range_end report_date_axis=${date_rule:-rice_create_tm} image=$RICEQUANT_IMAGE"
# The CLI exits 75 on consensus quota pause, so a partial bundle cannot reach DWD.
"$RUNNER" "${args[@]}" "${scope_args[@]}"
"$DWD_RUNNER" "${dwd_args[@]}"
