#!/usr/bin/env bash
set -Eeuo pipefail
PROJECT_DIR="${PROJECT_DIR:-/data/flc/code/quant/tushare-integration}"
RUNNER="${RICEQUANT_RUNNER:-$PROJECT_DIR/scripts/run_ricequant_jobs.sh}"
export RICEQUANT_IMAGE="${RICEQUANT_IMAGE:-tushare-integration:ricequant-factor-phase1}"
range_start="2015-01-05"
range_end=""
factor_args=()
stock_args=()
all_phase1=0
while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --all-phase1) all_phase1=1; shift ;;
    --start|--end|--factor|--instrument)
      [[ "$#" -ge 2 ]] || { echo "$1 requires a value" >&2; exit 2; }
      case "$1" in
        --start) range_start="$2" ;;
        --end) range_end="$2" ;;
        --factor) factor_args+=(--factor "$2") ;;
        --instrument) stock_args+=(--instrument "$2") ;;
      esac
      shift 2 ;;
    *) echo "Usage: $0 --end DATE (--all-phase1 | --factor NAME ...) [--start DATE] [--instrument CODE ...]" >&2; exit 2 ;;
  esac
done
[[ -n "$range_end" ]] || { echo "--end is required" >&2; exit 2; }
if [[ "$all_phase1" == "1" ]]; then
  [[ "${#factor_args[@]}" == "0" ]] || { echo "--all-phase1 cannot be mixed with --factor" >&2; exit 2; }
  # Local immutable catalog: no API call and no ClickHouse write for expansion.
  phase1_names=$(PYTHONPATH="$PROJECT_DIR${PYTHONPATH:+:$PYTHONPATH}" "${RICEQUANT_PYTHON:-python}" -c \
    'from ricequant_integration.factor_catalog import PHASE1_FACTORS; print("\n".join(PHASE1_FACTORS))')
  while IFS= read -r factor_name; do
    factor_args+=(--factor "$factor_name")
  done <<< "$phase1_names"
fi
[[ "${#factor_args[@]}" -gt 0 ]] || { echo "choose --factor or --all-phase1 explicitly" >&2; exit 2; }
"$RUNNER" backfill --dataset stock_factor_daily --start "$range_start" --end "$range_end" \
  "${factor_args[@]}" "${stock_args[@]}"
