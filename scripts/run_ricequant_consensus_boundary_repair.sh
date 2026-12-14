#!/usr/bin/env bash
set -Eeuo pipefail
PROJECT_DIR="${PROJECT_DIR:-/data/flc/code/quant/tushare-integration}"
RUNNER="${RICEQUANT_RUNNER:-$PROJECT_DIR/scripts/run_ricequant_jobs.sh}"
export RICEQUANT_IMAGE="${RICEQUANT_IMAGE:-tushare-integration:ricequant-consensus-fix}"
range_start="2015-01-01"
range_end=""
scope=()
while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --start|--end|--instrument)
      [[ "$#" -ge 2 ]] || { echo "$1 requires a value" >&2; exit 2; }
      case "$1" in --start) range_start="$2" ;; --end) range_end="$2" ;; --instrument) scope+=("$1" "$2") ;; esac
      shift 2 ;;
    *) echo "Usage: $0 --end DATE [--start DATE] [--instrument CODE ...]" >&2; exit 2 ;;
  esac
done
[[ -n "$range_end" ]] || { echo "--end is required" >&2; exit 2; }
# Only repair legacy completed request end days. Do not download other history
# or build DWD while the original full backfill is still incomplete.
"$RUNNER" repair-consensus-boundaries --dataset stock_consensus_indicator \
  --start "$range_start" --end "$range_end" "${scope[@]}"
