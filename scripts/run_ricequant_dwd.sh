#!/usr/bin/env bash
set -Eeuo pipefail

PROJECT_DIR="${PROJECT_DIR:-/data/flc/code/quant/tushare-integration}"
CONFIG_FILE="${TUSHARE_CONFIG_FILE:-$PROJECT_DIR/config.yaml}"
IMAGE="${RICEQUANT_DWD_IMAGE:-${RICEQUANT_IMAGE:-tushare-integration:ricequant-v1}}"
DOCKER_BIN="${DOCKER_BIN:-docker}"
USE_SUDO="${USE_SUDO:-auto}"
LOCK_FILE="${RICEQUANT_DWD_LOCK_FILE:-/tmp/ricequant-dwd-sync.lock}"
INCLUDE_MATRIX="${RICEQUANT_INCLUDE_MATRIX:-0}"
case "$INCLUDE_MATRIX" in
  0|1) ;;
  *) echo "RICEQUANT_INCLUDE_MATRIX must be 0 or 1" >&2; exit 2 ;;
esac

if [[ ! -f "$CONFIG_FILE" ]]; then
  echo "Missing DWD config file: $CONFIG_FILE" >&2
  exit 1
fi

exec 9>"$LOCK_FILE"
if ! flock -n 9; then
  echo "[$(date '+%F %T')] Another RiceQuant DWD sync is active; exiting."
  exit 1
fi

DOCKER_PREFIX=()
if [[ "$USE_SUDO" == "1" ]]; then
  DOCKER_PREFIX=(sudo)
elif [[ "$USE_SUDO" == "auto" && "$EUID" -ne 0 ]] && command -v sudo >/dev/null 2>&1; then
  DOCKER_PREFIX=(sudo)
fi

docker_cmd() {
  "${DOCKER_PREFIX[@]}" "$DOCKER_BIN" "$@"
}

tables=(
  dwd_ricequant_stock_connect_holding_detail
  dwd_ricequant_fund_holding
  dwd_ricequant_stock_dividend_info
  dwd_ricequant_stock_turnover_rate
  dwd_ricequant_stock_shares
  dwd_ricequant_stock_valuation
  dwd_ricequant_stock_connect
  dwd_ricequant_stock_securities_margin
  dwd_ricequant_stock_holder_number
  dwd_ricequant_stock_abnormal
  dwd_ricequant_stock_abnormal_detail
  dwd_ricequant_stock_main_shareholder
  dwd_ricequant_stock_main_floatholder
)

# No arguments preserves the daily all-RiceQuant behavior. Historical source
# jobs may select only their own DWDs rather than rebuild unrelated holdings.
requested_tables=()
while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --table)
      [[ "$#" -ge 2 ]] || { echo "--table requires a name" >&2; exit 2; }
      found=0
      for known_table in "${tables[@]}"; do
        [[ "$known_table" != "$2" ]] || found=1
      done
      [[ "$found" == "1" ]] || { echo "Unknown RiceQuant DWD table: $2" >&2; exit 2; }
      requested_tables+=("$2")
      shift 2
      ;;
    *) echo "Usage: $0 [--table dwd_ricequant_name ...]" >&2; exit 2 ;;
  esac
done
if [[ "${#requested_tables[@]}" -gt 0 ]]; then
  tables=("${requested_tables[@]}")
elif [[ "$INCLUDE_MATRIX" != "1" ]]; then
  # Default three-table behavior remains compatible with existing images.
  tables=("${tables[@]:0:3}")
fi

for table in "${tables[@]}"; do
  container="ricequant-dwd-${table#dwd_ricequant_}"
  docker_cmd rm -f "$container" >/dev/null 2>&1 || true
  echo "[$(date '+%F %T')] Starting RiceQuant DWD sync table=$table image=$IMAGE"
  docker_cmd run --rm \
    --name "$container" \
    --net=host \
    -v "$CONFIG_FILE:/code/app/config.yaml:ro" \
    "$IMAGE" \
    python main.py dwd sync "$table"
  echo "[$(date '+%F %T')] RiceQuant DWD sync completed table=$table"
done
