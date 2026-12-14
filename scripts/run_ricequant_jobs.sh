#!/usr/bin/env bash
set -Eeuo pipefail

PROJECT_DIR="${PROJECT_DIR:-/data/flc/code/quant/tushare-integration}"
CONFIG_FILE="${RICEQUANT_CONFIG_FILE:-$PROJECT_DIR/ricequant.yaml}"
ENV_FILE="${RICEQUANT_ENV_FILE:-$PROJECT_DIR/ricequant.env}"
LOG_DIR="${RICEQUANT_LOG_DIR:-$PROJECT_DIR/logs}"
IMAGE="${RICEQUANT_IMAGE:-tushare-integration:ricequant-v1}"
DOCKER_BIN="${DOCKER_BIN:-docker}"
USE_SUDO="${USE_SUDO:-auto}"
LOCK_FILE="${RICEQUANT_JOB_LOCK_FILE:-/tmp/ricequant-scheduled-job.lock}"
MODE="${1:-incremental}"
if [[ "$#" -gt 0 ]]; then
  shift
fi

case "$MODE" in
  init-db|bootstrap|incremental|backfill|repair-consensus-boundaries|status|quota|coverage|factor-catalog|gaps) ;;
  *)
    echo "Unsupported RiceQuant mode: $MODE" >&2
    exit 2
    ;;
esac

for required_file in "$CONFIG_FILE" "$ENV_FILE"; do
  if [[ ! -f "$required_file" ]]; then
    echo "Missing required file: $required_file" >&2
    exit 1
  fi
done

mkdir -p "$LOG_DIR"
RUN_LOG="$LOG_DIR/ricequant-${MODE}-$(date +%Y%m%d).log"
exec > >(tee -a "$RUN_LOG") 2>&1

if [[ "$MODE" != "quota" && "$MODE" != "coverage" && "$MODE" != "factor-catalog" && "$MODE" != "gaps" ]]; then
  exec 9>"$LOCK_FILE"
  if ! flock -n 9; then
    echo "[$(date '+%F %T')] Another RiceQuant scheduled job is active; exiting."
    exit 1
  fi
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

CONTAINER_NAME="ricequant-${MODE}"
if [[ "$MODE" == "quota" || "$MODE" == "coverage" || "$MODE" == "factor-catalog" || "$MODE" == "gaps" ]]; then
  # Quota is read-only and may be inspected while an ingestion container is
  # active. A per-process name also permits simultaneous operator queries.
  CONTAINER_NAME="ricequant-${MODE}-$$"
fi
cleanup_stale_container() {
  docker_cmd rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
}

# Let the Python process unwind its context managers and drop the distributed
# ClickHouse lock. Never force-remove a live runner from an INT/TERM trap.
forward_signal() {
  local signal_name="$1"
  docker_cmd kill --signal="$signal_name" "$CONTAINER_NAME" >/dev/null 2>&1 || true
}

trap 'forward_signal INT' INT
trap 'forward_signal TERM' TERM
trap 'forward_signal HUP' HUP
trap 'forward_signal QUIT' QUIT

# A stale container can remain after a host or scheduler crash. The host lock
# above ensures this never removes a currently managed RiceQuant run.
cleanup_stale_container
echo "[$(date '+%F %T')] Starting RiceQuant mode=$MODE image=$IMAGE log=$RUN_LOG"
set +e
docker_cmd run --rm \
  --name "$CONTAINER_NAME" \
  --net=host \
  --env-file "$ENV_FILE" \
  -v "$CONFIG_FILE:/code/app/ricequant.yaml:ro" \
  "$IMAGE" \
  python -m ricequant_integration --config /code/app/ricequant.yaml "$MODE" "$@"
status=$?
set -e

if (( status != 0 )); then
  echo "[$(date '+%F %T')] RiceQuant mode=$MODE stopped or failed. exit_code=$status"
  exit "$status"
fi

echo "[$(date '+%F %T')] RiceQuant mode=$MODE finished"

