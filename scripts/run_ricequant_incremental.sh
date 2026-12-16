#!/usr/bin/env bash
set -Eeuo pipefail

# Crontab entry point for every implemented RiceQuant incremental dataset.
# Calendar and instrument snapshots are dependencies and are added by the
# runner automatically, so they must not be scheduled as separate jobs.
PROJECT_DIR="${PROJECT_DIR:-/data/flc/code/quant/tushare-integration}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib/market_job_runner.sh"
RUNNER="$PROJECT_DIR/scripts/run_ricequant_jobs.sh"
DWD_RUNNER="${RICEQUANT_DWD_RUNNER:-$PROJECT_DIR/scripts/run_ricequant_dwd.sh}"
INCLUDE_TICK="${RICEQUANT_INCLUDE_TICK:-1}"
INCLUDE_CAPITAL_FLOW="${RICEQUANT_INCLUDE_CAPITAL_FLOW:-0}"
INCLUDE_FACTORS="${RICEQUANT_INCLUDE_STOCK_FACTOR_DAILY:-0}"
INCLUDE_CONSENSUS="${RICEQUANT_INCLUDE_CONSENSUS:-0}"
LOG_DIR="${RICEQUANT_LOG_DIR:-$PROJECT_DIR/logs}"
CRON_LOG="${RICEQUANT_CRON_LOG_FILE:-$LOG_DIR/ricequant-incremental-cron-$(date +%Y%m%d).log}"

mkdir -p "$LOG_DIR"
exec >>"$CRON_LOG" 2>&1

load_dingtalk_webhook "${TUSHARE_CONFIG_FILE:-$PROJECT_DIR/config.yaml}"
phase="初始化"
quota_phases=()
gap_phases=()
paused_exit_phase=""
result_file=""
notification_context=$'- 开始时间：'"$(TZ=Asia/Shanghai date '+%F %T')"$'\n- 日志：'"\`$CRON_LOG\`"

finish() {
  local exit_code="$?" outcome="完成" details
  details="- 当前阶段：$phase"$'\n'"- 退出码：$exit_code"
  if (( ${#gap_phases[@]} )); then
    outcome="完成（存在数据缺口）"
    details+=$'\n- 存在数据缺口：'"${gap_phases[*]}"
  fi
  if (( ${#quota_phases[@]} )); then
    outcome="配额暂停"
    details+=$'\n- 配额暂停：'"${quota_phases[*]}"
  fi
  if (( exit_code != 0 )) && [[ "$exit_code" != 75 || "$paused_exit_phase" != "$phase" ]]; then
    outcome="失败"
  fi
  [[ -z "$result_file" ]] || rm -f -- "$result_file" || true
  notify_dingtalk "米筐增量批次$outcome" \
    "$details"$'\n- 结束时间：'"$(TZ=Asia/Shanghai date '+%F %T')"$'\n'"$notification_context"
}

run_ingestion() {
  local runner_status summary
  : > "$result_file"
  "$RUNNER" "$@" | awk -v result="$result_file" '
    /^\{"run_id"/ && /"status": "(quota_paused|complete|complete_with_gaps)"/ { print > result }
    { print; fflush() }
  '
  runner_status=${PIPESTATUS[0]}
  summary="$(tail -n 1 "$result_file")"
  case "$summary" in
    *'"status": "quota_paused"'*)
      quota_phases+=("$phase")
      if (( runner_status == 75 )); then
        paused_exit_phase="$phase"
      fi
      ;;
    *'"status": "complete_with_gaps"'*) gap_phases+=("$phase") ;;
  esac
  return "$runner_status"
}

trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
notify_dingtalk "米筐增量批次开始" "$notification_context"
echo "[$(date '+%F %T')] RiceQuant incremental cron wrapper started. include_tick=$INCLUDE_TICK"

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

case "$INCLUDE_CAPITAL_FLOW" in
  0|1) ;;
  *) echo "RICEQUANT_INCLUDE_CAPITAL_FLOW must be 0 or 1" >&2; exit 2 ;;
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
  stock_turnover_rate
  stock_shares
  stock_valuation
  stock_connect
  # stock_securities_margin
  stock_holder_number
  stock_abnormal
  stock_abnormal_detail
  stock_main_shareholder
  stock_main_floatholder
)
case "$INCLUDE_FACTORS" in
  0|1) ;;
  *) echo "RICEQUANT_INCLUDE_STOCK_FACTOR_DAILY must be 0 or 1" >&2; exit 2 ;;
esac

if [[ "$INCLUDE_FACTORS" == "1" ]]; then
  datasets+=(stock_factor_daily)
fi
case "$INCLUDE_CONSENSUS" in
  0|1) ;;
  *) echo "RICEQUANT_INCLUDE_CONSENSUS must be 0 or 1" >&2; exit 2 ;;
esac
if [[ "$INCLUDE_CONSENSUS" == "1" ]]; then
  datasets+=(stock_consensus_indicator stock_consensus_comp_indicators)
fi

args=(incremental)
for dataset in "${datasets[@]}"; do
  args+=(--dataset "$dataset")
done

status=0
result_file="$(mktemp)"
phase="ODS"
run_ingestion "${args[@]}" || status=$?

if [[ "$status" == "0" ]]; then
  phase="DWD"
  "$DWD_RUNNER" || status=$?
else
  echo "[$(date '+%F %T')] Skipping RiceQuant DWD sync because ingestion failed."
fi

# DWD can finish before minute data and tick use the remaining quota.
if [[ "$status" == "0" ]]; then
  echo "[$(date '+%F %T')] RiceQuant incremental stock minute phase started after DWD."
  phase="stock_minute"
  run_ingestion incremental --dataset stock_minute || status=$?
fi

if [[ "$status" == "0" && "$INCLUDE_CAPITAL_FLOW" == "1" ]]; then
  echo "[$(date '+%F %T')] RiceQuant incremental minute capital flow phase started after stock minute."
  phase="stock_capital_flow_minute"
  run_ingestion incremental --dataset stock_capital_flow_minute || status=$?
fi

if [[ "$status" == "0" && "$INCLUDE_TICK" == "1" ]]; then
  echo "[$(date '+%F %T')] RiceQuant incremental tick phase started after minute data."
  phase="tick"
  run_ingestion incremental --dataset tick || status=$?
fi

echo "[$(date '+%F %T')] RiceQuant incremental cron wrapper finished. exit_code=$status"
exit "$status"
