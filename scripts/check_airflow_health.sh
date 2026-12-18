#!/usr/bin/env bash
set -euo pipefail
umask 077

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="${PROJECT_DIR:-$(dirname -- "$SCRIPT_DIR")}"
source "$SCRIPT_DIR/lib/market_job_runner.sh"

log() {
  printf '[%s] %s\n' "$(date '+%F %T')" "$*"
}

container="${AIRFLOW_API_CONTAINER:-market-airflow-real-api-server-1}"
state_dir="${AIRFLOW_HEALTH_STATE_DIR:-$PROJECT_DIR/logs/airflow-health}"
threshold="${AIRFLOW_HEALTH_FAILURE_THRESHOLD:-3}"
if [[ ! "$threshold" =~ ^[1-9][0-9]{0,8}$ ]]; then
  log "AIRFLOW_HEALTH_FAILURE_THRESHOLD must be a positive integer of up to nine digits."
  exit 2
fi

docker_command=("${DOCKER_BIN:-docker}")
case "${USE_SUDO:-0}" in
  0) ;;
  1) docker_command=(sudo -n "${docker_command[@]}") ;;
  *) log "USE_SUDO must be 0 or 1."; exit 2 ;;
esac

mkdir -p -- "$state_dir"
exec 9>"$state_dir/probe.lock"
if flock -n -E 75 9; then
  :
else
  lock_status=$?
  if [[ "$lock_status" == 75 ]]; then
    exit 0
  fi
  log "Could not lock Airflow health state (exit $lock_status)."
  exit 2
fi

state_file="$state_dir/state"
failures=0
notified=0
if [[ -e "$state_file" ]]; then
  if ! read -r failures notified < "$state_file" ||
     [[ ! "$failures" =~ ^(0|[1-9][0-9]*)$ || ! "$notified" =~ ^[01]$ ]]; then
    log "Invalid Airflow health state; resetting the failure streak."
    failures=0
    notified=0
  fi
fi

if response="$(timeout -k 2s 10s "${docker_command[@]}" exec "$container" \
    curl -q -fsS --connect-timeout 3 --max-time 8 http://127.0.0.1:8080/api/v2/monitor/health 2>/dev/null)"; then
  if ! reason="$(python3 -c '
import json
import sys

try:
    report = json.load(sys.stdin)
except ValueError:
    print("健康接口返回无效 JSON")
    sys.exit()

if not isinstance(report, dict):
    print("健康接口返回无效 JSON 结构")
    sys.exit()

issues = []
for component in ("metadatabase", "scheduler", "triggerer", "dag_processor"):
    details = report.get(component)
    status = details.get("status") if isinstance(details, dict) else None
    if status == "healthy":
        continue
    if status == "unhealthy":
        issues.append(f"{component}: unhealthy")
    else:
        issues.append(f"{component}: 缺少有效状态")
print("；".join(issues))
' <<< "$response")"; then
    reason="无法解析健康接口响应"
  fi
else
  probe_status=$?
  reason="健康接口检查失败（探测退出码 $probe_status，请检查 Docker 容器、权限或 API 响应）"
  if [[ "$probe_status" == 28 || "$probe_status" == 124 || "$probe_status" == 137 ]]; then
    reason="健康接口探测超时或被终止（退出码 $probe_status）"
  fi
fi

if [[ -z "$reason" ]]; then
  if [[ -e "$state_file" ]]; then
    rm -- "$state_file"
    log "Airflow 已恢复健康：$container"
  fi
  exit 0
fi

failures=$((failures + 1))
log "Airflow 异常（连续 $failures 次）：$container：$reason"
if (( failures >= threshold && !notified )); then
  load_dingtalk_webhook "${CONFIG_FILE:-$PROJECT_DIR/config.yaml}"
  if notify_dingtalk "Airflow 服务健康告警" \
      "- 监控：牛 / Airflow"$'\n'"- 主机：$(hostname)"$'\n'"- 容器：$container"$'\n'\
"- 时间：$(date '+%F %T %z')"$'\n'"- 连续异常：$failures 次"$'\n'"- 原因：$reason" 1; then
    notified=1
  fi
fi

state_tmp="$(mktemp -- "$state_dir/state.XXXXXX")"
if ! printf '%s %s\n' "$failures" "$notified" > "$state_tmp" || ! mv -f -- "$state_tmp" "$state_file"; then
  rm -f -- "$state_tmp"
  log "Could not save Airflow health state."
  exit 2
fi
exit 1
