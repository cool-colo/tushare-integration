#!/usr/bin/env bash
set -euo pipefail
thsetl_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
client_dir="$thsetl_dir/client/thsetl-2.3.8-linux"
config_file="$client_dir/application.yml"

usage() {
  echo "用法：bash $0 [start|stop|restart|status]（默认 start）"
}

prepare_start() {
  if [[ ! -f "$config_file" ]]; then
    echo "缺少配置文件：$config_file" >&2
    return 1
  fi
  if rg -q 'REPLACE_WITH_' "$config_file"; then
    echo "请先填写 $config_file 中尚未填写的登录信息。" >&2
    return 1
  fi
  chmod 600 "$config_file"
  mkdir -p /oss_data/public/transaction
  if [[ ! -w /oss_data/public/transaction ]]; then
    echo "GP下载目录不可写：/oss_data/public/transaction" >&2
    return 1
  fi
  mkdir -p "$client_dir/logs"
}

start_client() {
  if ! nohup bash "$client_dir/thsetlctl.sh" start >> "$client_dir/logs/launcher.log" 2>&1 < /dev/null; then
    echo "启动失败，请查看 $client_dir/logs/launcher.log" >&2
    return 1
  fi
  echo "启动命令已执行；请查看 $client_dir/logs/launcher.log 和 thsetl.log 确认运行状态。"
}

if (( $# > 1 )); then
  usage >&2
  exit 1
fi

case "${1:-start}" in
  start)
    prepare_start
    start_client
    ;;
  stop|status)
    exec bash "$client_dir/thsetlctl.sh" "$1"
    ;;
  restart)
    # 先检查启动条件；停止失败时不继续启动。
    prepare_start
    bash "$client_dir/thsetlctl.sh" stop
    start_client
    ;;
  help|-h|--help)
    usage
    ;;
  *)
    usage >&2
    exit 1
    ;;
esac
