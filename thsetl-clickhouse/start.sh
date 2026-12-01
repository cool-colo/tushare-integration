#!/usr/bin/env bash
set -euo pipefail
thsetl_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
client_dir="$thsetl_dir/client/thsetl-2.3.8-linux"
config_file="$client_dir/application.yml"
if [[ ! -f "$config_file" ]]; then
  echo "缺少配置文件：$config_file" >&2
  exit 1
fi
if rg -q 'REPLACE_WITH_' "$config_file"; then
  echo "请先填写 $config_file 中尚未填写的登录信息。" >&2
  exit 1
fi
chmod 600 "$config_file"
mkdir -p /oss_data/public/transaction
if [[ ! -w /oss_data/public/transaction ]]; then
  echo "GP下载目录不可写：/oss_data/public/transaction" >&2
  exit 1
fi
mkdir -p "$client_dir/logs"
nohup bash "$client_dir/thsetlctl.sh" start >> "$client_dir/logs/launcher.log" 2>&1 < /dev/null
echo "启动命令已执行；请查看 $client_dir/logs/launcher.log 和 thsetl.log 确认运行状态。"
