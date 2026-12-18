"""Best-effort DingTalk notifications for live RiceQuant tasks."""

import json
import os
from pathlib import Path
from urllib.request import Request, urlopen

from market_pipeline.catalog import read_yaml


def notify_ricequant(log, context, task_id, batch_day, target, outcome, detail=None, *, target_rows=None):
    try:
        webhook = os.environ.get("DINGTALK_WEBHOOK")
        if not webhook:
            config = Path(os.environ["MARKET_LOCAL_BUSINESS_DIR"]) / "config.yaml"
            webhook = (read_yaml(config) or {}).get("dingtalk_webhook")
        if not webhook:
            log.info("DingTalk webhook is not configured")
            return
        subject = f"米筐任务{outcome} [{task_id}]"
        text = (
            f"### {subject}\n\n"
            f"- 批次日：{batch_day}\n"
            f"- 数据日期：{target}\n"
            f"- 运行 ID：{context['run_id']}\n"
            f"- 尝试次数：{context['ti'].try_number}"
        )
        if detail:
            text += f"\n- 详情：{detail}"
        if target_rows is not None:
            display = {"not_applicable": "不适用", "unavailable": "未取得"}.get(target_rows, target_rows)
            text += f"\n- 目标日行数：{display}"
        body = {"msgtype": "markdown", "markdown": {"title": "牛 " + subject, "text": text}}
        request = Request(
            webhook, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"}
        )
        with urlopen(request, timeout=10) as response:
            if json.load(response).get("errcode") != 0:
                log.warning("DingTalk rejected RiceQuant notification for %s", task_id)
    except Exception as error:
        log.warning(
            "RiceQuant DingTalk notification failed for %s (%s)", task_id, type(error).__name__
        )
