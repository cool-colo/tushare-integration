"""Initialize the metadata instance, local auth and task pools."""

import json
import os
from pathlib import Path
from secrets import token_urlsafe
import subprocess

password_file = Path(os.environ["MARKET_AIRFLOW_PASSWORDS"])
password_file.parent.mkdir(parents=True, exist_ok=True)
marker = password_file.with_name("execution-mode")
mode = os.environ["AIRFLOW_EXECUTE_BUSINESS"]
if mode not in {"0", "1"}:
    raise SystemExit("AIRFLOW_EXECUTE_BUSINESS must be 0 or 1")
if marker.exists() and marker.read_text(encoding="utf-8").strip() != mode:
    raise SystemExit("演练与真实模式需要独立的 Compose 项目和元数据卷")
marker.write_text(mode + "\n", encoding="utf-8")
if not password_file.exists():
    with open(
        password_file,
        "x", encoding="utf-8", opener=lambda p, flags: os.open(p, flags, 0o600)
    ) as file:
        json.dump({"market": token_urlsafe(24)}, file)
subprocess.run(["airflow", "db", "migrate"], check=True)
for pool, slots, description in (
    ("tushare_crawl", 1, "Tushare crawler commands"),
    ("ricequant_crawl", 1, "RiceQuant RQData crawler"),
    (
        "market_sync",
        int(os.environ.get("MARKET_SYNC_SLOTS", "2")),
        "ClickHouse DWD/DWS/DQC",
    ),
):
    if pool == "market_sync" and slots < 2:
        raise SystemExit(
            "MARKET_SYNC_SLOTS must be at least 2 for the weighted V2 task"
        )
    subprocess.run(
        ["airflow", "pools", "set", pool, str(slots), description], check=True
    )
