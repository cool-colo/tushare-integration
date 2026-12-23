from __future__ import annotations

import json
import os
import re
import subprocess
from pathlib import Path

import pytest

from ricequant_integration.specs import DATASET_SPECS


def test_ricequant_incremental_script_has_valid_shell_syntax():
    root = Path(__file__).resolve().parents[1]
    script = root / "scripts" / "run_ricequant_incremental.sh"

    result = subprocess.run(
        ["bash", "-n", str(script)],
        check=False,
        capture_output=True,
        text=True,
    )

    assert result.returncode == 0, result.stderr


def test_ricequant_incremental_script_schedules_every_default_dataset():
    root = Path(__file__).resolve().parents[1]
    script = (
        root / "scripts" / "run_ricequant_incremental.sh"
    ).read_text(encoding="utf-8")
    datasets = re.search(r"^datasets=\(\n(.*?)\n\)", script, re.MULTILINE | re.DOTALL)[1]
    scheduled = set(re.findall(r"^  (\w+)$", datasets, re.MULTILINE))
    explicit = set(re.findall(r'run_ingestion incremental --dataset ([a-z_]+)', script))
    assert explicit == {"stock_minute", "stock_capital_flow_minute", "tick"}
    scheduled.update(explicit - {"stock_capital_flow_minute"})
    expected = set(DATASET_SPECS) - {
        "trading_calendar",
        "instruments",
        "stock_securities_margin",
        "stock_open_auction",
        "stock_performance_forecast", "stock_current_performance",
        "stock_capital_flow_minute",  # Opt-in through RICEQUANT_INCLUDE_CAPITAL_FLOW.
        "stock_factor_daily",  # Opt-in through RICEQUANT_INCLUDE_STOCK_FACTOR_DAILY.
        "stock_consensus_indicator",  # Opt-in through RICEQUANT_INCLUDE_CONSENSUS.
        "stock_consensus_comp_indicators",
    }

    assert scheduled == expected
    assert 'args=(incremental)' in script
    assert 'RICEQUANT_INCLUDE_TICK:-1' in script
    assert "ricequant-incremental-cron-$(date +%Y%m%d).log" in script
    assert 'exec >>"$CRON_LOG" 2>&1' in script
    assert 'run_ingestion "${args[@]}" || status=$?' in script
    assert 'exit "$status"' in script


@pytest.mark.parametrize(
    ("include_tick", "include_capital_flow", "failed_phase", "expected_phases"),
    [
        ("1", "", "", ["ods", "dwd", "stock_minute", "tick"]),
        ("0", "0", "", ["ods", "dwd", "stock_minute"]),
        ("1", "1", "", ["ods", "dwd", "stock_minute", "stock_capital_flow_minute", "tick"]),
        ("1", "1", "ods", ["ods"]),
        ("1", "1", "dwd", ["ods", "dwd"]),
        ("1", "1", "stock_minute", ["ods", "dwd", "stock_minute"]),
        ("1", "1", "stock_capital_flow_minute", ["ods", "dwd", "stock_minute", "stock_capital_flow_minute"]),
        ("1", "0", "tick", ["ods", "dwd", "stock_minute", "tick"]),
    ],
)
def test_ricequant_incremental_runs_high_frequency_after_dwd(
    tmp_path, include_tick, include_capital_flow, failed_phase, expected_phases
):
    root = Path(__file__).resolve().parents[1]
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    runner = scripts / "run_ricequant_jobs.sh"
    runner.write_text(
        '#!/usr/bin/env bash\n'
        'if (( $# > 3 )); then\n'
        '  for arg in "$@"; do\n'
        '    case "$arg" in stock_minute|stock_capital_flow_minute|tick) exit 1 ;; esac\n'
        '  done\n'
        '  phase=ods\n'
        'else\n'
        '  phase=$3\n'
        'fi\n'
        'echo "$phase" >> "$PHASE_LOG"\n'
        'if [[ "$phase" == "$FAILED_PHASE" ]]; then exit 75; fi\n',
        encoding="utf-8",
    )
    dwd_runner = scripts / "run_ricequant_dwd.sh"
    dwd_runner.write_text(
        '#!/usr/bin/env bash\n'
        'echo dwd >> "$PHASE_LOG"\n'
        'if [[ "$FAILED_PHASE" == dwd ]]; then exit 75; fi\n',
        encoding="utf-8",
    )
    runner.chmod(0o700)
    dwd_runner.chmod(0o700)
    phase_log = tmp_path / "phases.log"

    result = subprocess.run(
        ["bash", str(root / "scripts" / "run_ricequant_incremental.sh")],
        env={
            "PROJECT_DIR": str(tmp_path),
            "PHASE_LOG": str(phase_log),
            "FAILED_PHASE": failed_phase,
            "RICEQUANT_INCLUDE_TICK": include_tick,
            "RICEQUANT_INCLUDE_CAPITAL_FLOW": include_capital_flow,
        },
        check=False,
    )

    assert result.returncode == (75 if failed_phase else 0)
    assert phase_log.read_text(encoding="utf-8").splitlines() == expected_phases


@pytest.mark.parametrize(
    ("summary_status", "runner_code", "dwd_code", "delivery_code", "outcome", "exit_code"),
    [
        ("complete", 0, 0, 0, "完成", 0),
        ("complete_with_gaps", 0, 0, 0, "完成（存在数据缺口）", 0),
        ("quota_paused", 0, 0, 0, "配额暂停", 0),
        ("quota_paused", 75, 0, 0, "配额暂停", 75),
        ("quota_paused", 0, 9, 0, "失败", 9),
        ("", 2, 0, 9, "失败", 2),
    ],
)
def test_ricequant_incremental_dingtalk_outcome(
    tmp_path, summary_status, runner_code, dwd_code, delivery_code, outcome, exit_code
):
    root = Path(__file__).resolve().parents[1]
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    runner = scripts / "run_ricequant_jobs.sh"
    runner.write_text(
        '#!/bin/bash\n'
        'if (( $# > 3 )); then\n'
        '  printf \'{"run_id": "mock", "status": "%s"}\\n\' "$SUMMARY_STATUS"\n'
        '  exit "$RUNNER_CODE"\n'
        'fi\n'
    )
    dwd_runner = scripts / "run_ricequant_dwd.sh"
    dwd_runner.write_text('#!/bin/bash\nexit "$DWD_CODE"\n')
    curl = scripts / "curl"
    curl.write_text(
        '#!/bin/bash\n'
        'while [[ "$1" != -d ]]; do shift; done\n'
        'echo "$2" >> "$NOTIFICATIONS"\n'
        '[[ "${@: -1}" == "https://example.invalid/dummy" ]] || exit 1\n'
        'echo \'{"errcode":0}\'\n'
        'exit "$DELIVERY_CODE"\n'
    )
    for script in (runner, dwd_runner, curl):
        script.chmod(0o700)
    config = tmp_path / "config.yaml"
    config.write_text('dingtalk_webhook: "https://example.invalid/dummy"\n')
    notifications = tmp_path / "notifications.jsonl"
    result = subprocess.run(
        ["bash", str(root / "scripts" / "run_ricequant_incremental.sh")],
        env={
            "PATH": f"{scripts}:{os.environ['PATH']}",
            "PROJECT_DIR": str(tmp_path),
            "NOTIFICATIONS": str(notifications),
            "SUMMARY_STATUS": summary_status,
            "RUNNER_CODE": str(runner_code),
            "DWD_CODE": str(dwd_code),
            "DELIVERY_CODE": str(delivery_code),
        },
        check=False,
    )
    assert result.returncode == exit_code
    start, finish = [json.loads(line)["markdown"] for line in notifications.read_text().splitlines()]
    assert start["title"] == "牛 米筐增量批次开始"
    assert finish["title"] == f"牛 米筐增量批次{outcome}"
    assert f"退出码：{exit_code}" in finish["text"]
