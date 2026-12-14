from __future__ import annotations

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
    scheduled = set(re.findall(r"^  ([a-z_]+)$", script, flags=re.MULTILINE))
    explicit = set(re.findall(r'"\$RUNNER" incremental --dataset ([a-z_]+)', script))
    assert explicit == {"stock_minute", "stock_capital_flow_minute", "tick"}
    scheduled.update(explicit - {"stock_capital_flow_minute"})
    expected = set(DATASET_SPECS) - {
        "trading_calendar",
        "instruments",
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
    assert '"$RUNNER" "${args[@]}" || status=$?' in script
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
