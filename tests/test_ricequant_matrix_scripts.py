from __future__ import annotations

import os
from pathlib import Path
import subprocess

from ricequant_integration.matrix_sources import MATRIX_SOURCES


ROOT = Path(__file__).resolve().parents[1]


def executable(path, body):
    path.write_text("#!/usr/bin/env bash\nset -eu\n" + body, encoding="utf-8")
    path.chmod(0o755)
    return path


def test_matrix_helper_requires_end_and_passes_ten_datasets_and_dwd_tables(tmp_path):
    trace = tmp_path / "trace"
    stub = executable(tmp_path / "runner", 'printf "%s\\n" "$@" >> "$MATRIX_TEST_TRACE"\n')
    env = dict(os.environ, RICEQUANT_RUNNER=str(stub), RICEQUANT_DWD_RUNNER=str(stub), MATRIX_TEST_TRACE=str(trace))
    script = ROOT / "scripts/run_ricequant_matrix_backfill.sh"
    missing = subprocess.run([str(script)], env=env, capture_output=True, text=True)
    assert missing.returncode == 2
    assert not trace.exists()
    result = subprocess.run([str(script), "--end", "2026-11-30"], env=env, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    args = trace.read_text().splitlines()
    assert args[:5] == ["backfill", "--start", "2015-01-01", "--end", "2026-11-30"]
    for name, cfg in MATRIX_SOURCES.items():
        assert name in args
        assert "dwd_" + cfg.table in args


def test_failed_or_quota_paused_download_never_starts_dwd(tmp_path):
    trace = tmp_path / "trace"
    failed = executable(tmp_path / "failed", "exit 75\n")
    dwd = executable(tmp_path / "dwd", 'printf "called" > "$MATRIX_TEST_TRACE"\n')
    env = dict(os.environ, RICEQUANT_RUNNER=str(failed), RICEQUANT_DWD_RUNNER=str(dwd), MATRIX_TEST_TRACE=str(trace))
    result = subprocess.run([str(ROOT / "scripts/run_ricequant_matrix_backfill.sh"), "--end", "2026-11-30"], env=env, capture_output=True, text=True)
    assert result.returncode == 75
    assert not trace.exists()


def test_incremental_includes_matrix_and_original_dataset_arguments(tmp_path):
    trace = tmp_path / "trace"
    root = tmp_path / "project"
    scripts = root / "scripts"
    scripts.mkdir(parents=True)
    executable(scripts / "run_ricequant_jobs.sh", 'printf "%s\\n" "$@" >> "$MATRIX_TEST_TRACE"\n')
    dwd = executable(tmp_path / "dwd", "exit 0\n")
    env = dict(
        os.environ, PROJECT_DIR=str(root), RICEQUANT_DWD_RUNNER=str(dwd),
        MATRIX_TEST_TRACE=str(trace), RICEQUANT_INCLUDE_TICK="0",
    )
    script = ROOT / "scripts/run_ricequant_incremental.sh"
    assert subprocess.run([str(script)], env=env).returncode == 0
    args = trace.read_text().splitlines()
    assert "stock_daily" in args and "fund_holdings" in args
    assert "tick" not in args
    assert all(args.count(dataset) == 1 for dataset in MATRIX_SOURCES.keys() - {"stock_securities_margin"})
    assert "stock_securities_margin" not in args


def test_dwd_defaults_to_all_daily_tables_and_allows_an_explicit_table(tmp_path):
    trace = tmp_path / "trace"
    docker = executable(tmp_path / "docker", 'printf "%s\\n" "$@" >> "$MATRIX_TEST_TRACE"\n')
    config = tmp_path / "config.yaml"
    config.write_text("{}\n")
    env = dict(
        os.environ, DOCKER_BIN=str(docker), USE_SUDO="0", TUSHARE_CONFIG_FILE=str(config),
        RICEQUANT_DWD_LOCK_FILE=str(tmp_path / "lock"), MATRIX_TEST_TRACE=str(trace),
    )
    script = ROOT / "scripts/run_ricequant_dwd.sh"
    assert subprocess.run([str(script)], env=env, capture_output=True).returncode == 0
    args = trace.read_text().splitlines()
    assert all(
        args.count("dwd_" + MATRIX_SOURCES[dataset].table) == 1
        for dataset in MATRIX_SOURCES.keys() - {"stock_securities_margin"}
    )
    assert "dwd_ricequant_stock_securities_margin" not in args
    assert "dwd_ricequant_fund_holding" in args
    trace.unlink()
    assert subprocess.run([str(script), "--table", "dwd_ricequant_stock_securities_margin"], env=env, capture_output=True).returncode == 0
    args = trace.read_text().splitlines()
    assert "dwd_ricequant_stock_securities_margin" in args
    assert "dwd_ricequant_fund_holding" not in args
