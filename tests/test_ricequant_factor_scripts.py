import os
from pathlib import Path
import subprocess

from ricequant_integration.factor_catalog import PHASE1_FACTORS

ROOT = Path(__file__).resolve().parents[1]


def stub(path, body):
    path.write_text("#!/usr/bin/env bash\nset -eu\n" + body)
    path.chmod(0o755)
    return path


def test_backfill_requires_explicit_selection_and_expands_phase1(tmp_path):
    trace = tmp_path / "trace"
    runner = stub(tmp_path / "runner", 'printf "%s\\n" "$@" >> "$FACTOR_TEST_TRACE"\n')
    env = dict(os.environ, RICEQUANT_RUNNER=str(runner), FACTOR_TEST_TRACE=str(trace), PROJECT_DIR=str(ROOT))
    helper = ROOT / "scripts/run_ricequant_stock_factor_backfill.sh"
    for args in ([], ["--end", "2026-12-09"], ["--all-phase1"]):
        assert subprocess.run([str(helper), *args], env=env, capture_output=True).returncode == 2
        assert not trace.exists()
    result = subprocess.run([str(helper), "--all-phase1", "--end", "2026-12-09"], env=env, capture_output=True)
    assert result.returncode == 0, result.stderr
    args = trace.read_text().splitlines()
    assert args[:7] == ["backfill", "--dataset", "stock_factor_daily", "--start", "2015-01-05", "--end", "2026-12-09"]
    assert args.count("--factor") == 71 and all(args.count(n) == 1 for n in PHASE1_FACTORS)
    assert "dwd" not in args


def test_incremental_gate_is_off_by_default_and_preserves_original_jobs(tmp_path):
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    trace = tmp_path / "trace"
    stub(scripts / "run_ricequant_jobs.sh", 'printf "%s\\n" "$@" >> "$FACTOR_TEST_TRACE"\n')
    dwd = stub(tmp_path / "dwd", "exit 0\n")
    env = dict(os.environ, PROJECT_DIR=str(tmp_path), FACTOR_TEST_TRACE=str(trace),
               RICEQUANT_DWD_RUNNER=str(dwd), RICEQUANT_INCLUDE_TICK="0")
    env.pop("RICEQUANT_INCLUDE_STOCK_FACTOR_DAILY", None)
    script = ROOT / "scripts/run_ricequant_incremental.sh"
    assert subprocess.run([str(script)], env=env).returncode == 0
    original = trace.read_text().splitlines()
    assert "stock_factor_daily" not in original and "stock_valuation" in original
    trace.unlink()
    env["RICEQUANT_INCLUDE_STOCK_FACTOR_DAILY"] = "1"
    assert subprocess.run([str(script)], env=env).returncode == 0
    args = trace.read_text().splitlines()
    assert args.count("stock_factor_daily") == 1
    position = args.index("stock_factor_daily")
    assert args[position - 1] == "--dataset"
    assert args[:position - 1] + args[position + 1:] == original


def test_coverage_does_not_take_ingestion_lock_or_use_default_container_name(tmp_path):
    trace = tmp_path / "trace"
    docker = stub(tmp_path / "docker", 'printf "%s\\n" "$@" >> "$FACTOR_TEST_TRACE"\n')
    config = tmp_path / "config.yaml"
    config.write_text("{}\n")
    environment = tmp_path / "environment"
    environment.write_text("DB_HOST=127.0.0.1\n")
    env = dict(os.environ, PROJECT_DIR=str(tmp_path), DOCKER_BIN=str(docker), USE_SUDO="0",
               RICEQUANT_CONFIG_FILE=str(config), RICEQUANT_ENV_FILE=str(environment),
               FACTOR_TEST_TRACE=str(trace), RICEQUANT_JOB_LOCK_FILE="/missing-parent/no-lock")
    result = subprocess.run([str(ROOT / "scripts/run_ricequant_jobs.sh"), "coverage",
                             "--factor", "return_on_equity"], env=env, capture_output=True)
    assert result.returncode == 0, result.stderr
    args = trace.read_text().splitlines()
    assert any(v.startswith("ricequant-coverage-") for v in args)
    assert "coverage" in args and "return_on_equity" in args
