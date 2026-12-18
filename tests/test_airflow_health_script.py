import fcntl
import json
import os
from pathlib import Path
import subprocess

import pytest


SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "check_airflow_health.sh"
HEALTHY = {
    component: {"status": "healthy"}
    for component in ("metadatabase", "scheduler", "triggerer", "dag_processor")
}


@pytest.fixture
def probe(tmp_path, monkeypatch):
    docker = tmp_path / "docker"
    docker.write_text(
        '#!/bin/bash\n'
        '[[ "$1 $2 $3" == "exec test-airflow curl" && '
        '"${!#}" == http://127.0.0.1:8080/api/v2/monitor/health ]] || exit 99\n'
        'printf "%s" "$PROBE_RESPONSE"\n'
        'exit "$PROBE_EXIT"\n',
        encoding="utf-8",
    )
    docker.chmod(0o755)
    curl = tmp_path / "curl"
    curl.write_text(
        '#!/bin/bash\n'
        'while [[ $# -gt 0 && "$1" != "-d" ]]; do shift; done\n'
        'printf "%s\\n" "$2" >> "$SENT_MESSAGES"\n'
        'printf "%s" "$DINGTALK_RESPONSE"\n',
        encoding="utf-8",
    )
    curl.chmod(0o755)
    state_dir = tmp_path / "state"
    messages = tmp_path / "messages"
    config = tmp_path / "config.yaml"
    config.write_text("dingtalk_webhook: https://example.invalid/robot\n", encoding="utf-8")
    monkeypatch.delenv("DINGTALK_WEBHOOK", raising=False)
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("CONFIG_FILE", str(config))
    monkeypatch.setenv("DOCKER_BIN", str(docker))
    monkeypatch.setenv("USE_SUDO", "0")
    monkeypatch.setenv("AIRFLOW_API_CONTAINER", "test-airflow")
    monkeypatch.setenv("AIRFLOW_HEALTH_STATE_DIR", str(state_dir))
    monkeypatch.setenv("AIRFLOW_HEALTH_FAILURE_THRESHOLD", "3")
    monkeypatch.setenv("SENT_MESSAGES", str(messages))

    def run(response=None, probe_exit=0, webhook_errcode=0):
        return subprocess.run(
            ["bash", str(SCRIPT)],
            env={
                **os.environ,
                "PROBE_RESPONSE": json.dumps(HEALTHY) if response is None else response,
                "PROBE_EXIT": str(probe_exit),
                "DINGTALK_RESPONSE": json.dumps({"errcode": webhook_errcode}),
            },
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )

    return run, state_dir, messages


def test_alerts_on_third_failure_only_and_resets_after_recovery(probe):
    run, state_dir, messages = probe
    unhealthy = json.dumps({**HEALTHY, "scheduler": {"status": "unhealthy"}})
    assert run().returncode == 0
    for _ in range(2):
        assert run(unhealthy).returncode == 1
        assert not messages.exists()
    assert run(unhealthy).returncode == 1
    assert run(unhealthy).returncode == 1
    payload, = [json.loads(line) for line in messages.read_text().splitlines()]
    assert "scheduler: unhealthy" in payload["markdown"]["text"]
    assert "连续异常：3 次" in payload["markdown"]["text"]

    recovered = run()
    assert recovered.returncode == 0
    assert "已恢复健康" in recovered.stdout
    assert not (state_dir / "state").exists()
    for _ in range(3):
        assert run(unhealthy).returncode == 1
    assert len(messages.read_text().splitlines()) == 2


@pytest.mark.parametrize(
    ("response", "probe_exit", "expected"),
    [
        ("not json", 0, "无效 JSON"),
        ("[]", 0, "无效 JSON 结构"),
        (json.dumps({**HEALTHY, "triggerer": {"status": None}}), 0, "triggerer"),
        (json.dumps({key: value for key, value in HEALTHY.items() if key != "dag_processor"}),
         0, "dag_processor"),
        (None, 22, "退出码 22"),
        (None, 124, "探测超时"),
    ],
)
def test_bad_probe_results_are_unhealthy(probe, response, probe_exit, expected):
    run, _, messages = probe
    result = run(response, probe_exit)
    assert result.returncode == 1
    assert expected in result.stdout
    assert not messages.exists()


def test_failed_notification_is_retried(probe, monkeypatch):
    run, state_dir, messages = probe
    monkeypatch.setenv("AIRFLOW_HEALTH_FAILURE_THRESHOLD", "1")
    failed = run(probe_exit=1, webhook_errcode=310000)
    assert failed.returncode == 1
    assert "DingTalk notification failed" in failed.stdout
    assert (state_dir / "state").read_text() == "1 0\n"
    assert run(probe_exit=1).returncode == 1
    assert run(probe_exit=1).returncode == 1
    assert len(messages.read_text().splitlines()) == 2


def test_overlapping_probe_does_not_advance_failure_streak(probe):
    run, state_dir, messages = probe
    state_dir.mkdir()
    with (state_dir / "probe.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        assert run(probe_exit=1).returncode == 0
    assert not (state_dir / "state").exists()
    assert not messages.exists()
