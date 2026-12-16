from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
import importlib.util
from pathlib import Path
import re
import sys
from threading import Event
from types import SimpleNamespace

import pytest
import yaml

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"
sys.path.insert(0, str(DAGS_DIR))

from market_pipeline.business import (
    BusinessError,
    BusinessPaused,
    DockerBusiness,
    evaluate_status,
    invocation,
    named_lock,
)
from market_pipeline.catalog import PROJECT, build_catalog, load_calendar
from market_pipeline.history import verify_append


def test_current_job_inventory(monkeypatch):
    for flag in ("TICK", "CAPITAL_FLOW", "STOCK_FACTOR_DAILY", "CONSENSUS"):
        monkeypatch.setenv("RICEQUANT_INCLUDE_" + flag, "1")
    tasks = build_catalog()
    ts_script = (PROJECT / "scripts/run_daily_market_jobs.sh").read_text()
    rq_script = (PROJECT / "scripts/run_ricequant_incremental.sh").read_text()
    for layer in ("dwd", "dws"):
        existing = set(
            re.findall(
                r'^\s*"tushare-[^"]+\|(d' + layer[1:] + r'_\w+)"', ts_script, re.M
            )
        )
        planned = {
            s.name
            for s in tasks.values()
            if s.stage == layer and s.source == "tushare" and not s.full
        }
        assert existing == planned - {"dwd_stock_adj_factor__morning"}
    for name in re.search(r"datasets=\(\n(.*?)\n\)", rq_script, re.S)[1].split():
        assert f"ricequant.ods.{name}" in tasks
    rq_dwd = (PROJECT / "scripts/run_ricequant_dwd.sh").read_text()
    existing = set(re.findall(r"^  (dwd_ricequant_\w+)$", rq_dwd, re.M))
    planned = {
        s.name for s in tasks.values() if s.source == "ricequant" and s.stage == "dwd"
    }
    assert planned - existing == {
        "dwd_ricequant_stock_consensus_indicator",
        "dwd_ricequant_stock_consensus_comp_indicators",
    }
    assert not any(
        tasks[dep].source != spec.source
        for spec in tasks.values()
        for dep in spec.dependencies
    )


def test_timing_dates_and_direct_dependencies():
    tasks = build_catalog()
    calendar = load_calendar()
    monday = date(2026, 12, 14)
    friday = date(2026, 12, 11)
    rq_margin = tasks["ricequant.ods.stock_securities_margin"]
    assert rq_margin.target(monday, calendar) == friday
    assert rq_margin.target(date(2026, 10, 5), calendar) is None
    assert rq_margin.target(date(2026, 10, 8), calendar) == date(2026, 9, 30)
    assert (
        tasks["tushare.ods.stock__special__hk_hold"].target(monday, calendar) == friday
    )
    assert rq_margin.deadline(monday).strftime("%H:%M %z") == "09:35 +0800"
    assert tasks["ricequant.ods.stock_minute"].deadline(monday).hour == 16
    assert tasks["ricequant.ods.stock_minute"].dependencies == ()
    assert tasks["ricequant.ods.tick"].dependencies == ()
    assert {
        "tushare.ods.stock__quotes__daily",
        "tushare.ods.stock__basic__trade_cal",
    } <= set(tasks["tushare.dwd.dwd_stock_eod_price"].dependencies)
    assert tasks["ricequant.dwd.dwd_ricequant_stock_valuation"].dependencies == (
        "ricequant.ods.stock_valuation",
    )
    assert tasks["tushare.dws.dws_stock_factor_wide_v2"].slots == 2
    assert tasks["tushare.dwd.dwd_stock_income"].pool == "market_sync"
    assert rq_margin.pool != tasks["tushare.ods.stock__margin__margin"].pool


def test_cross_source_edges_and_cycle_validation(tmp_path):
    schedule = DAGS_DIR / "market_pipeline" / "schedule.yaml"
    data = yaml.safe_load(schedule.read_text())
    upstream = "ricequant.ods.stock_daily"
    downstream = "tushare.dwd.dwd_stock_eod_price"
    data["cross_source_dependencies"] = {downstream: [upstream]}
    modified = tmp_path / "schedule.yaml"
    modified.write_text(yaml.safe_dump(data))
    assert build_catalog(schedule_path=modified)[downstream].same_date_dependencies == (
        upstream,
    )
    data["cross_source_dependencies"][upstream] = [downstream]
    modified.write_text(yaml.safe_dump(data))
    with pytest.raises(ValueError, match="cycle"):
        build_catalog(schedule_path=modified)


def test_business_invocation_date_and_legacy_resume():
    tasks = build_catalog()
    friday, monday = date(2026, 12, 11), date(2026, 12, 14)
    request = invocation(tasks["ricequant.ods.stock_daily"], monday, monday)
    assert request.ready_time == "16:35"
    assert request.args[-4:] == ("--end", "2026-12-14", "--require-covered-date", "2026-12-14")
    replay = invocation(tasks["ricequant.ods.stock_daily"], monday, monday, historical=True)
    assert replay.args[-6:] == (
        "--end", "2026-12-14", "--start", "2026-12-14", "--require-covered-date", "2026-12-14",
    )
    request = invocation(tasks["ricequant.ods.stock_securities_margin"], monday, friday)
    assert request.ready_time is None
    assert request.args[-1] == "2026-12-11"
    request = invocation(tasks["ricequant.ods.stock_dividend_info"], monday, monday)
    assert request.args[-5:] == (
        "--end", "2026-12-14", "--resume-dividend-refresh", "--require-data-through", "2026-12-14",
    )
    ts = tasks["tushare.ods.stock__quotes__daily"]
    assert invocation(ts, monday, monday).args[-2:] == ("--through-date", "2026-12-14")
    for spider in ("stock__margin__margin", "stock__margin__margin_detail", "stock__special__hk_hold"):
        morning = tasks[f"tushare.ods.{spider}"]
        call = invocation(morning, monday, friday)
        assert call.args[-3:] == ("--through-date", "2026-12-11", "--require-coverage")
        assert "--no-dependencies" in call.args
        assert morning.dependencies == ("tushare.ods.stock__basic__trade_cal",)
    assert tasks["tushare_full.ods.stock__basic__namechange"].dependencies == (
        "tushare_full.ods.stock__basic__stock_basic",
    )
    dwd = tasks["tushare.dwd.dwd_stock_northbound_holding"]
    assert invocation(dwd, monday, friday).args[-2:] == ("--require-event-date", "2026-12-11")
    assert invocation(ts, monday, monday).generated_job["cronjob"][0]["spiders"] == [
        {"name": "stock/quotes/daily", "update_type": "incremental"},
    ]
    assert invocation(ts, friday, friday, historical=True).args[-2:] == (
        "--trade-date",
        "2026-12-11",
    )
    with pytest.raises(BusinessError, match="no explicit historical"):
        invocation(
            tasks["tushare.ods.index__quotes__index_daily"],
            friday,
            friday,
            historical=True,
        )
    assert (
        invocation(
            tasks["tushare.dwd.dwd_stock_adj_factor__morning"], monday, monday
        ).table
        == "dwd_stock_adj_factor"
    )


def test_scheduled_tushare_jobs_use_registered_spider_names():
    pytest.importorskip("scrapy")
    from scrapy.settings import Settings
    from scrapy.spiderloader import SpiderLoader

    loader = SpiderLoader.from_settings(Settings({"SPIDER_MODULES": ["tushare_integration.spiders"]}))
    registered = set(loader.list())
    day = date(2026, 12, 14)
    tasks = build_catalog()
    scheduled = {
        invocation(spec, day, day).generated_job["cronjob"][0]["spiders"][0]["name"]
        for spec in tasks.values() if spec.action == "tushare_crawl"
    }
    assert scheduled <= registered
    assert tasks["tushare_full.ods.stock__special__hm_detail"].dependencies == (
        "tushare_full.ods.stock__basic__trade_cal",
    )


def test_disclosure_lock_serializes_tushare_without_blocking_ricequant(tmp_path):
    attempted = Event()
    entered = Event()

    def disclosure():
        attempted.set()
        with named_lock(tmp_path, "tushare-crawl"):
            entered.set()

    with ThreadPoolExecutor() as executor:
        with named_lock(tmp_path, "tushare-crawl"):
            job = executor.submit(disclosure)
            assert attempted.wait(1)
            assert not entered.wait(0.05)
            with named_lock(tmp_path, None):
                assert not entered.is_set()
        job.result(timeout=2)
    assert entered.is_set()


def test_early_ricequant_uses_container_scoped_config(tmp_path):
    spec = build_catalog()["ricequant.ods.stock_daily"]
    day = date(2026, 12, 14)
    config = tmp_path / "ricequant.yaml"
    config.write_text('daily_data_ready_time: "18:00"\nindexes: [000300.XSHG]')
    (tmp_path / "ricequant.env").write_text(
        "RQDATA_TOKEN=stub\nDB_NAME=isolated_market"
    )
    generated = tmp_path / "generated"
    generated.mkdir()
    mounts, env = DockerBusiness._inputs(
        spec, invocation(spec, day, day), tmp_path, tmp_path, generated, tmp_path
    )
    assert yaml.safe_load(config.read_text())["daily_data_ready_time"] == "18:00"
    assert (
        yaml.safe_load((generated / "ricequant.yaml").read_text())[
            "daily_data_ready_time"
        ]
        == "16:35"
    )
    assert mounts[0]["read_only"] is True
    assert env["DB_NAME"] == "isolated_market"
    spec = build_catalog()["ricequant.ods.index_daily"]
    config.write_text("indexes: [unverified.INDX]")
    with pytest.raises(BusinessError, match="自定义米筐指数"):
        DockerBusiness._inputs(
            spec, invocation(spec, day, day), tmp_path, tmp_path, generated, tmp_path
        )


def test_ricequant_custom_gate_preserves_later_ready_time(tmp_path):
    spec = build_catalog()["ricequant.ods.stock_connect_holding_details"]
    day = date(2026, 12, 14)
    config = tmp_path / "ricequant.yaml"
    config.write_text('daily_data_ready_time: "21:00"\n')
    (tmp_path / "ricequant.env").write_text("RQDATA_TOKEN=stub\n")
    generated = tmp_path / "generated"
    generated.mkdir()
    request = invocation(spec, day, day)
    assert request.ready_time == "18:30"
    DockerBusiness._inputs(spec, request, tmp_path, tmp_path, generated, tmp_path)
    assert yaml.safe_load((generated / "ricequant.yaml").read_text())["daily_data_ready_time"] == "21:00"


def test_business_monitor_stops_running_container_before_cleanup(tmp_path):
    from unittest.mock import Mock

    pytest.importorskip("docker")
    spec = build_catalog()["ricequant.ods.stock_daily"]
    day = date(2026, 12, 14)
    container = Mock(status="running")
    container.logs.side_effect = OSError("lost log stream")
    container.wait.side_effect = lambda **_: setattr(container, "status", "exited")
    client = Mock()
    client.containers.get.return_value = container
    worker = DockerBusiness(Mock())
    with pytest.raises(OSError, match="lost log stream"):
        worker._execute(client, spec, invocation(spec, day, day), "fixture", [], {}, "fixture", tmp_path)
    container.stop.assert_called_once_with(timeout=15)
    container.wait.assert_called_once_with(timeout=30)
    container.remove.assert_called_once()


def test_docker_start_timeout_stops_container_that_already_started(tmp_path):
    from unittest.mock import Mock

    pytest.importorskip("docker")
    from docker.errors import NotFound

    spec = build_catalog()["ricequant.ods.stock_daily"]
    day = date(2026, 12, 14)
    container = Mock(status="created")

    def start():
        container.status = "running"
        raise TimeoutError("Docker start response timed out")

    container.start.side_effect = start
    container.wait.side_effect = lambda **_: setattr(container, "status", "exited")
    client = Mock()
    client.containers.get.side_effect = NotFound("not created yet")
    client.containers.list.return_value = []
    client.containers.create.return_value = container
    worker = DockerBusiness(Mock())
    with pytest.raises(TimeoutError, match="start response timed out"):
        worker._execute(client, spec, invocation(spec, day, day), "fixture", [], {}, "fixture", tmp_path)
    container.stop.assert_called_once_with(timeout=15)
    container.wait.assert_called_once_with(timeout=30)
    container.remove.assert_called_once()
    container.logs.assert_not_called()


@pytest.mark.parametrize("visible_on_recovery", [True, False])
def test_docker_create_timeout_does_not_leave_a_capacity_reservation(tmp_path, visible_on_recovery):
    from hashlib import sha256
    from unittest.mock import Mock, call

    pytest.importorskip("docker")
    from docker.errors import NotFound

    spec = build_catalog()["ricequant.ods.stock_daily"]
    day = date(2026, 12, 14)
    request = invocation(spec, day, day)
    name = "airflow-market-lost-create-response"
    container = Mock(status="created")
    container.name = name

    def create(*_, **options):
        container.labels = options["labels"]
        raise TimeoutError("Docker create response timed out")

    client = Mock()
    missing = NotFound("not created yet")
    client.containers.get.side_effect = [missing, container if visible_on_recovery else missing]
    client.containers.list.return_value = []
    client.containers.create.side_effect = create
    worker = DockerBusiness(Mock())
    with pytest.raises(TimeoutError, match="create response timed out"):
        worker._execute(client, spec, request, "fixture", [], {}, name, tmp_path)
    assert client.containers.get.call_args_list == [call(name), call(name)]

    if not visible_on_recovery:
        container.remove.assert_not_called()
        client.containers.list.return_value = [container]
        worker._check_capacity(client, spec, request, {
            "market-airflow-runtime": sha256(str(tmp_path).encode()).hexdigest(),
            "market-airflow-source-lock": "ricequant",
        })

    container.remove.assert_called_once_with()
    container.start.assert_not_called()
    container.stop.assert_not_called()


def test_created_container_that_rejects_removal_still_counts_against_capacity():
    from unittest.mock import Mock

    pytest.importorskip("docker")
    from docker.errors import APIError

    spec = build_catalog()["ricequant.ods.stock_daily"]
    request = invocation(spec, date(2026, 12, 14), date(2026, 12, 14))
    labels = {"market-airflow-runtime": "fixture", "market-airflow-source-lock": "ricequant"}
    container = Mock(status="created", labels=labels)
    container.name = "airflow-market-conflicting-start"
    container.remove.side_effect = APIError("already running", response=SimpleNamespace(status_code=409))
    client = Mock()
    client.containers.list.return_value = [container]

    with pytest.raises(BusinessError, match="占用 ricequant 采集资源"):
        DockerBusiness._check_capacity(client, spec, request, labels)
    container.remove.assert_called_once_with()
    container.stop.assert_not_called()


def test_active_orphan_still_counts_against_sync_capacity(monkeypatch):
    from unittest.mock import Mock

    monkeypatch.setenv("MARKET_SYNC_SLOTS", "2")
    spec = build_catalog()["tushare.dwd.dwd_stock_eod_price"]
    day = date(2026, 12, 14)
    client = Mock()
    client.containers.list.return_value = [SimpleNamespace(status="running", labels={
        "market-airflow-pool": "market_sync", "market-airflow-slots": "2",
    })]
    with pytest.raises(BusinessError, match="同步槽位"):
        DockerBusiness._check_capacity(client, spec, invocation(spec, day, day), {"market-airflow-runtime": "fixture"})


def test_ricequant_status_is_not_process_exit_status():
    spec = build_catalog()["ricequant.ods.stock_daily"]
    with pytest.raises(BusinessPaused):
        evaluate_status(spec, 0, 'LOG\n{"run_id":"test","status":"quota_paused"}')
    with pytest.raises(BusinessError):
        evaluate_status(spec, 0, "missing summary")
    assert (
        evaluate_status(spec, 0, '{"run_id":"test","status":"complete_with_gaps"}')
        == "complete_with_gaps"
    )


def test_append_requires_finished_matching_run_and_successful_inputs():
    tasks = build_catalog()
    spec = tasks["ricequant.dwd.dwd_ricequant_stock_valuation"]
    day = date(2026, 12, 11)

    class History:
        states = {spec.dependencies[0]: "success"}

        def dag_run(self, run_id, missing_ok=False):
            if run_id != "original" and missing_ok:
                return None
            return {"state": "failed", "conf": {"batch_date": "2026-12-11"}}

        def state(self, run_id, task_id):
            return self.states.get(task_id)

    history = History()
    verify_append(history, tasks, spec, "original", day)
    with pytest.raises(ValueError, match="同日期"):
        verify_append(history, tasks, spec, "original", date(2026, 12, 14))
    history.states[spec.dependencies[0]] = "failed"
    with pytest.raises(ValueError, match="上游"):
        verify_append(history, tasks, spec, "original", day)
    history.states[spec.task_id] = "success"
    with pytest.raises(ValueError, match="已有该节点"):
        verify_append(history, tasks, spec, "original", day)


def load_dag():
    pytest.importorskip("airflow.sdk")
    definition = importlib.util.spec_from_file_location(
        "market_daily_test", DAGS_DIR / "market_daily.py"
    )
    module = importlib.util.module_from_spec(definition)
    definition.loader.exec_module(module)
    return module.dag


def test_airflow_import_and_preview_has_no_business_side_effects(monkeypatch, tmp_path):
    day = date(2026, 12, 11)
    dag = load_dag()
    ts = dag.get_task("tushare.ods.stock__quotes__daily")
    rq = dag.get_task("ricequant.ods.stock_daily")
    assert ts.dag_id == rq.dag_id == "market_daily"
    assert ts.pool != rq.pool
    assert ts.task_id not in rq.upstream_task_ids
    assert rq.task_id not in ts.upstream_task_ids
    from market_pipeline.operators import DockerBusiness

    monkeypatch.setenv("AIRFLOW_EXECUTE_BUSINESS", "0")
    monkeypatch.setenv("MARKET_LOCK_DIR", str(tmp_path))
    monkeypatch.setattr(
        DockerBusiness, "run", lambda *args: pytest.fail("business code in preview")
    )
    context = {
        "dag_run": SimpleNamespace(run_type="scheduled", conf={"batch_date": day.isoformat()})
    }
    for task in (ts, rq):
        assert task._dispatch(context)["status"] == "preview"


def test_run_mode_uses_trigger_date_and_not_execution_date():
    pytest.importorskip("airflow.sdk")
    from market_pipeline.operators import is_historical_run

    day = date(2026, 12, 14)
    next_day = datetime.fromisoformat("2026-12-15T00:01:00+08:00")
    assert not is_historical_run(SimpleNamespace(run_type="scheduled", conf={}, run_after=next_day), day)
    assert is_historical_run(SimpleNamespace(run_type="manual", conf={}, run_after=next_day), day)
    same_day = datetime.fromisoformat("2026-12-14T23:59:00+08:00")
    assert not is_historical_run(SimpleNamespace(run_type="manual", conf={}, run_after=same_day), day)
    assert is_historical_run(SimpleNamespace(run_type="manual", conf={"replay": True}, run_after=same_day), day)


def test_tushare_next_session_dwd_requires_proven_ods_date(monkeypatch, tmp_path):
    from unittest.mock import Mock

    dag = load_dag()
    from market_pipeline.operators import AirflowFailException

    task = dag.get_task("tushare.dwd.dwd_stock_northbound_holding")
    monkeypatch.setenv("AIRFLOW_EXECUTE_BUSINESS", "1")
    monkeypatch.setenv("MARKET_LOCK_DIR", str(tmp_path))
    business = Mock(return_value="complete")
    monkeypatch.setattr(DockerBusiness, "run", business)
    receipt = {"status": "complete", "target_date": "2026-12-11"}
    context = {
        "dag_run": SimpleNamespace(run_type="scheduled", conf={"batch_date": "2026-12-14"}),
        "run_id": "scheduled__test",
        "ti": SimpleNamespace(xcom_pull=lambda **_: receipt),
    }
    with pytest.raises(AirflowFailException, match="未证明数据覆盖 2026-12-11"):
        task._dispatch(context)
    business.assert_not_called()
    receipt["verified_target_date"] = "2026-12-11"
    assert task._dispatch(context)["verified_target_date"] == "2026-12-11"
    assert business.call_args.args[1].args[-2:] == ("--require-event-date", "2026-12-11")
