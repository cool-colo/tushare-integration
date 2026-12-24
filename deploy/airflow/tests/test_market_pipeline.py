from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
import importlib.util
import io
import json
from pathlib import Path
import re
import sys
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import yaml

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"
sys.path.insert(0, str(DAGS_DIR))

from market_pipeline.business import (
    COMPLETE_WITHOUT_DATE_PROOF,
    BusinessError,
    BusinessPaused,
    BusinessResult,
    DockerBusiness,
    evaluate_status,
    evaluate_result,
    invocation,
    named_lock,
)
from market_pipeline.catalog import PROJECT, build_catalog, load_calendar
from market_pipeline.history import verify_append
from market_pipeline import notifications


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
            s.business_name or s.name
            for s in tasks.values()
            if s.stage == layer and s.source == "tushare" and not s.full
        }
        airflow_only = {
            "dwd_stock_forecast", "dwd_stock_express",
            "dwd_stock_pledge_stat", "dwd_stock_pledge_detail",
            "dwd_stock_suspend",
            "dwd_stock_adj_factor__morning", "dwd_stock_margin_trading", "dwd_stock_limit",
            "dwd_stock_st", "dwd_stock_research_report", "dwd_stock_research_report__morning",
        }
        assert existing == planned - airflow_only
    for name in re.findall(r"^  (\w+)$", re.search(r"datasets=\(\n(.*?)\n\)", rq_script, re.S)[1], re.M):
        assert f"ricequant.ods.{name}" in tasks
    rq_dwd = (PROJECT / "scripts/run_ricequant_dwd.sh").read_text()
    existing = set(re.findall(r"^  (dwd_ricequant_\w+)$", rq_dwd, re.M))
    planned = {
        s.name for s in tasks.values() if s.source == "ricequant" and s.stage == "dwd"
    }
    assert planned - existing == {
        "dwd_ricequant_stock_performance_forecast", "dwd_ricequant_stock_current_performance",
        "dwd_ricequant_stock_consensus_indicator",
        "dwd_ricequant_stock_consensus_comp_indicators",
        "dwd_ricequant_stock_securities_margin",
    }
    assert not any(
        tasks[dep].source != spec.source
        for spec in tasks.values()
        for dep in spec.dependencies
    )


@pytest.mark.parametrize('schedule', ['schedule.yaml', 'schedule.margin.yaml'])
def test_pledges_use_weekday_crawls_and_independent_rebuilds(schedule):
    tasks = build_catalog(schedule_path=DAGS_DIR / 'market_pipeline' / schedule)
    day = date(2026, 12, 23)
    for api in ('pledge_stat', 'pledge_detail'):
        for group in ('tushare', 'tushare_full'):
            if group == 'tushare_full' and schedule == 'schedule.margin.yaml':
                assert f'{group}.ods.stock__market__{api}' not in tasks
                continue
            crawl = tasks[f'{group}.ods.stock__market__{api}']
            sync = tasks[f'{group}.dwd.dwd_stock_{api}']
            assert crawl.dependencies == (f'{group}.ods.stock__basic__stock_basic',)
            assert set(sync.dependencies) == {crawl.task_id, f'{group}.dwd.dwd_trade_calendar'}
            assert sync.action == 'dwd' and sync.append_kind == 'rebuild'
            assert '--require-event-date' not in invocation(sync, day, day).args
            if group == 'tushare':
                assert (crawl.time_of_day, crawl.rule, crawl.job_type) == ('21:00', 'weekday', 'incremental')
                assert not crawl.requires_target_coverage
            else:
                assert crawl.job_type == 'full'


def test_deployed_daily_inventory_matches_legacy_batches():
    tasks = build_catalog(schedule_path=DAGS_DIR / "market_pipeline" / "schedule.margin.yaml")
    script = (PROJECT / "scripts/run_daily_market_jobs.sh").read_text()
    batches = dict(re.findall(r'^\s*"tushare-job-[^|]+\|[^|]+\|([^|"]+)(?:\|(full|all))?"', script, re.M))
    batches.pop("fund/portfolio")
    expected = set()
    for filename in ("jobs.yaml", "pre_job.yaml", "pre_open_job.yaml"):
        for job in yaml.safe_load((PROJECT / filename).read_text())["cronjob"]:
            if filename == "jobs.yaml" and job["name"] not in batches and not job["name"].startswith("airflow/"):
                continue
            kind = batches.get(job["name"]) or "incremental"
            for row in job["spiders"]:
                types = row.get("update_types", [row.get("update_type", "incremental")])
                if row.get("enabled", True) and (kind == "all" or kind in types):
                    expected.add(row["name"])
    paused = {"stock/margin/slb_len_mm", "stock/margin/slb_sec", "stock/margin/slb_sec_detail"}
    actual = {spec.business_name or spec.name for spec in tasks.values() if spec.action == "tushare_crawl"}
    assert actual == expected - paused
    assert not any(spec.full for spec in tasks.values())
    assert all(not spec.time_of_day for spec in tasks.values() if spec.action == "dwd")
    assert tasks["tushare.ods.index__basic__index_basic"].time_of_day == "18:05"
    assert tasks["tushare.ods.stock__quotes__stk_week_month_adj"].time_of_day == "22:05"
    assert tasks["tushare.ods.stock__basic__bak_basic"].time_of_day == "20:30"
    assert tasks["tushare.dwd.dwd_stock_dividend"].time_of_day == "21:05"
    assert "tushare.ods.index__basic__index_basic" in tasks["tushare.ods.index__quotes__index_weight"].dependencies
    assert "tushare.ods.index__sw__index_classify" in tasks["tushare.ods.index__sw__index_member"].dependencies
    assert "tushare.ods.stock__quotes__bak_daily" in tasks["tushare.dwd.dwd_stock_eod_quote_metrics"].dependencies
    assert "tushare.dwd.dwd_stock_research_report" in tasks["tushare.dws.dws_stock_factor_wide_v2"].dependencies


@pytest.mark.parametrize("schedule_name", ["schedule.yaml", "schedule.margin.yaml"])
def test_suspend_refreshes_are_independent_dated_pairs(schedule_name):
    tasks = build_catalog(schedule_path=DAGS_DIR / "market_pipeline" / schedule_name)
    calendar = load_calendar()
    day = date(2026, 12, 17)
    crawls = sorted((spec for spec in tasks.values() if spec.api == "suspend_d"), key=lambda spec: spec.time_of_day)
    assert [spec.time_of_day for spec in crawls] == [
        "08:08", "09:03", "09:28", "09:43", "10:38", "11:52", "13:18", "16:08", "21:08", "21:33",
    ]
    for crawl in crawls:
        assert set(crawl.dependencies) == {"tushare.ods.stock__basic__stock_basic", "tushare.dwd.dwd_trade_calendar"}
        assert invocation(crawl, day, day).args == (
            "python", "main.py", "run", "replay", "stock/quotes/suspend_d", "--trade-date", str(day),
        )
        sync, = [spec for spec in tasks.values() if crawl.task_id in spec.dependencies]
        assert sync.dependencies == (crawl.task_id,)
        assert invocation(sync, day, day).args == ("python", "main.py", "dwd", "sync", "dwd_stock_suspend")
        assert invocation(sync, day, day).table == "dwd_stock_suspend"
        for spec in (crawl, sync):
            assert spec.target(day, calendar) == day
            assert spec.target(date(2026, 10, 5), calendar) is None


def test_weekly_uses_final_session_even_before_a_holiday():
    weekly = build_catalog()["tushare.ods.stock__quotes__weekly"]
    calendar = load_calendar()
    assert weekly.target(date(2026, 9, 29), calendar) is None
    assert weekly.target(date(2026, 9, 30), calendar) == date(2026, 9, 30)
    assert weekly.target(date(2026, 10, 2), calendar) is None
    assert weekly.target(date(2026, 12, 18), calendar) == date(2026, 12, 18)
    assert weekly.target(date(2026, 12, 30), calendar) is None
    assert weekly.target(date(2026, 12, 31), calendar) == date(2026, 12, 31)
    assert weekly.target(date(2027, 1, 1), calendar) is None
    with pytest.raises(ValueError, match="outside the configured exchange calendar"):
        weekly.target(date(2027, 1, 4), calendar)


def test_daily_and_full_calendar_publication_use_business_target():
    tasks = build_catalog()
    for group in ("tushare", "tushare_full"):
        calendar = tasks[f"{group}.dwd.dwd_trade_calendar"]
        assert calendar.dependencies == (f"{group}.ods.stock__basic__trade_cal",)
        assert calendar.requires_target_coverage
        request = invocation(calendar, date(2026, 12, 21), date(2026, 12, 18))
        assert request.args[-2:] == ("--require-event-date", "2026-12-18")
        assert request.verifies_target and request.expected_target_date == date(2026, 12, 18)
        for name in ("dwd_security_master", "dwd_sw_industry_member", "dwd_ci_industry_member"):
            assert calendar.task_id in tasks[f"{group}.dwd.{name}"].dependencies
    assert "--require-event-date" not in invocation(
        tasks["tushare_full.dwd.dwd_stock_eod_price"], date(2026, 12, 21), date(2026, 12, 18)
    ).args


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
    minute = tasks["ricequant.ods.stock_minute"]
    assert minute.deadline(monday).strftime("%H:%M %z") == "15:50 +0800"
    assert invocation(minute, monday, monday).ready_time == "15:50"
    assert minute.dependencies == ()
    assert {
        "tushare.ods.stock__quotes__daily",
        "tushare.dwd.dwd_trade_calendar",
    } <= set(tasks["tushare.dwd.dwd_stock_eod_price"].dependencies)
    assert tasks["ricequant.dwd.dwd_ricequant_stock_valuation"].dependencies == (
        "ricequant.ods.stock_valuation",
    )
    v2 = tasks["tushare.dws.dws_stock_factor_wide_v2"]
    assert v2.slots == 2
    assert "tushare.dwd.dwd_trade_calendar" in v2.dependencies
    assert "tushare.ods.stock__basic__trade_cal" not in v2.dependencies
    assert tasks["tushare.dwd.dwd_stock_income"].pool == "market_sync"
    assert rq_margin.pool != tasks["tushare.ods.stock__margin__margin"].pool


def test_enabled_daily_price_and_factor_use_shared_prerequisites_and_verify_target():
    tasks = build_catalog(schedule_path=DAGS_DIR / "market_pipeline" / "schedule.margin.yaml")
    calendar = load_calendar()
    day = date(2026, 12, 17)
    holiday = date(2026, 10, 5)
    basic = "tushare.ods.stock__basic__stock_basic"
    trade_cal = "tushare.dwd.dwd_trade_calendar"
    source = "tushare.ods.stock__basic__trade_cal"
    assert tasks[basic].time_of_day == tasks[source].time_of_day == "08:00"
    assert tasks[trade_cal].dependencies == (source,)
    assert invocation(tasks[trade_cal], day, day).args[-2:] == ("--require-event-date", str(day))
    assert "tushare.ods.stock__quotes__adj_factor__late" not in tasks
    assert "tushare.dwd.dwd_stock_adj_factor__morning" not in tasks
    for spider, table, time_of_day, inputs, coverage_args in (
        ("adj_factor", "dwd_stock_adj_factor", "09:21", {trade_cal}, ()),
        ("daily", "dwd_stock_eod_price", "16:00", {trade_cal, basic}, ("--require-event-rows-over", "4460")),
    ):
        ods_id = f"tushare.ods.stock__quotes__{spider}"
        ods = tasks[ods_id]
        assert set(ods.dependencies) == inputs
        assert ods.deadline(day).strftime("%H:%M %z") == f"{time_of_day} +0800"
        assert ods.target(day, calendar) == day
        assert ods.target(holiday, calendar) is None
        assert invocation(ods, day, day).args[-3:] == ("--through-date", str(day), "--require-coverage")
        dwd = tasks[f"tushare.dwd.{table}"]
        assert set(dwd.dependencies) == {ods_id, trade_cal}
        assert invocation(dwd, day, day).args == (
            "python", "main.py", "dwd", "sync", table, "--require-event-date", str(day), *coverage_args,
        )


@pytest.mark.parametrize("schedule_name", ["schedule.yaml", "schedule.margin.yaml"])
def test_stock_open_schedule_and_target_coverage(schedule_name):
    tasks = build_catalog(schedule_path=DAGS_DIR / "market_pipeline" / schedule_name)
    calendar = load_calendar()
    day = date(2026, 12, 17)
    basic = "tushare.ods.stock__basic__stock_basic"
    trade_cal = "tushare.dwd.dwd_trade_calendar"
    for spider, table, clock, inputs, requires_coverage in (
        ("stock__quotes__stk_limit", "dwd_stock_limit", "09:10", {trade_cal, basic}, True),
        ("stock__basic__stock_st", "dwd_stock_st", "09:21", {trade_cal}, False),
    ):
        ods = tasks[f"tushare.ods.{spider}"]
        dwd = tasks[f"tushare.dwd.{table}"]
        assert set(ods.dependencies) == inputs
        assert ods.task_id in dwd.dependencies
        assert ods.deadline(day).strftime("%H:%M %z") == f"{clock} +0800"
        assert ods.target(day, calendar) == day
        assert ods.target(date(2026, 10, 5), calendar) is None
        ods_args = invocation(ods, day, day).args
        dwd_args = invocation(dwd, day, day).args
        assert ods_args[ods_args.index("--through-date") + 1] == str(day)
        assert ("--require-coverage" in ods_args) is requires_coverage
        assert ("--require-event-date" in dwd_args) is requires_coverage
        if requires_coverage:
            assert dwd_args[-2:] == ("--require-event-date", str(day))
        assert "--require-event-rows-over" not in dwd_args


@pytest.mark.parametrize("schedule_name", ["schedule.yaml", "schedule.margin.yaml"])
@pytest.mark.parametrize("api", ["forecast", "express"])
def test_earnings_disclosure_schedule(schedule_name, api):
    tasks = build_catalog(schedule_path=DAGS_DIR / "market_pipeline" / schedule_name)
    table = f"dwd_stock_{api}"
    task = tasks[f"tushare.dwd.{table}"]
    day = date(2026, 10, 5)
    assert task.deadline(day).strftime("%H:%M %z") == "21:00 +0800"
    assert task.target(day, load_calendar()) == day
    assert task.rule == "weekday"
    assert task.dependencies == ("tushare.dwd.dwd_trade_calendar",)
    assert task.pool == "market_sync" and task.append_kind == "dated"
    assert invocation(task, day, day).args == (
        "python", "main.py", "dwd", "sync-disclosure", table, "--as-of-date", str(day),
    )
    assert f"tushare.ods.stock__financial__{api}" not in tasks
    full = f"tushare_full.dwd.{table}"
    if schedule_name == "schedule.yaml":
        assert set(tasks[full].dependencies) == {
            f"tushare_full.ods.stock__financial__{api}", "tushare_full.dwd.dwd_trade_calendar",
        }
    else:
        assert full not in tasks


@pytest.mark.parametrize("schedule_name", ["schedule.yaml", "schedule.margin.yaml"])
def test_research_report_two_independent_refreshes(schedule_name):
    tasks = build_catalog(schedule_path=DAGS_DIR / "market_pipeline" / schedule_name)
    calendar = load_calendar()
    table = "dwd_stock_research_report"
    evening = tasks[f"tushare.dwd.{table}"]
    morning = tasks[f"tushare.dwd.{table}__morning"]
    assert evening.dependencies == morning.dependencies == ("tushare.dwd.dwd_trade_calendar",)
    for day, previous in (
        (date(2026, 12, 17), date(2026, 12, 16)),
        (date(2026, 12, 14), date(2026, 12, 11)),
        (date(2026, 10, 8), date(2026, 9, 30)),
    ):
        for spec, expected, clock in ((evening, day, "21:20"), (morning, previous, "09:30")):
            target = spec.target(day, calendar)
            assert target == expected
            assert spec.deadline(day).strftime("%H:%M %z") == f"{clock} +0800"
            request = invocation(spec, day, target)
            assert request.args == ("python", "main.py", "dwd", "sync-disclosure", table, "--as-of-date", str(expected))
            assert request.table == table
            assert request.needs_logs
            assert spec.target(date(2026, 10, 5), calendar) is None


def test_migrated_tushare_spiders_are_outside_legacy_jobs():
    jobs = {
        job["name"]: {spider["name"] for spider in job["spiders"]}
        for job in yaml.safe_load((PROJECT / "jobs.yaml").read_text())["cronjob"]
    }
    assert jobs["airflow/stock-open"] == {"stock/basic/stock_st", "stock/quotes/stk_limit"}
    assert jobs["stock/special/research-backfill"] == {"stock/special/report_rc"}
    assert jobs["airflow/stock-open"].isdisjoint(jobs["stock/basic"] | jobs["stock/quotes"])
    assert jobs["stock/special/research-backfill"].isdisjoint(jobs["stock/special"])
    tasks = build_catalog()
    assert "tushare_full.ods.stock__special__report_rc" in tasks["tushare_full.dwd.dwd_stock_research_report"].dependencies


def test_real_schedule_includes_all_ricequant_batches(monkeypatch):
    from ricequant_integration.specs import DATASET_SPECS

    compose = yaml.safe_load((DAGS_DIR.parent / "compose.real.yaml").read_text())
    for flag in ("TICK", "CAPITAL_FLOW", "STOCK_FACTOR_DAILY", "CONSENSUS"):
        key = "RICEQUANT_INCLUDE_" + flag
        for service in ("scheduler", "dag-processor", "api-server"):
            assert compose["services"][service]["environment"][key] == "${" + key + ":-1}"
        monkeypatch.setenv(key, "1")
    tasks = build_catalog(schedule_path=DAGS_DIR / "market_pipeline" / "schedule.margin.yaml")
    ricequant_ods = {spec.name for spec in tasks.values() if spec.source == "ricequant" and spec.stage == "ods"}
    ricequant_dwd = {spec.name for spec in tasks.values() if spec.source == "ricequant" and spec.stage == "dwd"}
    assert len(ricequant_ods) == 43
    assert ricequant_ods == DATASET_SPECS.keys() - {"instruments", "trading_calendar"}
    assert len(ricequant_dwd) == 17
    assert ricequant_dwd == {path.stem for path in (PROJECT / "tushare_integration/schema/dwd").glob("dwd_ricequant_*.yaml")}


@pytest.mark.parametrize("schedule_name", ["schedule.yaml", "schedule.margin.yaml"])
@pytest.mark.parametrize("api", ["performance_forecast", "current_performance"])
def test_ricequant_earnings_schedule(schedule_name, api):
    tasks = build_catalog(schedule_path=DAGS_DIR / "market_pipeline" / schedule_name)
    task = tasks[f"ricequant.ods.stock_{api}"]
    monday = date(2026, 12, 14)
    assert task.api == api and task.pool == "ricequant_crawl" and task.rule == "weekday"
    assert task.target(monday, load_calendar()) == monday
    assert tasks[f"ricequant.dwd.dwd_ricequant_stock_{api}"].dependencies == (task.task_id,)
    request = invocation(task, monday, monday)
    assert request.ready_time == "08:10"
    assert request.args[-6:] == ("--report-target-date", str(monday), "--end", str(monday), "--require-covered-date", str(monday))
    assert "--start" in invocation(task, monday, monday, historical=True).args


@pytest.mark.parametrize("schedule_name", ["schedule.yaml", "schedule.margin.yaml"])
def test_open_auction_session_and_date_proof(schedule_name):
    tasks = build_catalog(schedule_path=DAGS_DIR / "market_pipeline" / schedule_name)
    task = tasks["ricequant.ods.stock_open_auction"]
    monday = date(2026, 12, 14)
    assert task.api == "get_open_auction_info"
    assert task.target(monday, load_calendar()) == monday
    assert task.target(date(2026, 12, 13), load_calendar()) is None
    assert task.deadline(monday).strftime("%H:%M %z") == "16:00 +0800"
    assert task.pool == "ricequant_crawl" and task.dependencies == ()
    assert not any("open_auction" in name for name in tasks if ".ods." not in name)
    request = invocation(task, monday, monday)
    assert request.ready_time == "16:00" and request.report_target_date == monday
    assert request.args[-6:] == (
        "--report-target-date", str(monday), "--end", str(monday), "--require-covered-date", str(monday),
    )
    replay = invocation(task, monday, monday, historical=True)
    assert replay.args[-4:] == ("--start", str(monday), "--require-covered-date", str(monday))


@pytest.mark.parametrize("capital_flow", ["0", "1"])
@pytest.mark.parametrize("schedule_name", ["schedule.yaml", "schedule.margin.yaml"])
def test_ricequant_bulk_crawls_wait_for_core_ods_and_dwd(monkeypatch, capital_flow, schedule_name):
    monkeypatch.setenv("RICEQUANT_INCLUDE_CAPITAL_FLOW", capital_flow)
    monkeypatch.setenv("RICEQUANT_INCLUDE_TICK", "1")
    tasks = build_catalog(schedule_path=DAGS_DIR / "market_pipeline" / schedule_name)
    minute = "ricequant.ods.stock_minute"
    flow = "ricequant.ods.stock_capital_flow_minute"
    tick = "ricequant.ods.tick"
    core = {
        task_id for task_id, spec in tasks.items()
        if spec.source == "ricequant" and task_id not in {minute, flow, tick}
    }
    assert tasks[minute].time_of_day == "15:50"
    assert tasks[minute].dependencies == ()
    if capital_flow == "1":
        assert set(tasks[flow].dependencies) == core | {minute}
        assert tasks[tick].dependencies == (flow,)
    else:
        assert flow not in tasks
        assert set(tasks[tick].dependencies) == core | {minute}


def test_ricequant_bulk_order_only_uses_enabled_tasks(tmp_path, monkeypatch):
    monkeypatch.setenv("RICEQUANT_INCLUDE_TICK", "1")
    path = tmp_path / "schedule.yaml"
    schedule = yaml.safe_load((DAGS_DIR / "market_pipeline" / "schedule.yaml").read_text())
    schedule["enabled_tasks"] = ["ricequant.ods.stock_valuation", "ricequant.ods.tick"]
    path.write_text(yaml.safe_dump(schedule))
    tasks = build_catalog(schedule_path=path)
    assert tasks["ricequant.ods.tick"].dependencies == ("ricequant.ods.stock_valuation",)


def test_ricequant_custom_schedule_keeps_old_bulk_order_without_opt_in(tmp_path, monkeypatch):
    monkeypatch.setenv("RICEQUANT_INCLUDE_TICK", "1")
    path = tmp_path / "schedule.yaml"
    schedule = yaml.safe_load((DAGS_DIR / "market_pipeline" / "schedule.yaml").read_text())
    del schedule["ricequant"]["stock_minute_before_core"]
    minute, valuation, tick = (
        "ricequant.ods.stock_minute", "ricequant.ods.stock_valuation", "ricequant.ods.tick",
    )
    schedule["enabled_tasks"] = [minute, valuation, tick]
    path.write_text(yaml.safe_dump(schedule))
    tasks = build_catalog(schedule_path=path)
    assert tasks[minute].dependencies == (valuation,)
    assert tasks[tick].dependencies == (minute,)


def test_consensus_airflow_resumes_only_scheduled_refreshes(monkeypatch):
    monkeypatch.setenv("RICEQUANT_INCLUDE_CONSENSUS", "1")
    tasks = build_catalog()
    day, target = date(2026, 12, 14), date(2026, 12, 13)
    for name in ("stock_consensus_indicator", "stock_consensus_comp_indicators"):
        spec = tasks[f"ricequant.ods.{name}"]
        assert invocation(spec, day, target).args[-5:] == (
            "--end", str(target), "--resume-consensus-refresh", "--require-data-through", str(target),
        )
        assert "--resume-consensus-refresh" not in invocation(spec, day, target, historical=True).args


@pytest.mark.parametrize("schedule_name", ["schedule.yaml", "schedule.margin.yaml"])
def test_margin_dwd_coverage_thresholds(schedule_name):
    tasks = build_catalog(schedule_path=DAGS_DIR / "market_pipeline" / schedule_name)
    calendar = load_calendar()
    for task_id, threshold in (
        ("tushare.dwd.dwd_stock_margin_trading", "3594"),
        ("ricequant.dwd.dwd_ricequant_stock_securities_margin", "2832"),
    ):
        spec = tasks[task_id]
        upstream = next(tasks[task_id] for task_id in spec.dependencies if tasks[task_id].rule == "previous_session")
        for day, expected in (
            (date(2026, 12, 14), "2026-12-11"),
            (date(2026, 10, 8), "2026-09-30"),
        ):
            request = invocation(spec, day, upstream.target(day, calendar))
            assert request.args[-4:] == ("--require-event-date", expected, "--require-event-rows-over", threshold)
            assert request.verifies_target
            assert request.expected_target_date == date.fromisoformat(expected)
        target = date(2026, 12, 11)
        matching_proof = '{"verified_target_date":"2026-12-11"}'
        assert evaluate_status(spec, 0, matching_proof, expected_target_date=target) == "complete"
        assert evaluate_status(spec, 0, matching_proof) == COMPLETE_WITHOUT_DATE_PROOF
        for invalid in (None, "", "2026-12-10", "2026-02-30", 20261211):
            proof = json.dumps({"verified_target_date": invalid})
            assert evaluate_status(spec, 0, proof, expected_target_date=target) == COMPLETE_WITHOUT_DATE_PROOF
        with pytest.raises(BusinessError, match="业务容器退出码"):
            evaluate_status(spec, 1, matching_proof, expected_target_date=target)


@pytest.mark.parametrize("task_id,threshold", [
    ("tushare.dwd.dwd_stock_eod_price", -1),
    ("tushare.dwd.dwd_stock_eod_price", True),
    ("ricequant.ods.stock_securities_margin", 0),
])
def test_invalid_dwd_coverage_threshold_configuration(tmp_path, task_id, threshold):
    schedule = yaml.safe_load((DAGS_DIR / "market_pipeline" / "schedule.yaml").read_text())
    schedule["dwd_require_event_rows_over"][task_id] = threshold
    path = tmp_path / "schedule.yaml"
    path.write_text(yaml.safe_dump(schedule))
    with pytest.raises(ValueError, match="dwd_require_event_rows_over"):
        build_catalog(schedule_path=path)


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


def test_enabled_tasks_filters_by_id_or_group_without_removing_dependencies(monkeypatch, tmp_path):
    monkeypatch.setenv("RICEQUANT_INCLUDE_TICK", "0")
    original = build_catalog()
    schedule = yaml.safe_load((DAGS_DIR / "market_pipeline" / "schedule.yaml").read_text())
    modified = tmp_path / "schedule.yaml"
    upstream = "ricequant.ods.stock_valuation"
    downstream = "ricequant.dwd.dwd_ricequant_stock_valuation"
    cross_source = "tushare.ods.stock__quotes__daily"
    cross_source_upstreams = set(original[cross_source].dependencies) | {"tushare.ods.stock__basic__trade_cal"}
    schedule["cross_source_dependencies"] = {downstream: [cross_source]}
    schedule["enabled_tasks"] = ["ricequant.ods", downstream, cross_source, *sorted(cross_source_upstreams)]
    modified.write_text(yaml.safe_dump(schedule))
    selected = build_catalog(schedule_path=modified)
    assert set(selected) == {
        name for name in original if name.startswith("ricequant.ods.")
    } | {downstream, cross_source} | cross_source_upstreams
    assert selected[downstream].dependencies == (upstream, cross_source)
    assert selected[downstream].same_date_dependencies == (cross_source,)
    assert "ricequant.ods.tick" not in selected

    schedule["enabled_tasks"] = [downstream]
    modified.write_text(yaml.safe_dump(schedule))
    with pytest.raises(ValueError, match=f"{upstream}, {cross_source}"):
        build_catalog(schedule_path=modified)

    schedule["enabled_tasks"] = ["ricequant.ods.typo"]
    modified.write_text(yaml.safe_dump(schedule))
    with pytest.raises(ValueError, match="Unknown enabled_tasks selector"):
        build_catalog(schedule_path=modified)

    schedule["enabled_tasks"] = []
    modified.write_text(yaml.safe_dump(schedule))
    assert build_catalog(schedule_path=modified) == {}


@pytest.mark.parametrize(
    ("override", "rows", "display"),
    [(True, 125, "125"), (False, 0, "0"), (False, "not_applicable", "不适用"), (False, "unavailable", "未取得")],
)
def test_dingtalk_message_contains_run_context(monkeypatch, tmp_path, override, rows, display):
    config = tmp_path / "config.yaml"
    config.write_text('dingtalk_webhook: "https://example.invalid/config"\n')
    monkeypatch.setenv("MARKET_LOCAL_BUSINESS_DIR", str(tmp_path))
    monkeypatch.delenv("DINGTALK_WEBHOOK", raising=False)
    if override:
        monkeypatch.setenv("DINGTALK_WEBHOOK", "https://example.invalid/override")
    delivery = Mock(return_value=io.BytesIO(b'{"errcode":0}'))
    monkeypatch.setattr(notifications, "urlopen", delivery)
    day, target = date(2026, 12, 14), date(2026, 12, 11)
    context = {"run_id": "run-test", "ti": SimpleNamespace(try_number=2)}
    log = Mock()
    notifications.notify_ricequant(
        log, context, "ricequant.ods.stock_securities_margin", day, target, "完成", target_rows=rows
    )
    request = delivery.call_args.args[0]
    assert request.full_url == f"https://example.invalid/{'override' if override else 'config'}"
    assert delivery.call_args.kwargs == {"timeout": 10}
    message = json.loads(request.data)["markdown"]
    assert message["title"] == "牛 米筐任务完成 [ricequant.ods.stock_securities_margin]"
    assert all(value in message["text"] for value in (str(day), str(target), "run-test", "尝试次数：2"))
    assert f"目标日行数：{display}" in message["text"]
    log.warning.assert_not_called()

    delivery.side_effect = OSError("https://example.invalid/secret")
    notifications.notify_ricequant(log, context, "ricequant.ods.stock_securities_margin", day, target, "失败")
    log.warning.assert_called_once()
    assert "secret" not in str(log.warning.call_args)


@pytest.mark.parametrize(
    ("row_count", "expected"),
    [
        ({"date": "2026-12-11", "status": "counted", "rows": 3540}, 3540),
        ({"date": "2026-12-11", "status": "counted", "rows": 0}, 0),
        ({"date": "2026-12-11", "status": "counted", "rows": True}, "unavailable"),
        ({"date": "2026-12-14", "status": "counted", "rows": 999}, "unavailable"),
        ({"date": "2026-12-11", "status": "not_applicable"}, "not_applicable"),
        ({"date": "2026-12-11", "status": "unavailable"}, "unavailable"),
        (None, "unavailable"),
    ],
)
def test_target_rows_cannot_change_ods_status_or_dwd_date_proof(row_count, expected):
    day, target = date(2026, 12, 14), date(2026, 12, 11)
    tasks = build_catalog()
    ods = tasks["ricequant.ods.stock_securities_margin"]
    dwd = tasks["ricequant.dwd.dwd_ricequant_stock_securities_margin"]
    ods_tail = json.dumps({"run_id": "test", "status": "complete_with_gaps", "target_row_count": row_count})
    assert evaluate_result(ods, 0, ods_tail, invocation(ods, day, target)) == BusinessResult("complete_with_gaps", expected)
    request = invocation(dwd, day, target)
    assert request.report_target_date == target
    for proof, status in ((target.isoformat(), "complete"), (None, COMPLETE_WITHOUT_DATE_PROOF)):
        tail = json.dumps({"verified_target_date": proof, "target_row_count": row_count})
        assert evaluate_result(dwd, 0, tail, request) == BusinessResult(status, expected)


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
    assert request.args[request.args.index("--report-target-date") + 1] == str(friday)
    assert request.report_target_date == friday
    request = invocation(tasks["ricequant.ods.stock_dividend_info"], monday, monday)
    assert request.args[-5:] == (
        "--end", "2026-12-14", "--resume-dividend-refresh", "--require-data-through", "2026-12-14",
    )
    ts = tasks["tushare.ods.stock__quotes__daily"]
    assert invocation(ts, monday, monday).args[-3:] == ("--through-date", "2026-12-14", "--require-coverage")
    for spider in ("stock__margin__margin", "stock__margin__margin_detail", "stock__special__hk_hold"):
        morning = tasks[f"tushare.ods.{spider}"]
        call = invocation(morning, monday, friday)
        assert call.args[-3:] == ("--through-date", "2026-12-11", "--require-coverage")
        assert "--no-dependencies" in call.args
        assert morning.dependencies == ("tushare.dwd.dwd_trade_calendar",)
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


def test_optional_factor_rescan_keeps_original_table_name(tmp_path):
    schedule = yaml.safe_load((DAGS_DIR / "market_pipeline" / "schedule.yaml").read_text())
    schedule["tushare"]["adj_factor_evening_rescan"] = True
    path = tmp_path / "schedule.yaml"
    path.write_text(yaml.safe_dump(schedule))
    tasks = build_catalog(schedule_path=path)
    day = date(2026, 12, 14)
    assert invocation(tasks["tushare.dwd.dwd_stock_adj_factor__morning"], day, day).table == "dwd_stock_adj_factor"


def test_scheduled_tushare_jobs_use_registered_spider_names():
    pytest.importorskip("scrapy")
    from scrapy.settings import Settings
    from scrapy.spiderloader import SpiderLoader

    loader = SpiderLoader.from_settings(Settings({"SPIDER_MODULES": ["tushare_integration.spiders"]}))
    registered = set(loader.list())
    day = date(2026, 12, 14)
    tasks = build_catalog()
    scheduled = {
        spec.business_name or invocation(spec, day, day).generated_job["cronjob"][0]["spiders"][0]["name"]
        for spec in tasks.values() if spec.action == "tushare_crawl"
    }
    assert scheduled <= registered
    assert tasks["tushare_full.ods.stock__special__hm_detail"].dependencies == (
        "tushare_full.dwd.dwd_trade_calendar",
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
    from market_pipeline import operators

    monkeypatch.setenv("AIRFLOW_EXECUTE_BUSINESS", "0")
    monkeypatch.setenv("MARKET_LOCK_DIR", str(tmp_path))
    monkeypatch.setattr(
        operators.DockerBusiness, "run", lambda *args: pytest.fail("business code in preview")
    )
    monkeypatch.setattr(operators, "notify_ricequant", lambda *args: pytest.fail("notification in preview"))
    context = {
        "dag_run": SimpleNamespace(run_type="scheduled", conf={"batch_date": day.isoformat()})
    }
    for task in (ts, rq):
        assert task._dispatch(context)["status"] == "preview"


def test_airflow_graph_and_append_respect_enabled_tasks(monkeypatch, tmp_path):
    dag = load_dag()
    from market_pipeline.operators import AirflowFailException, AirflowSkipException, pipeline_branch

    old_task = dag.get_task("ricequant.ods.stock_minute")
    schedule = yaml.safe_load((DAGS_DIR / "market_pipeline" / "schedule.yaml").read_text())
    schedule["enabled_tasks"] = ["ricequant.ods.stock_daily"]
    modified = tmp_path / "schedule.yaml"
    modified.write_text(yaml.safe_dump(schedule))
    monkeypatch.setenv("MARKET_SCHEDULE", str(modified))
    selected = load_dag()
    assert set(selected.task_ids) & build_catalog().keys() == {"ricequant.ods.stock_daily"}
    assert not any(task_id.startswith("tushare.") for task_id in selected.task_ids)
    assert old_task.task_id not in selected.task_ids
    context = {"dag_run": SimpleNamespace(conf={"batch_date": "2026-12-11"})}
    with pytest.raises(AirflowSkipException, match="已禁用"):
        old_task._dispatch(context)
    context["dag_run"].conf.update(mode="append", batch_run_id="test", task_id=old_task.task_id)
    with pytest.raises(AirflowFailException, match="已存在的日常任务 ID"):
        pipeline_branch(**context)


@pytest.mark.parametrize(
    ("result", "error", "outcome"),
    [
        ("complete", None, "完成"),
        ("complete_with_gaps", None, "完成（存在数据缺口）"),
        (None, BusinessPaused("quota"), "配额暂停"),
        (None, BusinessError("exit code 1"), "失败"),
    ],
)
def test_live_ricequant_task_sends_start_and_outcome(monkeypatch, tmp_path, result, error, outcome):
    dag = load_dag()
    from market_pipeline import operators

    monkeypatch.setenv("AIRFLOW_EXECUTE_BUSINESS", "1")
    monkeypatch.setenv("MARKET_LOCAL_BUSINESS_DIR", str(tmp_path))
    monkeypatch.setenv("MARKET_LOCK_DIR", str(tmp_path))
    (tmp_path / "ricequant.yaml").write_text('{}')
    business = Mock(return_value=BusinessResult(result, 0) if result else None, side_effect=error)
    monkeypatch.setattr(operators.DockerBusiness, "run", business)
    notify = Mock()
    monkeypatch.setattr(operators, "notify_ricequant", notify)
    task = dag.get_task("ricequant.ods.stock_daily")
    context = {
        "dag_run": SimpleNamespace(run_type="scheduled", conf={"batch_date": "2026-12-11"}),
        "run_id": "scheduled__test",
    }
    if error:
        error_type = operators.AirflowFailException if isinstance(error, BusinessPaused) else BusinessError
        with pytest.raises(error_type):
            task._dispatch(context)
    else:
        assert task._dispatch(context)["status"] == result
    assert [call.args[5] for call in notify.call_args_list] == ["开始", outcome]
    assert "target_rows" not in notify.call_args_list[0].kwargs
    assert notify.call_args_list[1].kwargs == ({} if error else {"target_rows": 0})
    business.assert_called_once()


def test_live_ricequant_task_waits_for_release_before_notifications(monkeypatch, tmp_path):
    dag = load_dag()
    from airflow.sdk.exceptions import TaskDeferred
    from market_pipeline import operators

    class BeforeRelease(datetime):
        @classmethod
        def now(cls, tz):
            return datetime(2026, 12, 11, 10, tzinfo=tz)

    monkeypatch.setenv("AIRFLOW_EXECUTE_BUSINESS", "1")
    monkeypatch.setenv("MARKET_LOCAL_BUSINESS_DIR", str(tmp_path))
    (tmp_path / "ricequant.yaml").write_text('{}')
    monkeypatch.setattr(operators, "datetime", BeforeRelease)
    notify = Mock()
    monkeypatch.setattr(operators, "notify_ricequant", notify)
    task = dag.get_task("ricequant.ods.stock_daily")
    context = {"dag_run": SimpleNamespace(run_type="scheduled", conf={"batch_date": "2026-12-11"})}
    with pytest.raises(TaskDeferred):
        task._dispatch(context)
    notify.assert_not_called()

    (tmp_path / "ricequant.yaml").unlink()
    with pytest.raises(FileNotFoundError):
        task._dispatch(context)
    assert notify.call_args.args[5:] == ("失败", "FileNotFoundError")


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
    business = Mock(return_value=BusinessResult("complete"))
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


@pytest.mark.parametrize("task_id,threshold", [
    ("tushare.dwd.dwd_stock_margin_trading", "3594"),
    ("ricequant.dwd.dwd_ricequant_stock_securities_margin", "2832"),
])
def test_margin_dwd_dispatch_uses_previous_session_for_coverage(monkeypatch, tmp_path, task_id, threshold):
    task = load_dag().get_task(task_id)
    docker = pytest.importorskip("docker")
    monkeypatch.setenv("AIRFLOW_EXECUTE_BUSINESS", "1")
    monkeypatch.setenv("MARKET_LOCK_DIR", str(tmp_path))
    monkeypatch.setenv("MARKET_RUNTIME_DIR", str(tmp_path))
    monkeypatch.setenv("MARKET_HOST_BUSINESS_DIR", str(tmp_path))
    monkeypatch.setenv("MARKET_LOCAL_BUSINESS_DIR", str(tmp_path))
    monkeypatch.setenv("TUSHARE_DWD_IMAGE", "test")
    monkeypatch.setenv("RICEQUANT_DWD_IMAGE", "test")
    monkeypatch.setattr("market_pipeline.operators.notify_ricequant", Mock())
    monkeypatch.setattr(docker, "from_env", Mock())
    execute = Mock(side_effect=[
        (0, '{"verified_target_date":"2026-09-30"}'),
        (0, '{"verified_target_date":"2026-09-29"}'),
        (0, '{"verified_target_date":null}'),
    ])
    monkeypatch.setattr(DockerBusiness, "_execute", execute)
    context = {
        "dag_run": SimpleNamespace(run_type="scheduled", conf={"batch_date": "2026-10-08"}),
        "run_id": "scheduled__test",
        "ti": SimpleNamespace(xcom_pull=lambda **_: {
            "status": "complete", "target_date": "2026-09-30", "verified_target_date": "2026-09-30",
        }),
    }

    assert task._dispatch(context)["verified_target_date"] == "2026-09-30"
    assert execute.call_args.args[2].args[-4:] == (
        "--require-event-date", "2026-09-30", "--require-event-rows-over", threshold,
    )
    for _ in range(2):
        receipt = task._dispatch(context)
        assert receipt["status"] == "complete"
        assert receipt["verified_target_date"] is None


@pytest.mark.parametrize("upstream,downstream", [
    ("ricequant.dwd.dwd_ricequant_stock_securities_margin", "tushare.dwd.dwd_stock_eod_price"),
    ("tushare.dwd.dwd_stock_margin_trading", "ricequant.dwd.dwd_ricequant_stock_valuation"),
])
def test_cross_source_threshold_requires_matching_proof_for_live_run(monkeypatch, tmp_path, upstream, downstream):
    schedule = yaml.safe_load((DAGS_DIR / "market_pipeline" / "schedule.yaml").read_text())
    schedule["cross_source_dependencies"] = {downstream: [upstream]}
    path = tmp_path / "schedule.yaml"
    path.write_text(yaml.safe_dump(schedule))
    monkeypatch.setenv("MARKET_SCHEDULE", str(path))
    task = load_dag().get_task(downstream)
    from market_pipeline.operators import AirflowFailException

    spec = task.specs[downstream]
    day = date(2026, 12, 11)
    calendar = load_calendar()
    receipt = {"status": "complete", "target_date": day.isoformat()}

    def receipt_for(task_id):
        return receipt if task_id == upstream else None

    for date_proof in (None, "2026-12-10", "invalid"):
        receipt["verified_target_date"] = date_proof
        with pytest.raises(AirflowFailException, match="跨源上游.*没有 2026-12-11"):
            task._prepare({}, spec, day, day, calendar, True, receipt_for)

    receipt["verified_target_date"] = day.isoformat()
    assert task._prepare({}, spec, day, day, calendar, True, receipt_for) == (None, day)
    receipt.update(status="preview", verified_target_date=None)
    assert task._prepare({}, spec, day, day, calendar, False, receipt_for) == (None, day)
