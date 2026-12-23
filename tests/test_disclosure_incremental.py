import datetime as dt
import json
import os
import pickle
import subprocess
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import yaml
from typer.testing import CliRunner

from tushare_integration import commands
from tushare_integration import disclosure_incremental as disclosure
from tushare_integration.db_engine import DatabaseEngineFactory
from tushare_integration.settings import DisclosureIncrementalConfig


AS_OF = dt.date(2026, 12, 1)
BALANCE = "dwd_stock_balance_sheet"
RESEARCH = "dwd_stock_research_report"


def payload(fields, rows, **kwargs):
    return {"code": 0, "data": {"fields": fields, "items": rows, **kwargs}}


def test_financial_periods_cross_years_and_exclude_the_current_quarter_end():
    for table in (BALANCE, "dwd_stock_cashflow", "dwd_stock_income"):
        scopes = disclosure.request_scopes(table, AS_OF, [])
        assert len(scopes) == 60
        assert list(dict.fromkeys(scope["period"] for scope in scopes)) == [
            "20250930", "20251231", "20260331", "20260630", "20260930",
        ]
        assert [scope["report_type"] for scope in scopes[:12]] == [str(n) for n in range(1, 13)]
    assert len(disclosure.request_scopes("dwd_stock_financial_indicator", AS_OF, [])) == 5
    for table in ("dwd_stock_main_business", "dwd_stock_top10_holders", "dwd_stock_top10_floatholders"):
        assert disclosure.request_scopes(table, dt.date(2026, 12, 31), []) == [
            {"period": "20260630"}, {"period": "20260930"},
        ]
        assert disclosure.request_scopes(table, dt.date(2027, 1, 1), [])[-1] == {"period": "20261231"}


def test_inclusive_natural_day_windows_and_important_funds():
    for table, field, first_day, count in [
        (disclosure.DIVIDEND_TABLE, "ann_date", "20261125", 14),
        (RESEARCH, "report_date", "20261117", 15),
        ("dwd_stock_share_float", "ann_date", "20261125", 7),
    ]:
        scopes = disclosure.request_scopes(table, AS_OF, [])
        assert len(scopes) == count
        assert scopes[0] == {field: first_day}
        assert {field: "20261201"} in scopes
    assert disclosure.request_scopes(disclosure.DIVIDEND_TABLE, AS_OF, [])[-1] == {"imp_ann_date": "20261201"}
    assert disclosure.request_scopes(disclosure.FUND_TABLE, AS_OF, []) == []
    assert disclosure.request_scopes(disclosure.FUND_TABLE, AS_OF, ["000001.OF"]) == [
        {"ts_code": "000001.OF", "start_date": "20261003", "end_date": "20261201"},
    ]


def test_pagination_continues_after_a_short_page_until_empty():
    fields = ["ts_code", "report_date"]
    scope = {"report_date": "20261201"}
    fetch = Mock(side_effect=[
        payload(fields, [["600001.SH", "20261201"]]),
        payload(fields, [["600002.SH", "20261201"]]),
        {"code": 0, "data": None},
    ])
    frames = list(disclosure.collect_scope(fetch, fields, scope, disclosure.PULLS[RESEARCH], None))
    assert [call.args[0]["offset"] for call in fetch.call_args_list] == [0, 1, 2]
    assert [frame["ts_code"].iloc[0] for frame in frames] == ["600001.SH", "600002.SH"]


def test_repeated_pagination_and_truncated_unpaged_responses_fail():
    fields = ["ts_code", "report_date"]
    scope = {"report_date": "20261201"}
    fetch = Mock(return_value=payload(fields, [["600001.SH", "20261201"]]))
    with pytest.raises(RuntimeError, match="Overlapping pages"):
        list(disclosure.collect_scope(fetch, fields, scope, disclosure.PULLS[RESEARCH], None))

    fields = ["ts_code", "ann_date"]
    scope = {"ann_date": "20261201"}
    fetch = Mock(return_value=payload(fields, [["600001.SH", "20261201"]]))
    with pytest.raises(RuntimeError, match="truncated"):
        list(disclosure.collect_scope(fetch, fields, scope, disclosure.PULLS[disclosure.DIVIDEND_TABLE], 1))


@pytest.mark.parametrize("table", disclosure.EARNINGS_TABLES)
def test_earnings_pages_keep_candidates_in_one_observation(table):
    fields = ["ts_code", "ann_date", "end_date", "value"]
    scope = {"ann_date": "20261201"}
    first = ["600001.SH", "20261201", "20261231", 1]
    second = [*first[:-1], 2]
    fetch = Mock(side_effect=[payload(fields, [first, first]), payload(fields, [first, second]), payload(fields, [])])
    pages = disclosure.collect_scope(fetch, fields, scope, disclosure.PULLS[table], None, allow_partial_overlap=True)
    frame, = disclosure.earnings_pages(pages)
    assert frame.value.tolist() == [1, 2]
    assert [call.args[0]["offset"] for call in fetch.call_args_list] == [0, 2, 4]
    assert len(disclosure.request_scopes(table, AS_OF, [])) == 15


def test_period_requests_follow_has_more_and_reject_ignored_offsets():
    fields = ["ts_code", "end_date", "report_type"]
    scope = {"period": "20260930", "report_type": "1"}
    first_page = payload(fields, [["600001.SH", "20260930", "1"]], has_more=True)
    last_page = payload(fields, [["600002.SH", "20260930", "1"]], has_more=False)
    fetch = Mock(side_effect=[first_page, last_page])
    assert len(list(disclosure.collect_scope(fetch, fields, scope, disclosure.PULLS[BALANCE], None))) == 2
    assert [call.args[0] for call in fetch.call_args_list] == [scope, scope | {"offset": 1, "limit": 1}]

    fetch = Mock(return_value=first_page)
    with pytest.raises(RuntimeError, match="Overlapping pages"):
        list(disclosure.collect_scope(fetch, fields, scope, disclosure.PULLS[BALANCE], None))


def test_period_request_without_has_more_requires_verified_short_response():
    fields = ["ts_code", "end_date"]
    scope = {"period": "20260930"}
    pull = disclosure.PULLS["dwd_stock_top10_holders"]
    fetch = Mock(return_value=payload(fields, [["600001.SH", "20260930"]]))
    for limit in (None, 1):
        with pytest.raises(RuntimeError, match="Missing pagination evidence"):
            list(disclosure.collect_scope(fetch, fields, scope, pull, limit))
    assert len(list(disclosure.collect_scope(fetch, fields, scope, pull, 2))) == 1


def test_fund_pages_can_repeat_and_include_older_reports_announced_in_window():
    fields = ["ts_code", "ann_date", "end_date", "symbol"]
    scope = disclosure.request_scopes(disclosure.FUND_TABLE, AS_OF, ["510300.SH"])[0]
    first_row = ["510300.SH", "20261027", "20260930", "600001.SH"]
    later_row = ["510300.SH", "20261201", "20260930", "600002.SH"]
    fetch = Mock(side_effect=[
        payload(fields, [first_row]), payload(fields, [first_row]), payload(fields, [later_row]), payload(fields, []),
    ])
    frames = list(disclosure.collect_scope(
        fetch, fields, scope, disclosure.PULLS[disclosure.FUND_TABLE], None, allow_repeated_pages=True,
    ))
    assert [frame.iloc[0].tolist() for frame in frames] == [first_row, first_row, later_row]
    assert [call.args[0]["offset"] for call in fetch.call_args_list] == [0, 1, 2, 3]


@pytest.mark.parametrize(
    "ann_date,end_date,error",
    [
        ("20261002", "20260930", "outside requested ann_date"),
        ("20261202", "20260930", "outside requested ann_date"),
        (None, "20260930", "outside requested ann_date"),
        ("20261003", None, "invalid end_date"),
        ("20261027", "20261202", "invalid end_date"),
    ],
)
def test_fund_rejects_invalid_announcement_scope_or_report_date(ann_date, end_date, error):
    fields = ["ts_code", "ann_date", "end_date"]
    scope = disclosure.request_scopes(disclosure.FUND_TABLE, AS_OF, ["510300.SH"])[0]
    with pytest.raises(RuntimeError, match=error):
        disclosure.page_frame(payload(fields, [["510300.SH", ann_date, end_date]]), fields, scope, 0)


def test_scopes_reject_ignored_selectors_missing_data_and_ambiguous_api_errors():
    fields = ["ts_code", "end_date", "report_type"]
    scope = {"period": "20260930", "report_type": "1"}
    with pytest.raises(RuntimeError, match="different report_type"):
        disclosure.page_frame(payload(fields, [["600001.SH", "20260930", "2"]]), fields, scope, 0)
    with pytest.raises(RuntimeError, match="Missing Tushare response"):
        disclosure.page_frame({"code": 0}, fields, scope, 0)
    with pytest.raises(RuntimeError, match="code"):
        disclosure.page_frame({"code": -1, "msg": "没有数据权限"}, fields, scope, 0)
    with pytest.raises(RuntimeError, match="code"):
        disclosure.page_frame({"code": -1, "msg": "暂无数据"}, fields, scope, 1)
    empty, more = disclosure.page_frame(
        {"code": -2001, "msg": "抱歉，您查询的数据为空，请确认输入参数是否正确", "data": None},
        fields, scope, 1,
    )
    assert empty.empty and not more


def test_retry_publishes_nothing_until_all_scopes_succeed(monkeypatch, tmp_path):
    table = disclosure.DIVIDEND_TABLE
    manager = Mock()
    manager.settings = SimpleNamespace(
        disclosure_incremental=DisclosureIncrementalConfig(),
        tushare_point=10000,
        get_download_delay=lambda: 0,
    )
    manager.load_spec.return_value = {"source": {"schema_name": "stock/financial/dividend"}}
    calls = []
    published = []
    failed_day = {"ann_date": "20261125"}
    first_run = True

    def fetch(_session, _settings, api, fields, scope, _delay):
        assert api == "dividend"
        calls.append(scope)
        if scope == {"ann_date": "20261126"} and first_run:
            raise RuntimeError("source timeout")
        defaults = {key: None for key in fields}
        defaults.update(ts_code="600001.SH", end_date="20260930", ann_date="20261125", imp_ann_date="20261125")
        rows = [[defaults[key] for key in fields]] if scope in (failed_day, {"imp_ann_date": "20261125"}) else []
        return payload(fields, rows)

    def publish(_manager, _source, staged, item_count):
        staged.seek(0)
        for _ in range(item_count):
            published.extend(pickle.load(staged)["raw_data"].to_dict("records"))

    monkeypatch.setattr(disclosure, "fetch_page", fetch)
    monkeypatch.setattr(disclosure, "publish_staged", publish)

    with pytest.raises(RuntimeError, match="timeout"):
        disclosure.sync_incremental(manager, table, AS_OF, tmp_path)
    manager.sync_table.assert_not_called()
    assert published == []
    state = tmp_path / f"{table}.json"
    assert json.loads(state.read_text())[0] == {"ann_date": "20261126"}

    first_run = False
    calls.clear()
    disclosure.sync_incremental(manager, table, AS_OF + dt.timedelta(days=2), tmp_path)
    assert calls[0] == {"ann_date": "20261126"}
    assert failed_day in calls  # This day fell out of the ordinary window.
    assert {"ann_date": "20261203"} in calls
    assert len(published) == 1  # Announcement and implementation views return the same row.
    assert published[0]["ann_date"] == dt.date(2026, 11, 25)
    assert published[0]["cash_div_tax"] is None
    assert not state.exists()
    manager.sync_table.assert_called_once_with(table)


def test_cli_always_collects_scheduled_tables_and_skips_funds_with_empty_list(monkeypatch, tmp_path):
    manager = Mock()
    manager.settings.disclosure_incremental = DisclosureIncrementalConfig()
    monkeypatch.setattr(commands, "DWDManager", lambda: manager)
    sync = Mock(side_effect=RuntimeError("source failed"))
    monkeypatch.setattr(disclosure, "sync_incremental", sync)
    runner = CliRunner()

    result = runner.invoke(commands.dwd_app, [
        "sync-disclosure", RESEARCH, "--as-of-date", "2026-01-01", "--state-dir", str(tmp_path),
    ])
    assert result.exit_code == disclosure.ISOLATED_FAILURE
    assert sync.call_args.args == (manager, RESEARCH, dt.date(2026, 1, 1), tmp_path)
    assert runner.invoke(commands.dwd_app, ["sync-disclosure", disclosure.FUND_TABLE]).exit_code == 0
    manager.sync_table.assert_not_called()
    sync.assert_called_once()

    # An old config can still be mounted while upgrading. Its switch has no effect.
    old = {"enabled_tables": [], "fund_codes": ["000001.OF"]}
    manager.settings.disclosure_incremental = DisclosureIncrementalConfig.model_validate(old)
    assert manager.settings.disclosure_incremental.model_dump() == {"row_limits": {}, "fund_codes": ["000001.OF"]}
    sync.side_effect = None
    assert runner.invoke(commands.dwd_app, ["sync-disclosure", BALANCE]).exit_code == 0
    assert sync.call_args.args[1] == BALANCE
    assert runner.invoke(commands.dwd_app, ["sync-disclosure", disclosure.FUND_TABLE]).exit_code == 0
    assert sync.call_args.args[1] == disclosure.FUND_TABLE


@pytest.mark.parametrize("api,metric", [("forecast", "net_profit_min"), ("express", "revenue")])
def test_earnings_vip_pages_share_observation_and_keep_raw(monkeypatch, tmp_path, api, metric):
    manager = Mock()
    manager.settings = SimpleNamespace(disclosure_incremental=DisclosureIncrementalConfig(),
                                       tushare_point=10000, get_download_delay=lambda: 0)
    manager.load_spec.return_value = {"source": {"schema_name": f"stock/financial/{api}"}}
    database = Mock()
    monkeypatch.setattr(DatabaseEngineFactory, "create", lambda _: database)
    table = f"dwd_stock_{api}"
    future = {"ann_date": "20261202"}
    state = tmp_path / f"{table}.json"
    disclosure.write_pending(state, [future])

    def fetch(_session, _settings, endpoint, fields, params, _delay):
        assert endpoint == f"{api}_vip" and params["limit"] == 1000
        assert params["ann_date"] < future["ann_date"]
        if params["ann_date"] != "20261201" or params["offset"] >= 2:
            return payload(fields, [])
        row = dict.fromkeys(fields)
        row.update(ts_code="600001.SH", ann_date="20261201", end_date="20261231")
        row[metric] = 10 + params["offset"]
        return payload(fields, [[row[field] for field in fields]])

    monkeypatch.setattr(disclosure, "fetch_page", fetch)
    disclosure.sync_incremental(manager, table, AS_OF, tmp_path)
    database.insert.assert_called_once()
    raw = database.insert.call_args.kwargs["data"]
    latest = database.upsert.call_args.kwargs["data"]
    assert len(raw) == 2 and raw._ingest_time.nunique() == 1 and raw._record_hash.nunique() == 2
    assert latest._record_hash.tolist() == [raw._record_hash.min()]
    assert disclosure.previous_scopes(state, table, []) == [future]
    manager.sync_table.assert_called_once_with(table)


def test_staged_data_reuses_raw_and_ods_writes_with_actual_batch_metadata(monkeypatch, tmp_path):
    manager = Mock()
    manager.settings = SimpleNamespace(
        disclosure_incremental=DisclosureIncrementalConfig(),
        tushare_point=10000,
        get_download_delay=lambda: 0,
    )
    manager.load_spec.return_value = {"source": {"schema_name": "stock/special/report_rc"}}
    db = Mock()
    monkeypatch.setattr(DatabaseEngineFactory, "create", lambda _: db)

    def fetch(_session, _settings, api, fields, params, _delay):
        assert api == "report_rc"
        if params["report_date"] != "20261201" or params["offset"]:
            return payload(fields, [])
        row = dict.fromkeys(fields)
        row.update(ts_code="600001.SH", report_date="20261201", create_time="2026-12-01 18:00:00")
        return payload(fields, [[row[field] for field in fields]])

    monkeypatch.setattr(disclosure, "fetch_page", fetch)
    disclosure.sync_incremental(manager, RESEARCH, AS_OF, tmp_path)
    (raw_name,) = db.insert.call_args.args
    (ods_name,) = db.upsert.call_args.args
    raw = db.insert.call_args.kwargs["data"]
    ods = db.upsert.call_args.kwargs["data"]
    assert (raw_name, ods_name) == ("report_rc_raw", "report_rc")
    assert raw["_record_hash"].iloc[0] == ods["_record_hash"].iloc[0]
    assert raw["_api_name"].iloc[0] == "report_rc"
    assert raw["_batch_id"].iloc[0]
    assert raw["_ingest_time"].iloc[0].tzinfo == dt.timezone.utc
    assert raw["report_date"].iloc[0] == AS_OF
    manager.sync_table.assert_called_once_with(RESEARCH)


@pytest.mark.parametrize("fetch_fails", [False, True])
def test_research_refresh_does_not_consume_future_pending_scopes(monkeypatch, tmp_path, fetch_fails):
    manager = Mock()
    manager.settings = SimpleNamespace(
        disclosure_incremental=DisclosureIncrementalConfig(),
        tushare_point=10000,
        get_download_delay=lambda: 0,
    )
    manager.load_spec.return_value = {"source": {"schema_name": "stock/special/report_rc"}}
    state = tmp_path / f"{RESEARCH}.json"
    older = {"report_date": "20261116"}
    future = {"report_date": "20261202"}
    disclosure.write_pending(state, [future, older])
    fetched = []

    def fetch(_session, _settings, _api, fields, params, _delay):
        fetched.append(params["report_date"])
        if fetch_fails and params["report_date"] == "20261201":
            raise RuntimeError("request failed")
        return payload(fields, [])

    monkeypatch.setattr(disclosure, "fetch_page", fetch)
    if fetch_fails:
        with pytest.raises(RuntimeError, match="request failed"):
            disclosure.sync_incremental(manager, RESEARCH, AS_OF, tmp_path)
        manager.sync_table.assert_not_called()
        assert older in disclosure.previous_scopes(state, RESEARCH, [])
        assert future in disclosure.previous_scopes(state, RESEARCH, [])
    else:
        disclosure.sync_incremental(manager, RESEARCH, AS_OF, tmp_path)
        manager.sync_table.assert_called_once_with(RESEARCH)
        assert disclosure.previous_scopes(state, RESEARCH, []) == [future]
    assert set(fetched) == {older["report_date"]} | {
        scope["report_date"] for scope in disclosure.request_scopes(RESEARCH, AS_OF, [])
    }


def test_all_specs_have_a_daily_command_route_and_matching_source_columns():
    root = Path(__file__).resolve().parents[1]
    script = (root / "scripts/run_daily_market_jobs.sh").read_text()
    for table, pull in disclosure.PULLS.items():
        spec = yaml.safe_load((root / f"tushare_integration/schema/dwd/{table}.yaml").read_text())
        schema = yaml.safe_load(
            (root / f"tushare_integration/schema/{spec['source']['schema_name']}.yaml").read_text(),
        )
        fields = {column["name"] for column in schema["columns"]}
        if table == disclosure.FUND_TABLE:
            required = {"ann_date", "end_date"}
        elif pull.date_fields == ("period",):
            required = {"end_date"}
        else:
            required = set(pull.date_fields)
        if pull.report_types:
            required.add("report_type")
        assert required <= fields
        legacy = table not in {RESEARCH, *disclosure.EARNINGS_TABLES}
        assert (f"|$DWD_SYNC_IMAGE|{table}\"" in script) is legacy
        assert (table in script[script.index('case "$table"'):script.index("esac")]) is legacy


def test_documented_config_has_ten_distinct_funds_and_no_table_switch():
    doc = (Path(__file__).resolve().parents[1] / "docs/usage.md").read_text()
    example = "disclosure_incremental:\n" + doc.split("disclosure_incremental:\n", 1)[1].split("```", 1)[0]
    settings = yaml.safe_load(example)["disclosure_incremental"]
    assert "enabled_tables" not in settings
    config = DisclosureIncrementalConfig.model_validate(settings)
    assert len(set(config.fund_codes)) == 10


@pytest.mark.parametrize("mode", ["incremental", "full"])
def test_market_script_continues_after_disclosure_failure_and_keeps_full_commands(tmp_path, mode):
    root = Path(__file__).resolve().parents[1]
    fake_docker = tmp_path / "docker"
    fake_docker.write_text(
        """#!/usr/bin/env bash
case "$1" in
  run) printf '%s\n' "$*" >> "$DOCKER_TRACE"; echo container ;;
  wait)
    if [[ "$UPDATE_TYPE" == "incremental" && "$2" == "tushare-dwd-sync-stock-balance-sheet" ]]; then
      echo 20
    else
      echo 0
    fi ;;
esac
""",
    )
    fake_docker.chmod(0o755)
    config = tmp_path / "config.yaml"
    config.write_text("{}")
    trace = tmp_path / "docker.trace"
    result = subprocess.run(
        ["bash", str(root / "scripts/run_daily_market_jobs.sh")],
        env=os.environ | {
            "PROJECT_DIR": str(root),
            "JOBS_FILE": str(root / "jobs.yaml"),
            "CONFIG_FILE": str(config),
            "USE_SUDO": "0",
            "CONTINUE_ON_ERROR": "0",
            "LOG_DIR": str(tmp_path),
            "RUN_LOG": str(tmp_path / "market-jobs.log"),
            "LOCK_FILE": str(tmp_path / "jobs.lock"),
            "DOCKER_BIN": str(fake_docker),
            "DOCKER_TRACE": str(trace),
            "DINGTALK_WEBHOOK": "",
            "UPDATE_TYPE": mode,
        },
        capture_output=True, text=True, timeout=25,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    calls = trace.read_text()
    if mode == "incremental":
        assert "sync-disclosure dwd_stock_balance_sheet --as-of-date" in calls
        assert "sync-disclosure dwd_fund_portfolio" in calls
        assert "Weekday disclosure failed for dwd_stock_balance_sheet" in result.stdout
    else:
        assert "sync-disclosure" not in calls
        assert "run job fund/portfolio --update-type full" in calls
        assert "dwd sync dwd_fund_portfolio" in calls
    assert "dws sync dws_stock_factor_wide_v2" in calls
