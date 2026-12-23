from datetime import date
import shutil
import subprocess

import pytest

from tests.test_v2_array_dwd import ddl, insert
from tushare_integration.dwd import DWD_CALENDAR_TABLE, DWDManager, FAR_FUTURE_TS_SQL
from tushare_integration.storage import build_raw_schema


@pytest.fixture
def manager():
    dwd = DWDManager()
    dwd.settings.database.db_name = "default"
    return dwd


def execute(manager, statements):
    if not shutil.which("clickhouse-local"):
        pytest.skip("clickhouse-local is required")
    schema = manager.build_schema(manager.load_spec(DWD_CALENDAR_TABLE))
    result = subprocess.run(
        ["clickhouse-local", "--multiquery", "--max_threads", "2"],
        input="\n".join([ddl(DWD_CALENDAR_TABLE, schema), *statements]),
        text=True, capture_output=True, timeout=60,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout.splitlines()


def calendar_row(day, is_open, exchange="SSE", sys_to="9999-12-31 00:00:00"):
    return insert(DWD_CALENDAR_TABLE, exchange=exchange, event_date=f"2026-12-{day}", is_open=is_open, sys_to=sys_to)


def test_sse_coverage_requires_a_later_current_open_day(manager):
    target = date(2026, 12, 18)
    friday = calendar_row(18, 1)
    weekend = [calendar_row(19, 0), calendar_row(20, 0)]
    monday = calendar_row(21, 1)
    expired = calendar_row(19, 1, sys_to="2026-12-17 08:00:00")
    cases = [
        ("empty", [], False),
        ("missing_target", [monday], False),
        ("ends_on_target", [friday], False),
        ("closed_tail", [friday, *weekend], False),
        ("expired_open", [friday, *weekend, expired], False),
        ("other_exchange", [friday, *weekend, calendar_row(21, 1, "SZSE")], False),
        ("null", [friday, calendar_row(19, None), calendar_row(20, 0), monday], False),
        ("invalid_flag", [friday, calendar_row(19, 2), calendar_row(20, 0), monday], False),
        ("duplicate", [friday, *weekend, monday, monday], False),
        ("gap", [friday, monday], False),
        ("weekend", [friday, *weekend, monday, expired], True),
        ("closed_target", [calendar_row(18, 0), *weekend, monday], True),
    ]
    statements = []
    expected = []
    for name, rows, valid in cases:
        statements.extend([f"TRUNCATE TABLE {DWD_CALENDAR_TABLE};", *rows])
        query = manager._calendar_coverage_sql(DWD_CALENDAR_TABLE, target)
        statements.append(f"SELECT '{name}', count() FROM ({query});")
        expected.append(f"{name}\t{int(valid)}")
    assert execute(manager, statements) == expected


def test_special_builders_use_only_current_dwd_calendar(manager):
    assert manager.get_required_source_tables(manager.load_spec(DWD_CALENDAR_TABLE)) == ["trade_cal_raw"]
    for table in ("dwd_security_master", "dwd_sw_industry_member", "dwd_ci_industry_member"):
        required = manager.get_required_source_tables(manager.load_spec(table))
        assert DWD_CALENDAR_TABLE in required and "trade_cal" not in required
        sql = manager.render_sync_sql(table)
        assert "FROM default.dwd_trade_calendar" in sql and "FROM default.trade_cal" not in sql
        assert f"sys_to = {FAR_FUTURE_TS_SQL}" in sql


def test_strict_and_inclusive_dates_ignore_revised_open_day(manager):
    spec = manager.load_spec("dwd_ci_industry_member")
    source = spec["source"]["table_name"]
    raw_schema = build_raw_schema(manager.load_source_schema(spec["source"]["schema_name"]))
    statements = [
        calendar_row(21, 1), calendar_row(22, 0), calendar_row(23, 1),
        calendar_row(22, 1, sys_to="2026-12-18 08:00:00"), calendar_row(22, 1, "SZSE"),
        ddl(source, raw_schema),
        insert(source, ts_code="000001.SZ", l3_code="CI", in_date="2026-12-21", is_new="Y"),
        insert(source, ts_code="000002.SZ", l3_code="CI", in_date="2026-12-22", is_new="Y"),
        ddl("members", manager.build_schema(spec)),
        manager.render_sync_sql(spec["name"], "members") + ";",
        ddl("strict_members", manager.build_schema(spec)),
        manager._render_business_interval_sync_sql(spec | {"available_offset": "next"}, "strict_members") + ";",
        "SELECT in_date, strict_members.available_date, members.available_date FROM strict_members "
        "INNER JOIN members USING (in_date) ORDER BY in_date;",
    ]
    assert execute(manager, statements) == [
        "2026-12-21\t2026-12-23\t2026-12-21",
        "2026-12-22\t2026-12-23\t2026-12-23",
    ]
