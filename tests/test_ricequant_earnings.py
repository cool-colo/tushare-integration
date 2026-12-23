import subprocess
from contextlib import nullcontext
from dataclasses import replace
from datetime import date, timedelta
from shutil import which
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest

from ricequant_integration.client import RqDataClient
from ricequant_integration.commands import _coverage_keys
from ricequant_integration.earnings_ingestion import earnings_frame
from ricequant_integration.earnings_sources import EARNINGS_FIELDS
from ricequant_integration.quota import QuotaPaused
from ricequant_integration.schema import TABLE_SCHEMAS
from ricequant_integration.settings import RiceQuantSettings
from ricequant_integration.specs import DATASET_SPECS
from ricequant_integration.storage import PublishResult, RiceQuantStorage
from tests.test_ricequant_open_auction import make_runner
from tushare_integration.dwd import DWDManager
from tushare_integration.quality import QualityManager


DAY = date(2026, 12, 20)
IDS = ["000001.XSHE", "600588.XSHG", "920006.BJSE"]
FORECAST = "stock_performance_forecast"
EXPRESS = "stock_current_performance"


def sample(dataset, code, day=DAY):
    row = dict.fromkeys(EARNINGS_FIELDS[dataset])
    row.update(info_date=pd.Timestamp(day), end_date=pd.Timestamp("2026-12-31"), order_book_id=code)
    if dataset == FORECAST:
        row.update(forecast_type="预亏", forecast_description="累计利润", forecast_np_floor=-1.25)
    else:
        row.update(operating_revenue=123.45, rice_create_tm=pd.Timestamp("2026-12-22 15:20:00"))
    return row


@pytest.mark.parametrize("dataset", EARNINGS_FIELDS)
def test_contract_and_asof_filter(dataset):
    rows = [sample(dataset, IDS[2]), sample(dataset, IDS[1], DAY - timedelta(days=4))]
    index = ["order_book_id", "end_date"] if dataset == EXPRESS else ["order_book_id"]
    raw = pd.DataFrame(rows + rows).set_index(index)
    frame = earnings_frame(dataset, raw, IDS, DAY, "batch")
    assert frame.order_book_id.tolist() == [IDS[2]]
    assert frame.info_date.iloc[0] == DAY
    assert frame._api_name.iloc[0] == dataset.removeprefix("stock_")
    assert frame._record_hash.tolist() == earnings_frame(dataset, raw, IDS, DAY, "retry")._record_hash.tolist()
    if dataset == EXPRESS:
        assert frame.rice_create_tm.iloc[0].isoformat() == "2026-12-22T15:20:00+08:00"
        assert frame.gross_profit.iloc[0] is None
    else:
        assert frame.rice_create_tm.iloc[0] is None and frame.forecast_np_floor.iloc[0] == -1.25
    spec = DATASET_SPECS[dataset]
    manager = DWDManager()
    source = manager.load_source_schema(f"ricequant/{dataset}")
    assert tuple(source["primary_key"]) == spec.primary_key
    assert [column["name"] for column in source["columns"]] == list(frame.columns[:-5])
    assert all(f"`{column}`" in TABLE_SCHEMAS[spec.table].columns_sql for column in frame)
    assert _coverage_keys(dataset, DAY, None) == (str(DAY),)
    rules = QualityManager().list_rules("dwd", f"dwd_{spec.table}")
    assert "row_count_nonzero" not in {rule.rule_id for rule in rules}
    assert any(rule.rule_id == "earnings_missing_calendar" and rule.severity == "WARN" for rule in rules)


def test_forecast_single_stock_and_conflicts():
    first = sample(FORECAST, IDS[0])
    del first["order_book_id"]
    second = dict(first, forecast_description="累计收入")
    frame = earnings_frame(FORECAST, pd.DataFrame([first, second]), IDS[:1], DAY, "batch")
    assert frame.order_book_id.tolist() == [IDS[0], IDS[0]]
    for change in ({"forecast_np_floor": 5}, {"info_date": "20261221"}, {"end_date": None},
                   {"forecast_description": None}, {"forecast_np_floor": float("inf")}):
        with pytest.raises(ValueError):
            earnings_frame(FORECAST, pd.DataFrame([first, first | change]), IDS[:1], DAY, "batch")
    with pytest.raises(ValueError):
        earnings_frame(FORECAST, pd.DataFrame([sample(FORECAST, IDS[1])]), IDS[:1], DAY, "batch")


def earnings_runner(batch_size=20):
    runner, events = make_runner()
    runner.settings = replace(runner.settings, earnings_batch_size=batch_size)
    runner.client.earnings_market.side_effect = nullcontext
    runner.client.earnings_instruments.return_value = pd.DataFrame({
        "order_book_id": [*IDS, "200001.XSHE", "900001.XSHG", "510300.XSHG"], "type": ["CS"] * 5 + ["ETF"],
        "listed_date": "2010-01-01", "de_listed_date": "0000-00-00",
    })
    runner.client.earnings.return_value = None
    runner.client.earnings_forecast.return_value = None
    runner.state.completed_slice_ranges.side_effect = lambda name: {
        key: (date.fromisoformat(key), date.fromisoformat(key)) for key, event in events.items()
        if event.status == "complete" and key[:1].isdigit()
    }
    runner.storage.prepare_partition_stage.return_value = ("history", False)
    runner.storage.publish_earnings_history.side_effect = lambda spec, stage, days, rows: {
        day: PublishResult(0, "hash") for day in days
    }
    runner.storage.publish_daily_stage.side_effect = lambda *args, **kwargs: PublishResult(kwargs["expected_rows"], "hash")
    return runner, events


def test_calendar_day_refresh_gap_and_history():
    runner, events = earnings_runner()
    first = DAY - timedelta(days=10)
    runner.run("incremental", [FORECAST], end=first)
    runner._sync_calendar.assert_called_once_with(first, first + timedelta(days=14))
    fetch = runner.client.earnings
    fetch.assert_called_once_with(FORECAST, IDS, first)
    assert events[str(first)].status == "complete" and events[str(first)].row_count == 0
    checkpoint = events["daily_progress"]
    runner.run("bootstrap", [FORECAST], start=first, end=first)
    assert fetch.call_count == 1
    runner.client.earnings_forecast.assert_not_called()
    runner.run("backfill", [FORECAST], start=DAY, end=DAY)
    assert events["daily_progress"] is checkpoint
    fetch.reset_mock()
    runner.run("incremental", [FORECAST], end=DAY)
    assert [call.args[-1] for call in fetch.call_args_list] == list(pd.date_range(first + timedelta(days=1), DAY).date)
    fetch.reset_mock()
    runner.run("incremental", [FORECAST], end=DAY)
    assert fetch.call_count == 7
    with pytest.raises(ValueError, match="partial-universe"):
        runner.run("incremental", [FORECAST], instruments=IDS[:1])
    with pytest.raises(ValueError, match="range"):
        runner.run("bootstrap", [FORECAST], start=date(2014, 12, 31))


@pytest.mark.parametrize("dataset", EARNINGS_FIELDS)
def test_bjse_missing_warns_but_allows_publication(dataset, caplog):
    runner, events = earnings_runner()
    runner.client.earnings_instruments.return_value = pd.DataFrame({"order_book_id": IDS[:2]})
    runner.run("incremental", [dataset], end=DAY)
    runner.client.earnings.assert_called_once_with(dataset, IDS[:2], DAY)
    runner.storage.publish_daily_stage.assert_called_once()
    assert events[str(DAY)].status == "complete"
    assert "missing BJSE" in caplog.text


@pytest.mark.parametrize("dataset", EARNINGS_FIELDS)
@pytest.mark.parametrize("removed", [[0], [1], [0, 1], [0, 1, 2]])
def test_missing_mainland_market_blocks_before_staging(dataset, removed):
    runner, _ = earnings_runner()
    instruments = runner.client.earnings_instruments
    instruments.return_value = instruments.return_value.drop(index=removed)
    with pytest.raises(ValueError, match="incomplete earnings universe"):
        runner.run("incremental", [dataset], end=DAY)
    runner.client.earnings.assert_not_called()
    runner.storage.prepare_daily_stage.assert_not_called()
    runner.storage.publish_daily_stage.assert_not_called()


@pytest.mark.parametrize("changed", [True, False])
def test_resume_across_days_requires_same_universe(changed):
    runner, events = earnings_runner(1)
    fetch = runner.client.earnings
    fetch.side_effect = [pd.DataFrame([sample(EXPRESS, IDS[0])]), QuotaPaused("pause")]
    assert runner.run("incremental", [EXPRESS], end=DAY).status == "quota_paused"
    assert events[str(DAY)].row_count == 1
    runner.storage.publish_daily_stage.assert_not_called()
    if changed:
        runner.client.earnings_instruments.return_value.loc[0, "order_book_id"] = "000002.XSHE"
    runner.storage.prepare_daily_stage.side_effect = [("stage", True)] + [("stage", False)] * 2
    fetch.reset_mock()
    fetch.side_effect = None
    runner.run("incremental", [EXPRESS], end=DAY + timedelta(days=1))
    assert fetch.call_count == (6 if changed else 5)
    assert events[str(DAY)].row_count == (0 if changed else 1)
    assert runner.storage.discard_daily_stage.called == changed


def test_empty_refresh_never_erases_announcements():
    runner, _ = earnings_runner()
    client = Mock()
    client.query.side_effect = [SimpleNamespace(first_row=(count,)) for count in (0, 0, 0, 0, 1)]
    storage = RiceQuantStorage(runner.settings.database, client=client)
    with pytest.raises(ValueError, match="erase"):
        storage.publish_daily_stage(DATASET_SPECS[EXPRESS], "stage", DAY, allow_empty=True, expected_rows=0)
    client.command.assert_not_called()


def test_bjse_setting_restored_even_on_failure():
    module = Mock()
    module.client.bjse_enabled.return_value = False
    client = RqDataClient("unused", module)
    with pytest.raises(RuntimeError), client.earnings_market():
        client.earnings_instruments(DAY)
        client.earnings(FORECAST, IDS, DAY)
        raise RuntimeError("stop")
    assert [call.kwargs["enable_bjse"] for call in module.client.reset.call_args_list] == [True, False]
    module.all_instruments.assert_called_once_with(type="CS", date=DAY, market="cn")
    module.performance_forecast.assert_called_once_with(IDS, info_date=DAY, market="cn")
    client.earnings_forecast(IDS, DAY)
    module.performance_forecast.assert_called_with(IDS, end_date="20261220", market="cn")


def staged(runner):
    return pd.concat([call.args[1] for call in runner.storage.insert_frame.call_args_list], ignore_index=True)


def test_forecast_history_periods_and_active_dates():
    runner, events = earnings_runner()
    first = date(2025, 12, 31)
    second = date(2026, 1, 1)
    last = date(2026, 1, 3)
    stocks = runner.client.earnings_instruments.return_value
    stocks.loc[2, "de_listed_date"] = str(second)
    events[str(second)] = SimpleNamespace(status="complete")

    def forecast(batch, period):
        if period == first:
            return pd.DataFrame([sample(FORECAST, code, day) | {"end_date": period}
                                 for code in batch for day in (first, second, last)])
        if period == date(2026, 12, 31):
            return pd.DataFrame([sample(FORECAST, IDS[0], last),
                                 sample(FORECAST, IDS[0], last) | {"forecast_description": "收入"}])

    runner.client.earnings_forecast.side_effect = forecast
    runner.run("bootstrap", [FORECAST], start=first, end=last)
    runner.client.earnings_instruments.assert_called_once_with(None)
    calls = runner.client.earnings_forecast.call_args_list
    assert len(calls) == len({call.args[1] for call in calls}) == 9
    assert calls[0].args == (IDS, date(2024, 12, 31))
    assert calls[-1].args == (IDS[:2], date(2026, 12, 31))
    frame = staged(runner)
    assert frame.info_date.value_counts().to_dict() == {first: 3, last: 4}
    assert frame.loc[frame.order_book_id == IDS[2], "info_date"].tolist() == [first]
    assert runner.storage.publish_earnings_history.call_args.args[2:] == ([first, date(2026, 1, 2), last], 7)
    assert "daily_progress" not in events


def test_express_history_revision_resume_and_delisting():
    runner, events = earnings_runner()
    first, revised, last = date(2025, 2, 28), date(2025, 4, 15), date(2025, 4, 30)
    runner.client.earnings_instruments.return_value.loc[2, "de_listed_date"] = "2025-04-15"
    original = sample(EXPRESS, IDS[0], first) | {"end_date": date(2024, 12, 31), "np_parent_owners": 10058000}
    revision = original | {"info_date": revised, "np_parent_owners": 9494000}
    fetch = runner.client.earnings
    fetch.side_effect = [pd.DataFrame([original, revision]), QuotaPaused("pause")]
    assert runner.run("bootstrap", [EXPRESS], start=first, end=last).status == "quota_paused"
    runner.storage.publish_earnings_history.assert_not_called()
    runner.state.coverage_events.assert_not_called()
    assert events["earnings_history"].row_count == 1
    runner.storage.prepare_partition_stage.return_value = ("history", True)
    runner.storage.stage_count.return_value = 1
    fetch.side_effect = [pd.DataFrame([original])]
    runner.run("bootstrap", [EXPRESS], start=first, end=last)
    assert [call.args for call in fetch.call_args_list] == [
        (EXPRESS, IDS[:2], last), (EXPRESS, [IDS[2], IDS[0]], date(2025, 4, 14)),
        (EXPRESS, [IDS[2], IDS[0]], date(2025, 4, 14)),
    ]
    assert staged(runner).np_parent_owners.tolist() == [9494000, 10058000]
    assert runner.storage.publish_earnings_history.call_args.args[-1] == 2
    assert "daily_progress" not in events


def test_forecast_pause_and_backfill_refresh():
    runner, events = earnings_runner(2)
    events[str(DAY)] = SimpleNamespace(status="complete")
    fetch = runner.client.earnings_forecast
    fetch.side_effect = [None, QuotaPaused("pause")]
    assert runner.run("backfill", [FORECAST], start=DAY, end=DAY).status == "quota_paused"
    fetch.side_effect = None
    runner.storage.prepare_partition_stage.return_value = ("history", True)
    runner.storage.stage_count.return_value = 0
    runner.run("backfill", [FORECAST], start=DAY, end=DAY)
    assert fetch.call_count == 11
    assert fetch.call_args_list[1] == fetch.call_args_list[2]
    runner.storage.publish_earnings_history.assert_called_once()


def test_earnings_batch_size_independent(tmp_path):
    config = tmp_path / "ricequant.yaml"
    config.write_text("financial_batch_size: 13\n")
    assert RiceQuantSettings.load(config, require_token=False).earnings_batch_size == 1000
    config.write_text("earnings_batch_size: 300\n")
    settings = RiceQuantSettings.load(config, require_token=False)
    assert (settings.earnings_batch_size, settings.financial_batch_size) == (300, 20)


@pytest.mark.parametrize("change", ["universe", "rows", "invalid"])
def test_history_discards_invalid_staging(change):
    runner, events = earnings_runner()
    fetch = runner.client.earnings_forecast
    if change == "invalid":
        runner.storage.publish_earnings_history.side_effect = ValueError("erase")
        with pytest.raises(ValueError, match="erase"):
            runner.run("bootstrap", [FORECAST], start=DAY, end=DAY)
        assert events["earnings_history"].status == "failed"
        runner.storage.publish_earnings_history.side_effect = None
        runner.storage.publish_earnings_history.return_value = {DAY: PublishResult(0, "hash")}
    else:
        fetch.side_effect = [None, QuotaPaused("pause")]
        assert runner.run("bootstrap", [FORECAST], start=DAY, end=DAY).status == "quota_paused"
        fetch.side_effect = None
    if change == "universe":
        runner.client.earnings_instruments.return_value.loc[0, "order_book_id"] = "000002.XSHE"
    runner.storage.prepare_partition_stage.side_effect = [("history", True), ("history", False)]
    runner.storage.stage_count.return_value = int(change == "rows")
    fetch.reset_mock()
    runner.run("bootstrap", [FORECAST], start=DAY, end=DAY)
    assert fetch.call_count == 5
    assert runner.storage.discard_partition_stage.call_count == 2


def test_history_split_inserts_and_empty_day_coverage():
    runner, _ = earnings_runner()
    first = date(2026, 1, 1)
    days = pd.date_range(first, periods=102).date
    frame = pd.DataFrame([sample(FORECAST, IDS[0], day) for day in days[:-1]])
    runner.client.earnings_forecast.side_effect = [None] * 4 + [frame]
    runner.storage.publish_earnings_history.side_effect = None
    runner.storage.publish_earnings_history.return_value = {
        day: PublishResult(int(day != days[-1]), "hash") for day in days
    }
    runner.run("bootstrap", [FORECAST], start=first, end=days[-1])
    assert [len(call.args[1]) for call in runner.storage.insert_frame.call_args_list] == [100, 1]
    events = runner.state.coverage_events.call_args.args[1]
    assert [event["row_count"] for event in events[:-1]] == [1] * 101 + [0]
    assert all(event["status"] == "complete" for event in events)


@pytest.mark.parametrize("dataset", [FORECAST, EXPRESS])
def test_history_rejects_incomplete_market_or_wrong_dates(dataset):
    runner, _ = earnings_runner()
    stocks = runner.client.earnings_instruments.return_value
    stocks.loc[0, "listed_date"] = str(DAY)
    with pytest.raises(ValueError, match="missing XSHE"):
        runner.run("backfill", [dataset], start=DAY - timedelta(days=1), end=DAY)
    runner.storage.prepare_partition_stage.assert_not_called()
    response = pd.DataFrame([sample(dataset, IDS[0], DAY + timedelta(days=1))])
    runner.client.earnings_forecast.return_value = response
    runner.client.earnings.return_value = response
    with pytest.raises(ValueError, match="end_date|future"):
        runner.run("backfill", [dataset], start=DAY, end=DAY)
    runner.storage.publish_earnings_history.assert_not_called()


def test_history_preflight_protects_existing_nonempty_day():
    runner, _ = earnings_runner()
    client = Mock()
    client.query.side_effect = [SimpleNamespace(first_row=(0,)), SimpleNamespace(first_row=(0,)),
                                SimpleNamespace(result_rows=[(DAY, 1, "hash")]),
                                SimpleNamespace(result_rows=[(DAY + timedelta(days=1),)])]
    storage = RiceQuantStorage(runner.settings.database, client=client)
    with pytest.raises(ValueError, match="erase"):
        storage.publish_earnings_history(DATASET_SPECS[EXPRESS], "stage", [DAY, DAY + timedelta(days=1)], 1)
    client.command.assert_not_called()


@pytest.mark.skipif(not which("clickhouse-local"), reason="requires clickhouse-local")
def test_history_clickhouse_replacement(tmp_path):
    runner, _ = earnings_runner()
    spec = DATASET_SPECS[EXPRESS]
    client = Mock()
    storage = RiceQuantStorage(replace(runner.settings.database, database="default"), client=client)
    days = [DAY - timedelta(days=offset) for offset in (2, 1, 0)]
    client.query.side_effect = [SimpleNamespace(first_row=(0,)), SimpleNamespace(first_row=(0,)),
                                SimpleNamespace(result_rows=[(day, 1, "hash") for day in days[::2]]),
                                SimpleNamespace(result_rows=[])]
    results = storage.publish_earnings_history(spec, "stage", days, 2)
    assert results[days[1]].row_count == 0
    sql = [TABLE_SCHEMAS[spec.table].create_sql("default"), f"CREATE TABLE stage AS {spec.table}",
           f"INSERT INTO stage (info_date, order_book_id) VALUES ('{days[0]}','one'), ('{DAY}','two')"]
    sql.extend(call.args[0] for call in client.query.call_args_list)
    sql.extend([call.args[0] for call in client.command.call_args_list] * 2)
    sql.append(f"SELECT count(), uniqExact(info_date) FROM {spec.table}")
    result = subprocess.run(["clickhouse-local", "--multiquery", "--max_threads", "2"], cwd=tmp_path,
                            input=";\n".join(sql), text=True, capture_output=True, timeout=60)
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines()[-1] == "2\t2"
