from contextlib import nullcontext
from dataclasses import replace
from datetime import date, timedelta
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
    runner.settings = replace(runner.settings, financial_batch_size=batch_size)
    runner.client.earnings_market.side_effect = nullcontext
    runner.client.earnings_instruments.return_value = pd.DataFrame({
        "order_book_id": [*IDS, "200001.XSHE", "900001.XSHG", "510300.XSHG"], "type": ["CS"] * 5 + ["ETF"],
    })
    runner.client.earnings.return_value = None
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
