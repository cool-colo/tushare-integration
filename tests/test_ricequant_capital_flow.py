from datetime import date
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest

from ricequant_integration.client import RqDataClient
from ricequant_integration.quota import QuotaPaused, QuotaSnapshot
from ricequant_integration.runner import RiceQuantRunner
from ricequant_integration.settings import DatabaseSettings, RiceQuantSettings
from ricequant_integration.specs import DATASET_SPECS
from ricequant_integration.storage import PublishResult, RiceQuantStorage
from ricequant_integration.transform import stock_capital_flow_minute_frame


DATASET = "stock_capital_flow_minute"
DAY = date(2015, 1, 5)
STOCKS = ["000001.XSHE", "600000.XSHG"]


def source_frame(ids, day, buy=100):
    index = pd.MultiIndex.from_product(
        [ids, [pd.Timestamp(day) + pd.Timedelta(hours=9, minutes=31)]],
        names=["order_book_id", "datetime"],
    )
    return pd.DataFrame(
        {"buy_volume": buy, "sell_volume": 0, "buy_value": 1234.25, "sell_value": None},
        index=index,
    )


def test_capital_flow_source_contract():
    module = Mock()
    module.get_capital_flow.return_value = source_frame(STOCKS, DAY)
    client = RqDataClient("token", module=module)
    raw = client.stock_capital_flow_minute(STOCKS, DAY)
    module.get_capital_flow.assert_called_once_with(
        STOCKS, start_date=DAY, end_date=DAY, frequency="1m", market="cn"
    )
    frame = stock_capital_flow_minute_frame(raw, DAY, "first")
    assert frame["order_book_id"].tolist() == STOCKS
    assert frame["trading_date"].tolist() == [DAY, DAY]
    assert frame["datetime"].iloc[0].isoformat() == "2015-01-05T09:31:00+08:00"
    assert frame["buy_value"].tolist() == [1234.25, 1234.25]
    assert frame["buy_volume"].tolist() == [100, 100]
    assert frame["sell_volume"].tolist() == [0, 0]
    assert frame["sell_value"].isna().all()
    assert frame["_api_name"].tolist() == ["get_capital_flow", "get_capital_flow"]
    assert frame["_record_hash"].equals(
        stock_capital_flow_minute_frame(raw, DAY, "reload")["_record_hash"]
    )


def test_capital_flow_rejects_invalid_responses_before_writing():
    raw = source_frame(STOCKS, DAY)
    with pytest.raises(ValueError, match="lacks columns"):
        stock_capital_flow_minute_frame(raw.drop(columns="buy_value"), DAY, "bad")
    with pytest.raises(ValueError, match="invalid timestamps"):
        stock_capital_flow_minute_frame(raw, date(2015, 1, 6), "bad")
    with pytest.raises(ValueError, match="invalid timestamps"):
        stock_capital_flow_minute_frame(
            raw.reset_index().assign(datetime=[pd.NaT, raw.index[1][1]]), DAY, "bad"
        )
    with pytest.raises(ValueError, match="missing order_book_id"):
        stock_capital_flow_minute_frame(
            raw.reset_index().assign(order_book_id=["", STOCKS[1]]), DAY, "bad"
        )

    ch = Mock()
    storage = RiceQuantStorage(DatabaseSettings(host="localhost"), client=ch)
    duplicate = stock_capital_flow_minute_frame(pd.concat([raw, raw]), DAY, "bad")
    with pytest.raises(ValueError, match="duplicate primary key"):
        storage.replace_daily_stage_batch(
            DATASET_SPECS[DATASET], "stage", STOCKS, duplicate
        )
    ch.command.assert_not_called()
    ch.insert_df.assert_not_called()


@pytest.fixture
def runner_fixture(monkeypatch):
    client = Mock()
    client.quota.return_value = QuotaSnapshot(0, 0)
    client.stock_capital_flow_minute.side_effect = source_frame
    storage = Mock()
    storage.estimate_bytes.side_effect = lambda _dataset, default: default
    storage.prepare_daily_stage.return_value = ("stage", False)
    storage.publish_capital_flow_stage.return_value = PublishResult(2, "data-hash")
    runner = RiceQuantRunner(
        RiceQuantSettings(
            DatabaseSettings(host="localhost"),
            "",
            stock_capital_flow_minute_batch_size=1,
        ),
        storage=storage,
        client=client,
        today=date(2015, 1, 7),
    )
    monkeypatch.setattr(
        runner,
        "_sync_instruments",
        lambda _day: pd.DataFrame({"order_book_id": STOCKS}),
    )
    events = {}
    runner.state = SimpleNamespace(
        latest=lambda _dataset, key: events.get(key),
        coverage_event=lambda _spec, key, status, **values: events.update(
            {key: SimpleNamespace(status=status, **deepcopy(values))}
        ),
        coverage_records=lambda _dataset, prefix: [dict(slice_key=key, **deepcopy(value.__dict__))
            for key,value in events.items() if key.startswith(prefix)],
    )
    return runner, client, storage, events


def test_capital_flow_is_opt_in_and_resumes_before_publishing(runner_fixture):
    runner, client, storage, events = runner_fixture
    assert DATASET not in runner._resolve_datasets(None)
    assert runner._resolve_datasets([DATASET]) == [
        "trading_calendar",
        "instruments",
        DATASET,
    ]
    assert runner._dataset_history_start(DATASET) == date(2015, 1, 1)
    assert DATASET_SPECS[DATASET].mutable_days == 3
    with pytest.raises(ValueError, match="partial-universe"):
        runner.run("bootstrap", datasets=[DATASET], instruments=STOCKS[:1])

    enough = QuotaSnapshot(1024**3, 0)
    low = QuotaSnapshot(1024**3, 900 * 1024**2)
    client.quota.side_effect = [enough, enough, low]
    period = [DAY, date(2015, 1, 6)]
    with pytest.raises(QuotaPaused):
        runner._sync_stock_bars(DATASET, "bootstrap", period, DAY, DAY)
    event = events[str(DAY)]
    assert event.status == "quota_paused"
    assert event.row_count == 1
    assert event.cursor["last_order_book_id"] == STOCKS[0]
    storage.publish_capital_flow_stage.assert_not_called()

    storage.prepare_daily_stage.return_value = ("stage", True)
    client.quota.side_effect = None
    runner._sync_stock_bars(DATASET, "bootstrap", period, DAY, DAY)
    assert [call.args for call in client.stock_capital_flow_minute.call_args_list] == [
        ([identifier], DAY) for identifier in STOCKS
    ]
    assert storage.record_quota_observation.call_count == 2
    storage.publish_capital_flow_stage.assert_called_once()
    event = events[str(DAY)]
    assert event.status == "complete"
    assert event.mutable_until == date(2015, 1, 8)
    assert set(events) == {str(DAY)}
    runner._sync_stock_bars(DATASET, "bootstrap", period, DAY, DAY)
    assert client.stock_capital_flow_minute.call_count == 2


def test_capital_flow_empty_day_does_not_replace_published_data(runner_fixture):
    runner, client, storage, events = runner_fixture
    client.stock_capital_flow_minute.side_effect = [None, pd.DataFrame()]
    with pytest.raises(ValueError, match="returned no minute capital flow"):
        runner._sync_stock_bars(DATASET, "backfill", [DAY], DAY, DAY)
    storage.publish_capital_flow_stage.assert_not_called()
    storage.discard_daily_stage.assert_called_once_with(DATASET_SPECS[DATASET], DAY)
    assert events[str(DAY)].status != "complete"

    client.stock_capital_flow_minute.side_effect = source_frame
    runner._sync_stock_bars(DATASET, "backfill", [DAY], DAY, DAY)
    storage.publish_capital_flow_stage.assert_called_once()
    assert events[str(DAY)].status == "complete"


def test_capital_flow_restarts_a_stage_when_the_universe_changes(
    runner_fixture, monkeypatch
):
    runner, client, storage, events = runner_fixture
    enough = QuotaSnapshot(1024**3, 0)
    low = QuotaSnapshot(1024**3, 900 * 1024**2)
    client.quota.side_effect = [enough, enough, low]
    with pytest.raises(QuotaPaused):
        runner._sync_stock_bars(DATASET, "bootstrap", [DAY], DAY, DAY)
    previous_hash = events[str(DAY)].cursor["universe_hash"]

    revised_stocks = ["000002.XSHE", STOCKS[1]]
    monkeypatch.setattr(
        runner,
        "_sync_instruments",
        lambda _day: pd.DataFrame({"order_book_id": revised_stocks}),
    )
    storage.prepare_daily_stage.side_effect = [
        ("old_stage", True),
        ("new_stage", False),
    ]
    client.quota.side_effect = None
    runner._sync_stock_bars(DATASET, "bootstrap", [DAY], DAY, DAY)
    assert storage.discard_daily_stage.call_count == 2  # changed universe, then committed stage cleanup
    assert storage.discard_daily_stage.call_args_list[0].args == (DATASET_SPECS[DATASET], DAY)
    assert [call.args for call in client.stock_capital_flow_minute.call_args_list] == [
        ([identifier], DAY) for identifier in [STOCKS[0], *revised_stocks]
    ]
    assert events[str(DAY)].cursor["universe_hash"] != previous_hash
    storage.publish_capital_flow_stage.assert_called_once_with(
        DATASET_SPECS[DATASET], "new_stage", DAY, revised_stocks
    )


def test_capital_flow_incremental_rechecks_the_mutable_window(runner_fixture):
    runner, client, storage, _events = runner_fixture
    dates = [date(2015, 1, value) for value in (5, 6, 7, 8, 9)]
    runner.state.latest_completed_end = lambda _dataset, _prefix: dates[-2]
    runner._sync_stock_bars(DATASET, "incremental", dates, None, None)
    assert [call.args for call in client.stock_capital_flow_minute.call_args_list] == [
        ([identifier], day) for day in dates[1:] for identifier in STOCKS
    ]
    assert storage.publish_capital_flow_stage.call_count == 4


def test_capital_flow_resumes_publication_after_the_last_batch(runner_fixture):
    runner, client, storage, events = runner_fixture
    storage.publish_capital_flow_stage.side_effect = RuntimeError("publish interrupted")
    with pytest.raises(RuntimeError, match="publish interrupted"):
        runner._sync_stock_bars(DATASET, "bootstrap", [DAY], DAY, DAY)
    assert events[str(DAY)].status == "partial"
    assert events[str(DAY)].row_count == 2

    storage.publish_capital_flow_stage.side_effect = None
    storage.prepare_daily_stage.return_value = ("stage", True)
    runner._sync_stock_bars(DATASET, "bootstrap", [DAY], DAY, DAY)
    assert client.stock_capital_flow_minute.call_count == 2
    assert events[str(DAY)].status == "complete"
