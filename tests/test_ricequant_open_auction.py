from datetime import date, timedelta
import json
from shutil import which
import subprocess
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pandas as pd
import pytest

from ricequant_integration.client import RqDataClient
from ricequant_integration.commands import _coverage_keys, _target_row_count
from ricequant_integration.quota import QuotaPaused, QuotaSnapshot
from ricequant_integration.runner import RiceQuantRunner
from ricequant_integration.schema import TABLE_SCHEMAS
from ricequant_integration.settings import DatabaseSettings, RiceQuantSettings
from ricequant_integration.specs import DATASET_SPECS, OPEN_AUCTION_FIELDS
from ricequant_integration.storage import PublishResult, RiceQuantStorage
from ricequant_integration.transform import METADATA, stock_open_auction_frame


NAME = "stock_open_auction"
SPEC = DATASET_SPECS[NAME]
DAY = date(2026, 12, 21)
IDS = ["000001.XSHE", "600000.XSHG"]


def sample(ids=IDS, day=DAY):
    index = pd.MultiIndex.from_product(
        [ids, [pd.Timestamp(f"{day} 09:25:02.825")]], names=["order_book_id", "datetime"]
    )
    frame = pd.DataFrame(0.0, index=index, columns=OPEN_AUCTION_FIELDS)
    frame["open"] = 12.34
    frame["a5_v"] = float("nan")
    return frame


def test_api_and_source_contract():
    sdk = Mock()
    sdk.get_open_auction_info.return_value = sample()
    raw = RqDataClient("", sdk).stock_open_auction(IDS, DAY)
    sdk.get_open_auction_info.assert_called_once_with(
        IDS, start_date=DAY, end_date=DAY, fields=None, market="cn"
    )
    frame = stock_open_auction_frame(raw, DAY, "one")
    assert len(OPEN_AUCTION_FIELDS) == 31
    assert list(frame) == ["trading_date", "order_book_id", "datetime", *OPEN_AUCTION_FIELDS, *METADATA]
    assert frame.loc[0, "datetime"] == pd.Timestamp("2026-12-21 01:25:02.825Z")
    assert frame.loc[0, "a5_v"] is None and frame.loc[0, "volume"] == 0
    assert frame.loc[0, "open"] == 12.34 and frame.loc[0, "_api_name"] == "get_open_auction_info"
    utc = raw.reset_index()
    utc["datetime"] = utc.datetime.dt.tz_localize("Asia/Shanghai").dt.tz_convert("UTC")
    assert frame._record_hash.equals(stock_open_auction_frame(utc, DAY, "two")._record_hash)
    assert _coverage_keys(NAME, DAY, None) == (str(DAY),)
    storage = Mock()
    storage.count_target_rows.return_value = 2
    assert _target_row_count(storage, NAME, DAY) == {"date": str(DAY), "status": "counted", "rows": 2}
    storage.count_target_rows.assert_called_once_with(SPEC, DAY)


@pytest.mark.parametrize("raw", [
    pd.DataFrame(), sample(day=DAY - timedelta(days=1)), sample([IDS[0], IDS[0]]),
    sample().reset_index().assign(datetime=pd.NaT), sample().reset_index().assign(order_book_id=None),
    sample().drop(columns="b5"), sample().assign(unknown=1), sample().assign(open="oops"),
    sample().assign(open=float("inf")),
    sample().assign(open=""), sample().reset_index().assign(datetime=pd.Timestamp(f"{DAY} 09:25:00.000001")),
])
def test_reject_bad_batches(raw):
    with pytest.raises(ValueError):
        stock_open_auction_frame(raw, DAY, "bad")


def make_runner(batch_size=1000):
    settings = RiceQuantSettings(DatabaseSettings("unused"), "", stock_daily_batch_size=batch_size)
    storage = MagicMock()
    storage.estimate_bytes.side_effect = lambda dataset, default: default
    storage.prepare_daily_stage.return_value = ("stage", False)
    storage.publish_daily_stage.side_effect = lambda *args, expected_rows: PublishResult(expected_rows, "hash")
    client = Mock()
    client.quota.return_value = QuotaSnapshot(0, 0)
    client.stock_open_auction.side_effect = sample
    runner = RiceQuantRunner(settings, client=client, storage=storage, today=DAY)
    runner._sync_calendar = Mock(side_effect=lambda lower, upper: list(pd.bdate_range(lower, upper).date))
    runner._sync_instruments = Mock(return_value=pd.DataFrame({
        "order_book_id": [*IDS, "200001.XSHE", "900001.XSHG", "920001.XBSE", "510300.XSHG"],
        "type": ["CS"] * 5 + ["ETF"],
    }))
    events = {}
    runner.state = Mock()
    runner.state.latest.side_effect = lambda name, key: events.get(key)

    def record(spec, key, status, **kwargs):
        events[key] = SimpleNamespace(status=status, **kwargs)

    runner.state.coverage_event.side_effect = record
    return runner, events


def test_bootstrap_config_and_mixed_daily_bounds(tmp_path):
    config = tmp_path / "ricequant.yaml"
    config.write_text('stock_open_auction_start_date: "2026-12-18"\n')
    runner, events = make_runner()
    runner.settings = RiceQuantSettings.load(config, require_token=False)
    runner.run("bootstrap", [NAME], end=DAY)
    runner._sync_calendar.assert_called_once_with(date(2026, 12, 18), DAY)
    assert "daily_progress" not in events
    runner.client.stock_open_auction.reset_mock()
    runner.state.latest_completed_end.return_value = None
    runner.client.stock_daily.return_value = pd.DataFrame()
    runner.storage.publish_daily_stage.side_effect = None
    runner.run("incremental", [NAME, "stock_daily"], end=DAY)
    runner.client.stock_open_auction.assert_not_called()
    assert runner.client.stock_daily.call_count > 2
    assert events["daily_progress"].cursor["scan_from"] == str(DAY)


def test_incremental_boundary_gaps_and_independent_history():
    runner, events = make_runner()
    fetch = runner.client.stock_open_auction
    first = DAY - timedelta(days=70)
    runner.run("incremental", [NAME], end=first)
    runner._sync_calendar.assert_called_once_with(first, first)
    fetch.assert_called_once_with(IDS, first)
    checkpoint = events["daily_progress"]
    runner.run("bootstrap", [NAME], start=DAY, end=DAY)
    assert events["daily_progress"] is checkpoint
    fetch.reset_mock()
    runner.run("incremental", [NAME], end=DAY)
    assert [call.args[1] for call in fetch.call_args_list] == list(pd.bdate_range(first, DAY).date)[1:-1]
    assert events[str(DAY)].row_count == 2 and events[str(DAY)].content_hash == "hash"
    fetch.reset_mock()
    missing = DAY - timedelta(days=3)
    del events[str(missing)]
    runner.run("incremental", [NAME], end=DAY)
    runner._sync_calendar.assert_called_with(DAY - timedelta(days=6), DAY)
    fetch.assert_called_once_with(IDS, missing)
    checkpoint = events["daily_progress"]
    runner.run("incremental", [NAME], start=DAY, end=DAY)
    fetch.assert_called_with(IDS, DAY)
    assert events["daily_progress"] is checkpoint


@pytest.mark.parametrize("changed", [False, True])
def test_resume_only_with_matching_universe(changed):
    runner, events = make_runner(1)
    fetch = runner.client.stock_open_auction
    fetch.side_effect = [sample(IDS[:1]), QuotaPaused("stop")]
    assert runner.run("incremental", [NAME], end=DAY).status == "quota_paused"
    assert events[str(DAY)].cursor["last_order_book_id"] == IDS[0]
    runner.storage.publish_daily_stage.assert_not_called()
    runner.storage.prepare_daily_stage.return_value = ("stage", True)
    fetch.reset_mock()
    fetch.side_effect = sample
    if changed:
        runner._sync_instruments.return_value.loc[0, "order_book_id"] = "000002.XSHE"
    runner.run("incremental", [NAME], end=DAY)
    assert fetch.call_count == (2 if changed else 1)
    assert runner.storage.discard_daily_stage.called == changed
    assert events[str(DAY)].status == "complete" and events[str(DAY)].row_count == 2


def test_empty_and_incomplete_source_protection(caplog):
    runner, events = make_runner()
    with pytest.raises(ValueError, match="partial-universe"):
        runner.run("incremental", [NAME], instruments=IDS[:1])
    with pytest.raises(ValueError, match="history starts"):
        runner.run("backfill", [NAME], start=date(2014, 12, 31))
    runner.client.stock_open_auction.side_effect = [pd.DataFrame(), sample(IDS[:1])]
    with pytest.raises(ValueError, match="empty open auction batch"):
        runner.run("incremental", [NAME])
    assert events[str(DAY)].cursor["last_order_book_id"] == ""
    runner.storage.publish_daily_stage.assert_not_called()
    runner.run("incremental", [NAME])
    assert events[str(DAY)].row_count == 1 and "missing=1" in caplog.text
    runner._sync_instruments.return_value = pd.DataFrame()
    with pytest.raises(ValueError, match="empty open auction stock universe"):
        runner.run("backfill", [NAME], start=DAY)
    assert runner.storage.publish_daily_stage.call_count == 1


def test_storage_rejects_unrequested_ids_and_incomplete_stage():
    client = Mock()
    storage = RiceQuantStorage(DatabaseSettings("unused"), client)
    with pytest.raises(ValueError, match="outside requested batch"):
        storage.replace_daily_stage_batch(SPEC, "stage", IDS[:1], stock_open_auction_frame(sample(), DAY, "one"))
    client.query.return_value.first_row = (0,)
    with pytest.raises(ValueError, match="expected 2"):
        storage.publish_daily_stage(SPEC, "stage", DAY, expected_rows=2)
    client.command.assert_not_called()


@pytest.mark.skipif(not which("clickhouse-local"), reason="requires clickhouse-local")
def test_clickhouse_daily_replacement(tmp_path):
    schema = TABLE_SCHEMAS[SPEC.table]
    frame = stock_open_auction_frame(sample(), DAY, "one")
    values = ",".join(
        f"('{DAY}', '{row.order_book_id}', '2026-12-21 09:25:02.825', {row.open}, 0, NULL, '{digest}')"
        for row, digest in zip(frame.itertuples(), frame._record_hash, strict=True)
    )
    publish = f"ALTER TABLE {SPEC.table} REPLACE PARTITION '{DAY}' FROM stage;"
    sql = f"""
        {schema.create_sql('default')};
        CREATE TABLE stage AS {SPEC.table};
        INSERT INTO stage (trading_date, order_book_id, datetime, open, volume, a5_v, _record_hash) VALUES {values};
        {publish}
        {publish}
        SELECT count() AS rows_total, uniqExact((trading_date, order_book_id)) AS keys_total,
               countIf(isNull(a5_v)) AS nulls, countIf(volume = 0) AS zeros,
               min(datetime) AS earliest, arraySort(groupArray(_record_hash)) AS hashes
        FROM {SPEC.table} FORMAT JSONEachRow;
    """
    result = subprocess.run(
        ["clickhouse-local", "--multiquery", "--max_threads", "2"], cwd=tmp_path,
        input=sql, text=True, capture_output=True, timeout=60,
    )
    assert result.returncode == 0, result.stderr
    row = json.loads(result.stdout)
    assert row["earliest"] == "2026-12-21 09:25:02.825"
    assert row["hashes"] == sorted(frame._record_hash)
    assert all(int(row[key]) == 2 for key in ("rows_total", "keys_total", "nulls", "zeros"))
