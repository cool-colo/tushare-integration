from copy import deepcopy
from dataclasses import replace
from datetime import date
from types import SimpleNamespace
from unittest.mock import Mock
import json

import numpy as np
import pandas as pd
import pytest

from ricequant_integration.client import RqDataClient
from ricequant_integration.commands import build_parser
from ricequant_integration.factor_catalog import (
    FACTOR_TABLE, FACTOR_DATASET, FACTOR_KEYS, FACTOR_COLUMNS, FACTOR_PARTITION,
    FACTOR_GROUPS, PHASE1_FACTORS, catalog_records, select_factors,
)
from ricequant_integration.factor_coverage import factor_coverage
from ricequant_integration.factor_ingestion import factor_frame, frame_statistics, sync_factor_daily, factor_prefix, scope_hash
from ricequant_integration.factor_storage import FactorStorage, VALUE_DIGEST
from ricequant_integration.quota import QuotaPaused, QuotaSnapshot
from ricequant_integration.runner import RiceQuantRunner
from ricequant_integration.schema import TABLE_SCHEMAS
from ricequant_integration.settings import DatabaseSettings, RiceQuantSettings

DAYS = [date(2015, 1, 5), date(2015, 1, 6)]
IDS = ["000001.XSHE", "600000.XSHG"]


def raw(ids=IDS, names=("pe_ratio_ttm",), days=DAYS, value=1.25):
    index = pd.MultiIndex.from_product([ids, pd.to_datetime(days)], names=["order_book_id", "date"])
    return pd.DataFrame({name: value for name in names}, index=index)


def test_catalog_schema_and_source_adapter(monkeypatch):
    assert len(PHASE1_FACTORS) == len(set(PHASE1_FACTORS)) == 71
    assert [len(v) for v in FACTOR_GROUPS.values()] == [41, 6, 10, 14]
    assert {r["factor_name"] for r in catalog_records()} == set(PHASE1_FACTORS)
    assert all(r["unit_status"] == "unverified" for r in catalog_records() if r["factor_type"] == "other")
    ddl = TABLE_SCHEMAS[FACTOR_TABLE].create_sql("test")
    assert FACTOR_PARTITION in ddl and "_record_hash" not in ddl
    assert "publication" not in ddl and "version" not in ddl
    api = Mock()
    adapter = Mock(return_value=pd.DataFrame())
    monkeypatch.setattr("ricequant_integration.factor_response.native_factor_frame", adapter)
    RqDataClient("token", api).stock_factor_daily(IDS, ("pe_ratio_ttm",), DAYS[0], DAYS[1])
    adapter.assert_called_once_with(api, IDS, ("pe_ratio_ttm",), DAYS[0], DAYS[1])
    api.get_factor.assert_not_called()
    args = build_parser().parse_args(["backfill", "--dataset", FACTOR_DATASET,
                                    "--factor", "pe_ratio_ttm", "--factor", "return_on_equity"])
    assert args.factors == ["pe_ratio_ttm", "return_on_equity"]
    with pytest.raises(ValueError): select_factors(["not-a-factor"])
    with pytest.raises(ValueError): select_factors(["pe_ratio_ttm"] * 2)


@pytest.mark.parametrize("value", [0., 1.25, None, np.nan, np.inf, -np.inf])
def test_native_values(value, caplog):
    frame = factor_frame(raw(value=value), ("pe_ratio_ttm",), IDS, *DAYS, DAYS, "batch")
    assert len(frame) == 4 and not frame.duplicated(list(FACTOR_KEYS)).any()
    if pd.isna(value): assert frame.factor_value.isna().all()
    else: assert (frame.factor_value == value).all()
    if value in (np.inf, -np.inf): assert "source_infinity_preserved" in caplog.text


def test_invalid_shapes_scopes_and_conflicts():
    args = (("pe_ratio_ttm",), IDS, *DAYS, DAYS, "batch")
    with pytest.raises(ValueError, match="columns"):
        factor_frame(raw().rename(columns={"pe_ratio_ttm": "other"}), *args)
    with pytest.raises(ValueError, match="scope"):
        factor_frame(raw(ids=["000002.XSHE"]), *args)
    with pytest.raises(ValueError, match="scope"):
        factor_frame(raw(days=[date(2015, 1, 7)]), *args)
    assert factor_frame(None, *args).empty
    assert factor_frame(pd.DataFrame(), *args).empty
    assert len(factor_frame(pd.concat([raw(), raw()]), *args)) == 4
    with pytest.raises(ValueError, match="conflicting"):
        factor_frame(pd.concat([raw(), raw(value=np.nan)]), *args)


class MemoryState:
    def __init__(self): self.events = {}; self.fail_complete = False
    def latest(self, dataset, key):
        event = self.events.get(key)
        return SimpleNamespace(**deepcopy(event)) if event else None
    def coverage_event(self, spec, key, status, **values):
        self.events[key] = deepcopy(dict(status=status, **values))
    def coverage_events(self, spec, events):
        if self.fail_complete and any(e["status"] == "complete" for e in events):
            self.fail_complete = False
            raise RuntimeError("checkpoint interrupted")
        for event in events:
            copied = event.copy()
            self.coverage_event(spec, copied.pop("slice_key"), copied.pop("status"), **copied)
    def latest_completed_end(self, dataset, prefix=""):
        return max((date.fromisoformat(e["range_end"]) for k,e in self.events.items()
                    if k.startswith(prefix) and e["status"] == "complete" and e.get("range_end")), default=None)


class MemoryStorage:
    def __init__(self):
        self.stages = {}; self.final = pd.DataFrame(columns=FACTOR_COLUMNS); self.fail_publish = False
    def estimate_bytes(self, *a): return 1
    def record_quota_observation(self, *a): pass
    def prepare_partition_stage(self, spec, suffix):
        existed = suffix in self.stages
        self.stages.setdefault(suffix, pd.DataFrame(columns=FACTOR_COLUMNS))
        return suffix, existed
    def discard_partition_stage(self, spec, suffix): self.stages.pop(suffix, None)


class MemoryFactorStorage:
    def __init__(self, storage): self.storage = storage
    def check_schema(self): pass
    def sync_catalog(self, enabled): pass
    def replace_batch(self, spec, stage, ids, names, frame):
        previous = self.storage.stages[stage]
        keep = previous.loc[~(previous.order_book_id.isin(ids) & previous.factor_name.isin(names))]
        self.storage.stages[stage] = frame.copy() if keep.empty else keep.copy() if frame.empty else pd.concat([keep, frame])
    def statistics(self, stage): return frame_statistics(self.storage.stages[stage])
    def publish_month(self, spec, stage, month):
        incoming = self.storage.stages[stage]
        old = self.storage.final
        incoming_keys = set(incoming[list(FACTOR_KEYS)].itertuples(index=False, name=None))
        keep = old.loc[[k not in incoming_keys for k in old[list(FACTOR_KEYS)].itertuples(index=False,name=None)]]
        final = incoming.copy() if keep.empty else keep.copy() if incoming.empty else pd.concat([keep,incoming])
        assert not final.duplicated(list(FACTOR_KEYS)).any()
        self.storage.final = final
        if self.storage.fail_publish:
            self.storage.fail_publish = False
            raise RuntimeError("replace acknowledgement lost")
        return [dict(replaced=True)] if not incoming.empty else []


@pytest.fixture
def runner(monkeypatch):
    client = Mock()
    client.quota.return_value = QuotaSnapshot(0,0)
    client.stock_factor_names.return_value = PHASE1_FACTORS
    client.matrix_instruments.return_value = pd.DataFrame({"order_book_id": [*IDS,"200001.XSHE","430001.XBSE"],
                                                         "listed_date": "2010-01-01"})
    client.stock_factor_daily.side_effect = lambda ids,names,lo,hi: raw(ids,names,[d for d in DAYS if lo<=d<=hi])
    r = RiceQuantRunner(RiceQuantSettings(DatabaseSettings("localhost"), "token", stock_factor_daily_batch_size=1),
                        storage=MemoryStorage(), client=client, today=DAYS[1])
    r.state = MemoryState()
    r._sync_calendar = lambda lo,hi: list(pd.bdate_range(lo,hi).date)
    monkeypatch.setattr("ricequant_integration.factor_ingestion.FactorStorage", MemoryFactorStorage)
    return r


def download(r, names=("pe_ratio_ttm",), mode="backfill", start=DAYS[0], end=DAYS[1]):
    sync_factor_daily(r,mode,start,end,select_factors(names))


def test_resume_quota_and_completed_bootstrap(runner):
    client = runner.client
    original = client.stock_factor_daily.side_effect
    client.stock_factor_daily.side_effect = [raw([IDS[0]]), QuotaPaused("quota")]
    with pytest.raises(QuotaPaused): download(runner,mode="bootstrap")
    assert runner.storage.final.empty
    client.stock_factor_daily.side_effect = original
    download(runner,mode="bootstrap")
    assert client.stock_factor_daily.call_count == 3
    assert len(runner.storage.final)==4 and not runner.storage.stages
    download(runner,mode="bootstrap")
    assert client.stock_factor_daily.call_count == 3


@pytest.mark.parametrize("failure", ["publish", "checkpoint", "lost_stage"])
def test_resume_after_write_and_completion_failure(runner, failure):
    if failure == "publish": runner.storage.fail_publish = True
    else: runner.state.fail_complete = True
    with pytest.raises(RuntimeError): download(runner)
    calls = runner.client.stock_factor_daily.call_count
    if failure == "lost_stage": runner.storage.stages.clear()
    download(runner)
    assert runner.client.stock_factor_daily.call_count == calls + (2 if failure=="lost_stage" else 0)
    assert len(runner.storage.final)==4 and not runner.storage.final.duplicated(list(FACTOR_KEYS)).any()


def test_partial_update_preserves_missing_keys_other_factors_and_nulls(runner):
    download(runner,names=("pe_ratio_ttm","return_on_equity"))
    runner.requested_order_book_ids=(IDS[0],)
    runner.client.stock_factor_daily.side_effect=lambda ids,names,lo,hi: raw(ids,names,[DAYS[0]],value=None)
    download(runner,end=DAYS[0])
    final=runner.storage.final
    assert len(final)==8
    selected=final.loc[(final.factor_name=="pe_ratio_ttm") & (final.order_book_id==IDS[0])]
    assert pd.isna(selected.loc[selected.trading_date==DAYS[0],"factor_value"].iloc[0])
    assert selected.loc[selected.trading_date==DAYS[1],"factor_value"].iloc[0]==1.25
    runner.client.stock_factor_daily.side_effect=lambda *args: None
    download(runner)
    assert len(runner.storage.final)==8


def test_per_factor_scope_incremental_and_new_factor(runner):
    runner.requested_order_book_ids=(IDS[0],)
    download(runner)
    assert runner.state.latest_completed_end(FACTOR_DATASET,factor_prefix("pe_ratio_ttm",scope_hash(()))) is None
    runner.requested_order_book_ids=()
    runner.today=date(2015,2,6)
    runner.client.stock_factor_daily.side_effect=lambda ids,names,lo,hi: raw(ids,names,[pd.bdate_range(lo,hi)[-1].date()])
    download(runner,names=("return_on_equity",),mode="incremental",start=None,end=None)
    assert runner.client.stock_factor_daily.call_args_list[-1].args[3]==date(2015,2,6)
    assert {r.factor_name for r in runner.storage.final.itertuples()}=={"pe_ratio_ttm","return_on_equity"}


def test_sql_preserves_unreturned_keys_and_encodes_null_infinity():
    assert "isNull(factor_value)" in VALUE_DIGEST and "reinterpretAsUInt64" in VALUE_DIGEST
    storage = Mock(); storage.db="`test`"; storage.database="test"
    storage.client.query.return_value.result_rows=[(3,)]
    storage.client.query.return_value.first_row=(0,0)
    fs=FactorStorage(storage)
    fs.fingerprint=Mock(side_effect=[(1,"old"),(1,"new")])
    fs.publish_month(SimpleNamespace(),"stage",201501)
    sql="\n".join(c.args[0] for c in storage.client.command.call_args_list)
    assert "LEFT ANTI JOIN" in sql and "(factor_name,trading_date,order_book_id)" in sql
    assert "REPLACE PARTITION (201501,3)" in sql and "DROP PARTITION" not in sql
    assert "_record_hash" not in sql


def test_coverage_does_not_sum_overlapping_rescans():
    storage=Mock(); storage.db="`test`"
    cursor=json.dumps(dict(factor_name="pe_ratio_ttm",statistics=dict(rows=2,finite=2)))
    storage.client.query.return_value.result_rows=[
        ("a","complete","2015-01-05","2015-01-06",cursor,"now"),
        ("b","complete","2015-01-06","2015-01-06",cursor,"now"),
    ]
    results=factor_coverage(storage,("pe_ratio_ttm","return_on_equity"),*DAYS)
    assert len(results)==3 and [r["rows"] for r in results if r["factor_name"]=="pe_ratio_ttm"]==[2,2]
    assert next(r for r in results if r["factor_name"]=="return_on_equity")["status"]=="not_requested"


def test_invalid_selection_rejected_before_initialization(runner):
    runner.initialize=Mock()
    with pytest.raises(ValueError,match="explicit"):
        runner.run("backfill",[FACTOR_DATASET],*DAYS)
    with pytest.raises(ValueError,match="only applies"):
        runner.run("backfill",["stock_ex_factor"],*DAYS,factors=["pe_ratio_ttm"])
    runner.initialize.assert_not_called()


def test_resume_finishes_saved_cutoff_before_extending_it(runner):
    runner.client.stock_factor_daily.side_effect=[raw([IDS[0]]),QuotaPaused("quota")]
    with pytest.raises(QuotaPaused):
        download(runner,end=date(2015,1,9))
    runner.today=date(2015,1,7)
    days=[*DAYS,runner.today]
    runner.client.stock_factor_daily.side_effect=lambda ids,names,lo,hi: raw(ids,names,[d for d in days if lo<=d<=hi])
    download(runner,end=date(2015,1,9))
    resumed=runner.client.stock_factor_daily.call_args_list[2].args
    assert resumed[0]==[IDS[1]] and resumed[2:]==tuple(DAYS)
    assert len(runner.storage.final)==6
    assert not runner.storage.final.duplicated(list(FACTOR_KEYS)).any()


def test_partial_month_coverage_exposes_unrequested_dates():
    storage=Mock(); storage.db="`test`"
    cursor=json.dumps(dict(factor_name="pe_ratio_ttm",statistics=dict(rows=2)))
    storage.client.query.return_value.result_rows=[("a","complete","2015-01-05","2015-01-06",cursor,"now")]
    rows=factor_coverage(storage,("pe_ratio_ttm",),date(2015,1,5),date(2015,1,31))
    assert len(rows)==2
    gap=next(r for r in rows if r["status"]=="not_requested")
    assert gap["requested_start"]=="2015-01-07" and gap["requested_end"]=="2015-01-31"
