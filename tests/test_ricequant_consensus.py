from copy import deepcopy
from dataclasses import replace
from datetime import date, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import numpy as np
import pandas as pd
import pytest

from ricequant_integration.client import RqDataClient
from ricequant_integration.commands import build_parser
from ricequant_integration.consensus_sources import CONSENSUS_SOURCES, INDICATOR, COMP, INDICATOR_FIELDS, COMP_FIELDS, COMP3_FIELDS, select_report_ranges
from ricequant_integration.consensus_transform import consensus_frame
from ricequant_integration.consensus_transform import restore_unreturned_comp_groups
from ricequant_integration.consensus_response import TARGET_PRESENT, FORECAST_PRESENT
from ricequant_integration.consensus_ingestion import sync_consensus_bundle, consensus_prefix, continuous_end
from ricequant_integration.quota import QuotaPaused, QuotaSnapshot
from ricequant_integration.runner import RiceQuantRunner
from ricequant_integration.schema import TABLE_SCHEMAS
from ricequant_integration.settings import DatabaseSettings, RiceQuantSettings
from tushare_integration.dwd import DWDManager
from tushare_integration.db_engine import ClickhouseEngine
from tushare_integration.quality import QualityManager

DAY = date(2015,1,5)
IDS = ["000001.XSHE", "600519.XSHG"]


def raw(dataset, ids=IDS, days=(DAY,), report_range=0, **changes):
    contract = CONSENSUS_SOURCES[dataset]
    records = []
    for identifier in ids:
        for day in days:
            row = {}
            for c in contract.columns:
                if c.name in {"report_key","report_range"} or (dataset == COMP and c.name in COMP_FIELDS and c.name not in contract.fields(report_range)):
                    continue
                if "DateTime" in c.sql_type: value = pd.Timestamp(day) + pd.Timedelta(hours=23)
                elif "Date32" in c.sql_type: value = day
                elif "UInt" in c.sql_type: value = 0 if c.name == "data_source" else 2015
                elif "Float64" in c.sql_type: value = 1.25
                else: value = identifier if c.name == "order_book_id" else "source text"
                row[c.name if c.name != contract.date_column else "date"] = value
            records.append(dict(row, **changes))
    return pd.DataFrame(records).set_index(["order_book_id","date"])


@pytest.mark.parametrize("dataset,range_", [(INDICATOR,None),(COMP,0),(COMP,3)])
def test_contract_and_dwd(dataset,range_):
    c = CONSENSUS_SOURCES[dataset]
    assert [len(INDICATOR_FIELDS),len(COMP_FIELDS),len(COMP3_FIELDS)] == [60,66,14]
    f = consensus_frame(dataset,raw(dataset,report_range=range_),"b",IDS,DAY,DAY,report_range=range_)
    assert len(f) == 2 and not f.duplicated(list(c.keys)).any()
    assert "ENGINE = MergeTree" in TABLE_SCHEMAS[c.table].create_sql("test")
    m = DWDManager()
    spec = m.load_spec("dwd_"+c.table)
    assert spec["source_current_values"] and spec["business_key"] == list(c.keys)
    for column in m.build_schema(spec)["columns"]:
        ClickhouseEngine.column_type_sql(column)
    sql = m.render_sync_sql(spec["name"])
    assert "lagInFrame" not in sql and "FROM default.ricequant_trading_calendar" in sql
    assert "coalesce" not in spec["available_trade_date_expr"]
    assert "rice_create_tm" not in spec["available_trade_date_expr"]
    rules = QualityManager().build_rules("dwd",spec["name"],spec["name"])
    assert any(r.rule_id == "dwd_partial_unknown_disclosure_labelled" for r in rules)
    if range_ == 3:
        assert f[sorted(set(COMP_FIELDS)-set(COMP3_FIELDS))].isna().all().all()


@pytest.mark.parametrize("value", [0.,1.25,None,np.nan,np.inf,-np.inf])
def test_values_and_hash_distinguish_null_infinity(value,caplog):
    f=consensus_frame(COMP,raw(COMP,comp_con_eps_t1=value),"b",IDS,DAY,DAY)
    if pd.isna(value): assert f.comp_con_eps_t1.isna().all()
    else: assert f.comp_con_eps_t1.eq(value).all()
    if value in (np.inf,-np.inf): assert "source_infinity_preserved" in caplog.text
    g=consensus_frame(COMP,raw(COMP,comp_con_eps_t1=None),"other",IDS,DAY,DAY)
    assert (f._record_hash.tolist()==g._record_hash.tolist()) == bool(pd.isna(value))


def test_report_identity_date_axis_and_optional_nulls():
    f=consensus_frame(INDICATOR,raw(INDICATOR,date=date(2014,12,28),author=None,report_main_id=None),"b",IDS,DAY,DAY)
    assert set(f.report_date)=={date(2014,12,28)}
    assert f.author.isna().all()
    with pytest.raises(ValueError,match="date axis"):
        consensus_frame(INDICATOR,raw(INDICATOR,date=date(2014,12,28)),"b",IDS,DAY,DAY,axis="rpt_dt")
    assert len(consensus_frame(INDICATOR,pd.concat([raw(INDICATOR),raw(INDICATOR)]),"b",IDS,DAY,DAY))==2
    f=consensus_frame(INDICATOR,pd.concat([raw(INDICATOR),raw(INDICATOR,report_title="other report")]),"b",IDS,DAY,DAY)
    assert len(f)==4
    f=consensus_frame(INDICATOR,pd.concat([raw(INDICATOR),raw(INDICATOR,fiscal_year=2016)]),"b",IDS,DAY,DAY)
    assert len(f)==4
    with pytest.raises(ValueError,match="conflicting"):
        consensus_frame(INDICATOR,pd.concat([raw(INDICATOR),raw(INDICATOR,net_profit_t=2.5)]),"b",IDS,DAY,DAY)


@pytest.mark.parametrize("change", [{"fiscal_year":None},{"fiscal_year":1.5},{"institute":""},{"report_title":None},{"data_source":3}])
def test_bad_identity(change):
    with pytest.raises(ValueError):consensus_frame(INDICATOR,raw(INDICATOR,**change),"b",IDS,DAY,DAY)


def test_shapes_scope_empty_and_source_dates():
    for empty in (None,pd.DataFrame()):assert consensus_frame(COMP,empty,"b",IDS,DAY,DAY).empty
    with pytest.raises(ValueError,match="columns"):
        consensus_frame(COMP,raw(COMP).drop(columns="comp_peg"),"b",IDS,DAY,DAY)
    with pytest.raises(ValueError,match="columns"):
        consensus_frame(COMP,raw(COMP,unknown=3),"b",IDS,DAY,DAY)
    with pytest.raises(ValueError,match="instrument scope"):
        consensus_frame(COMP,raw(COMP,ids=["600000.XSHG"]),"b",IDS,DAY,DAY)
    with pytest.raises(ValueError,match="date axis"):
        consensus_frame(COMP,raw(COMP,days=[DAY+timedelta(days=1)]),"b",IDS,DAY,DAY)
    with pytest.raises(ValueError,match="report_range"):
        consensus_frame(COMP,raw(COMP,report_range=3).assign(report_range=0),"b",IDS,DAY,DAY,report_range=3)


def test_adapter_parser_and_selection():
    rq=Mock()
    client=RqDataClient("token",rq)
    client.consensus_data(INDICATOR,IDS,DAY,DAY)
    rq.consensus.get_indicator.assert_called_once_with(IDS,fiscal_year=None,fields=list(INDICATOR_FIELDS),start_date=DAY,end_date=DAY+timedelta(days=1),date_rule="rice_create_tm",market="cn")
    client.consensus_data(COMP,IDS,DAY,DAY,report_range=3)
    assert rq.consensus.get_comp_indicators.call_args.kwargs["fields"]==list(COMP3_FIELDS)
    args=build_parser().parse_args(["backfill","--consensus-date-rule","rpt_dt","--consensus-report-range","0","--consensus-report-range","3"])
    assert args.consensus_date_rule=="rpt_dt" and args.consensus_report_ranges==[0,3]
    for bad in ([],[1],[0,0],[True],"0",["3"]):
        with pytest.raises(ValueError):select_report_ranges(bad)


class State:
    def __init__(self):self.events={};self.fail=False
    def latest(self,d,k):
        v=self.events.get((d,k));return SimpleNamespace(**deepcopy(v)) if v else None
    def coverage_event(self,spec,k,status,**values):
        if self.fail and status=="complete":self.fail=False;raise RuntimeError("checkpoint lost")
        self.events[(spec.name,k)]=deepcopy(dict(status=status,**values))
    def completed_slice_ranges(self,d):
        return {k:(date.fromisoformat(e["range_start"]),date.fromisoformat(e["range_end"])) for (name,k),e in self.events.items() if name==d and e["status"]=="complete" and e.get("range_start")}
    def coverage_records(self,d,prefix):
        return [dict(e,slice_key=k) for (name,k),e in self.events.items() if name==d and k.startswith(prefix)]


class MemoryStorage:
    def __init__(self):self.stages={};self.final={};self.fail=False
    def estimate_bytes(self,*a):return 1
    def record_quota_observation(self,*a):pass
    def prepare_partition_stage(self,spec,suffix):
        existed=suffix in self.stages
        self.stages.setdefault(suffix,pd.DataFrame(columns=[c.name for c in CONSENSUS_SOURCES[spec.name].columns]+["_source","_api_name","_batch_id","_ingest_time","_record_hash"]))
        return suffix,existed
    def discard_partition_stage(self,spec,suffix):self.stages.pop(suffix,None)


class MemoryConsensusStorage:
    def __init__(self,storage):self.storage=storage
    def check_schema(self,d):pass
    def prepare_stage(self,spec,stage):
        if spec.name == COMP:
            for marker in (TARGET_PRESENT,FORECAST_PRESENT):
                if marker not in self.storage.stages[stage]:self.storage.stages[stage][marker] = 1
    def replace_batch(self,spec,stage,ids,frame):
        self.prepare_stage(spec,stage)
        if spec.name == COMP:
            for marker in (TARGET_PRESENT,FORECAST_PRESENT):
                if marker not in frame:frame=frame.assign(**{marker:1})
        old=self.storage.stages[stage]
        keep=old.loc[~old.order_book_id.isin(ids)]
        self.storage.stages[stage]=frame.copy() if keep.empty else keep.copy() if frame.empty else pd.concat([keep,frame])
    def stage_frame(self,stage):return self.storage.stages[stage].copy()
    def merge_stage_keys(self,spec,stage,ids,frame):
        old=self.storage.stages[stage];keys=list(spec.primary_key)
        incoming=set(frame[keys].itertuples(index=False,name=None))
        keep=old.loc[[k not in incoming for k in old[keys].itertuples(index=False,name=None)]]
        self.storage.stages[stage]=frame.copy() if keep.empty else keep.copy() if frame.empty else pd.concat([keep,frame])
    def publish(self,spec,stage,*,preserve_newer_source=False,allow_equal_source=False):
        f=self.stage_frame(stage);old=self.storage.final.get(spec.name,pd.DataFrame(columns=f.columns));keys=list(spec.primary_key)
        if spec.name == COMP and TARGET_PRESENT in f:
            absent=f[[TARGET_PRESENT,FORECAST_PRESENT]].eq(0).any(axis=1)
            restored=restore_unreturned_comp_groups(f.loc[absent],old) if absent.any() else None
            f=f.loc[~absent].drop(columns=[TARGET_PRESENT,FORECAST_PRESENT])
            if restored is not None:
                f=restored if f.empty else pd.concat([f,restored],ignore_index=True)
            old=old.drop(columns=[TARGET_PRESENT,FORECAST_PRESENT],errors="ignore")
        if preserve_newer_source:
            previous={k:(t,c) for k,t,c in zip(old[keys].itertuples(index=False,name=None),old.rice_create_tm,old.create_tm)}
            def accepted(k,t,c):
                if k not in previous:return True
                old_t,old_c=previous[k]
                if pd.isna(t):return False
                if pd.isna(old_t) or t>old_t:return True
                if spec.name!=INDICATOR or t!=old_t or pd.isna(c) or pd.isna(old_c):return False
                return c>old_c or (allow_equal_source and c==old_c)
            f=f.loc[[accepted(k,t,c) for k,t,c in zip(f[keys].itertuples(index=False,name=None),f.rice_create_tm,f.create_tm)]]
        incoming=set(f[keys].itertuples(index=False,name=None))
        keep=old.loc[[k not in incoming for k in old[keys].itertuples(index=False,name=None)]]
        self.storage.final[spec.name]=f.copy() if keep.empty else keep.copy() if f.empty else pd.concat([keep,f])
        assert not self.storage.final[spec.name].duplicated(keys).any()
        if self.storage.fail:self.storage.fail=False;raise RuntimeError("replace acknowledgement lost")
        return []


@pytest.fixture
def runner(monkeypatch):
    client=Mock();client.quota.return_value=QuotaSnapshot(0,0)
    client.matrix_instruments.return_value=pd.DataFrame({"order_book_id":IDS})
    client.consensus_data.side_effect=lambda d,ids,lo,hi,**kw:raw(d,ids,days=[lo],report_range=kw.get("report_range"))
    r=RiceQuantRunner(RiceQuantSettings(DatabaseSettings("localhost"),"token",consensus_batch_size=1),client=client,storage=MemoryStorage(),today=DAY+timedelta(days=1))
    r.state=State();r._sync_calendar=Mock(return_value=[])
    monkeypatch.setattr("ricequant_integration.consensus_ingestion.ConsensusStorage",MemoryConsensusStorage)
    monkeypatch.setattr("ricequant_integration.consensus_boundary_repair.ConsensusStorage",MemoryConsensusStorage)
    return r


def sync(r,mode="backfill",start=DAY,end=DAY,datasets=(INDICATOR,COMP),axis=None,ranges=None):
    sync_consensus_bundle(r,list(datasets),mode,start,end,axis,ranges)


def test_resume_quota_keeps_completed_dataset_and_ranges(runner):
    original=runner.client.consensus_data.side_effect
    count=0
    def fail(d,*a,**kw):
        nonlocal count
        count+=1
        if d==COMP and kw["report_range"]==3:raise QuotaPaused("quota")
        return original(d,*a,**kw)
    runner.client.consensus_data.side_effect=fail
    with pytest.raises(QuotaPaused):sync(runner)
    assert count==5
    runner.client.consensus_data.side_effect=original
    sync(runner)
    assert runner.client.consensus_data.call_count==7
    assert len(runner.storage.final[INDICATOR])==2 and len(runner.storage.final[COMP])==4
    assert not runner.storage.stages


@pytest.mark.parametrize("failure",["replace","checkpoint","lost_stage"])
def test_resume_after_publish_never_repeats_api_unless_stage_lost(runner,failure):
    if failure=="replace":runner.storage.fail=True
    else:runner.state.fail=True
    with pytest.raises(RuntimeError):sync(runner,datasets=(INDICATOR,))
    if failure=="lost_stage":runner.storage.stages.clear()
    sync(runner,datasets=(INDICATOR,))
    assert runner.client.consensus_data.call_count==(4 if failure=="lost_stage" else 2)
    assert len(runner.storage.final[INDICATOR])==2 and not runner.storage.stages


def test_bootstrap_skip_and_fresh_backfill_refresh(runner):
    sync(runner,mode="bootstrap")
    sync(runner,mode="bootstrap")
    assert runner.client.consensus_data.call_count==6
    sync(runner)
    assert runner.client.consensus_data.call_count==12


def test_scope_date_axes_and_ranges_do_not_share_proof(runner):
    sync(runner,datasets=(COMP,),ranges=[0])
    sync(runner,mode="bootstrap",datasets=(COMP,),ranges=[3])
    assert len(runner.storage.final[COMP])==4
    runner.requested_order_book_ids=(IDS[0],)
    sync(runner,mode="bootstrap",datasets=(INDICATOR,),axis="rpt_dt")
    assert len(runner.storage.final[INDICATOR])==1
    sync(runner,mode="bootstrap",datasets=(INDICATOR,))
    keys=[k for (_,k) in runner.state.events if k.startswith("consensus:")]
    assert any(":rpt_dt:" in k for k in keys) and any(":rice_create_tm:" in k for k in keys)


def test_empty_response_preserves_old_values_and_partial_scope(runner):
    sync(runner)
    runner.requested_order_book_ids=(IDS[0],)
    runner.client.consensus_data.side_effect=lambda *a,**k:None
    sync(runner,datasets=(COMP,),ranges=[0])
    assert len(runner.storage.final[COMP])==4


def test_cross_day_resume_finishes_old_bounds_then_extends(runner):
    original=runner.client.consensus_data.side_effect
    calls=0
    def fail(*a,**k):
        nonlocal calls
        calls+=1
        if calls==2:raise QuotaPaused("quota")
        return original(*a,**k)
    runner.client.consensus_data.side_effect=fail
    with pytest.raises(QuotaPaused):sync(runner,mode="bootstrap",end=None,datasets=(INDICATOR,))
    runner.consensus_today=DAY+timedelta(days=1)
    runner.client.consensus_data.side_effect=original
    sync(runner,mode="bootstrap",end=None,datasets=(INDICATOR,))
    bounds=[(c.args[2],c.args[3]) for c in runner.client.consensus_data.call_args_list]
    assert bounds[:3]==[(DAY,DAY)]*3
    assert bounds[-1]==(DAY,DAY+timedelta(days=1))


@pytest.mark.parametrize("first_run_recurring", [False, True])
def test_scheduled_consensus_resumes_range_three_before_advancing(runner, first_run_recurring):
    original = runner.client.consensus_data.side_effect

    def pause_range_three(dataset, instruments, lower, upper, **options):
        if options["report_range"] == 3:
            raise QuotaPaused("quota")
        return original(dataset, instruments, lower, upper, **options)

    runner.client.consensus_data.side_effect = pause_range_three
    with pytest.raises(QuotaPaused):
        sync_consensus_bundle(runner, [COMP], "incremental", None, DAY, resume_auto_end=first_run_recurring)
    partial, = runner.state.coverage_records(COMP, "consensus_request:")
    saved_request_id = partial["cursor"]["request_id"]
    assert partial["cursor"]["completed"] == [f"{COMP}:trading_date:0"]

    runner.consensus_today = DAY + timedelta(days=1)
    runner.client.consensus_data.reset_mock()
    runner.client.consensus_data.side_effect = original
    sync_consensus_bundle(runner, [COMP], "incremental", None, runner.consensus_today, resume_auto_end=True)

    requests = [(call.kwargs["report_range"], call.args[3]) for call in runner.client.consensus_data.call_args_list]
    assert requests == [(3, DAY)] * len(IDS) + [(0, runner.consensus_today)] * len(IDS) + [(3, runner.consensus_today)] * len(IDS)
    prefix = consensus_prefix(COMP, "trading_date", 3, ())
    history = runner.settings.consensus_start_date
    assert runner.state.latest(COMP, f"{prefix}{history}:{DAY}").cursor["request_id"] == saved_request_id


def test_scheduled_consensus_older_retry_preserves_newer_pending_request(runner):
    runner.consensus_today = DAY + timedelta(days=1)
    runner.client.consensus_data.side_effect = QuotaPaused("quota")
    with pytest.raises(QuotaPaused):
        sync_consensus_bundle(runner, [COMP], "incremental", None, runner.consensus_today, resume_auto_end=True)
    before = deepcopy(runner.state.events)
    runner.client.consensus_data.reset_mock()
    with pytest.raises(ValueError, match="exceeds requested cutoff"):
        sync_consensus_bundle(runner, [COMP], "incremental", None, DAY, resume_auto_end=True)
    runner.client.consensus_data.assert_not_called()
    assert runner.state.events == before


def test_scheduled_consensus_rejects_unready_cutoff(runner):
    with pytest.raises(ValueError, match="exceeds ready date"):
        runner.run("incremental", [COMP], end=DAY + timedelta(days=1), resume_consensus_refresh=True)
    runner.client.consensus_data.assert_not_called()


def test_contiguous_watermark_and_yesterday(runner):
    assert runner.consensus_today==DAY
    assert continuous_end([(DAY,DAY),(DAY+timedelta(days=2),DAY+timedelta(days=3))],DAY)==DAY
    assert continuous_end([(DAY+timedelta(days=1),DAY+timedelta(days=2))],DAY)==DAY-timedelta(days=1)
    with pytest.raises(ValueError):sync(runner,start=DAY+timedelta(days=1))
    with pytest.raises(ValueError):sync(runner,mode="incremental",axis="rpt_dt")
    assert INDICATOR in runner._resolve_datasets([INDICATOR])


def test_contract_change_rejects_partial_stage(runner,monkeypatch):
    runner.storage.fail=True
    with pytest.raises(RuntimeError):sync(runner,datasets=(INDICATOR,))
    from ricequant_integration.consensus_sources import ConsensusSource
    original=ConsensusSource.contract_hash
    monkeypatch.setattr(ConsensusSource,"contract_hash",lambda self,a,r:"new-contract-"+original(self,a,r))
    with pytest.raises(ValueError,match="contract changed"):sync(runner,datasets=(INDICATOR,))
    assert runner.client.consensus_data.call_count==2


def test_timestamp_precision_loss_is_rejected():
    with pytest.raises(ValueError,match="precision"):
        consensus_frame(INDICATOR,raw(INDICATOR,rice_create_tm=pd.Timestamp("2015-01-05T12:00:00.123456789")),"b",IDS,DAY,DAY)
