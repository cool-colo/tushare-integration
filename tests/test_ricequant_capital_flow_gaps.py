from contextlib import nullcontext
from copy import deepcopy
from datetime import date, timedelta
import json
import os
from pathlib import Path
import subprocess
from unittest.mock import Mock

import numpy as np
import pandas as pd
import pytest

from ricequant_integration.capital_flow_ingestion import split_timestamp_gaps
from ricequant_integration.commands import main
from ricequant_integration.data_gaps import CAPITAL_FLOW_DATASET as DATASET, gap_key, gap_records
from ricequant_integration.quota import QuotaPaused, QuotaSnapshot
from ricequant_integration.runner import RiceQuantRunner
from ricequant_integration.settings import DatabaseSettings, RiceQuantSettings
from ricequant_integration.storage import PublishResult
from ricequant_integration.transform import stock_capital_flow_minute_frame
from tests.test_ricequant_capital_flow import source_frame
from tests.test_ricequant_consensus import State

DAY=date(2026,2,9)
NEXT=DAY+timedelta(days=1)
IDS=["000001.XSHE","600000.XSHG","688799.XSHG","688802.XSHG"]


class GapState(State):
    def __init__(self):
        super().__init__();self.fail_day_commit=False;self.fail_gap_commit=False;self.run_event=Mock()
    def coverage_event(self,spec,key,status,**values):
        if self.fail_day_commit and status in {"complete","published_with_gaps"}:
            self.fail_day_commit=False;raise RuntimeError("day commit lost")
        if self.fail_gap_commit and status=="gap_resolved":
            self.fail_gap_commit=False;raise RuntimeError("gap commit lost")
        super().coverage_event(spec,key,status,**dict({"row_count":0,"content_hash":"","cursor":{}},**values))
    def latest_completed_end(self,d,prefix=""):
        dates=[date.fromisoformat(e["range_end"]) for (name,k),e in self.events.items()
               if name==d and k.startswith(prefix) and e["status"]=="complete"]
        return max(dates,default=None)


class MemoryStorage:
    def __init__(self):
        self.stages={};self.final=pd.DataFrame();self.fail_publish=False;self.publications=0
    def initialize(self):pass
    def distributed_runner_lock(self,*a):return nullcontext()
    def estimate_bytes(self,*a):return 1
    def record_quota_observation(self,*a):pass
    def prepare_daily_stage(self,spec,day):
        name=str(day);existed=name in self.stages
        self.stages.setdefault(name,stock_capital_flow_minute_frame(None,day,"empty"))
        return name,existed
    def discard_daily_stage(self,spec,day):self.stages.pop(str(day),None)
    def replace_daily_stage_batch(self,spec,stage,ids,frame):
        assert set(frame.order_book_id)<=set(ids)
        assert not frame.duplicated(list(spec.primary_key)).any()
        old=self.stages[stage];keep=old.loc[~old.order_book_id.isin(ids)]
        self.stages[stage]=frame.copy() if keep.empty else keep.copy() if frame.empty else pd.concat([keep,frame],ignore_index=True)
    def publish_capital_flow_stage(self,spec,stage,day,ids):
        self.publications+=1
        frame=self.stages[stage]
        assert set(frame.order_book_id)<=set(ids)
        assert frame.trading_date.eq(day).all()
        old=self.final if not self.final.empty else pd.DataFrame(columns=frame.columns)
        keep=old.loc[~(old.trading_date.eq(day)&old.order_book_id.isin(ids))]
        self.final=frame.copy() if keep.empty else keep.copy() if frame.empty else pd.concat([keep,frame],ignore_index=True)
        assert not self.final.duplicated(list(spec.primary_key)).any()
        if self.fail_publish:self.fail_publish=False;raise RuntimeError("replace acknowledgement lost")
        return PublishResult(int(self.final.trading_date.eq(day).sum()),"published-hash")


@pytest.fixture
def runner(monkeypatch):
    client=Mock();client.quota.return_value=QuotaSnapshot(0,0)
    storage=MemoryStorage()
    settings=RiceQuantSettings(DatabaseSettings("localhost"),"unused",stock_capital_flow_minute_batch_size=2)
    r=RiceQuantRunner(settings,client=client,storage=storage,today=NEXT+timedelta(days=1))
    r.state=GapState()
    monkeypatch.setattr(r,"_sync_instruments",lambda day:pd.DataFrame({"order_book_id":IDS}))
    r._sync_calendar=Mock(return_value=[DAY,NEXT])
    def source(ids,day):
        return pd.concat([source_frame([i],day+timedelta(days=1) if day==DAY and i in IDS[2:] else day,buy=100)
                          for i in ids])
    client.stock_capital_flow_minute.side_effect=source
    return r


def download(r,dates=(DAY,NEXT),mode="bootstrap",start=DAY,end=NEXT):
    r._sync_stock_bars(DATASET,mode,list(dates),start,end)


def test_invalid_stocks_quarantined_and_next_day_continues(runner):
    download(runner)
    assert runner.state.latest(DATASET,str(DAY)).status=="published_with_gaps"
    assert runner.state.latest(DATASET,str(NEXT)).status=="complete"
    first=runner.storage.final.loc[runner.storage.final.trading_date.eq(DAY)]
    assert set(first.order_book_id)==set(IDS[:2]) and first.datetime.dt.date.eq(DAY).all()
    gaps=gap_records(runner.state)
    assert [g["order_book_id"] for g in gaps]==IDS[2:]
    assert all(g["returned_dates"]==[str(NEXT)] and g["attempts"]==1 for g in gaps)
    assert not runner.storage.stages and runner._pending_data_gaps==2


def test_partial_publish_keeps_old_ods_rows_for_gap_stocks(runner):
    old=stock_capital_flow_minute_frame(source_frame(IDS[2:],DAY,buy=5),DAY,"old")
    runner.storage.final=old.copy()
    download(runner)
    actual=runner.storage.final.loc[runner.storage.final.trading_date.eq(DAY)&runner.storage.final.order_book_id.isin(IDS[2:])]
    pd.testing.assert_frame_equal(old.reset_index(drop=True),actual.reset_index(drop=True))
    assert len(gap_records(runner.state))==2


def test_gap_only_retry_does_not_rescan_healthy_stocks_or_partitions(runner):
    download(runner)
    count=runner.client.stock_capital_flow_minute.call_count;pubs=runner.storage.publications
    download(runner)
    assert runner.client.stock_capital_flow_minute.call_count==count+1
    assert runner.client.stock_capital_flow_minute.call_args.args==(IDS[2:],DAY)
    assert runner.storage.publications==pubs  # Empty unhealthy retry changes no ODS rows.
    assert all(g["attempts"]==2 for g in gap_records(runner.state))
    assert not runner.storage.stages


def test_resolved_gap_not_requested_again_on_next_partial_retry(runner):
    download(runner)
    runner.client.stock_capital_flow_minute.side_effect=lambda ids,day:pd.concat([
        source_frame([i],NEXT if i==IDS[3] else day,buy=200) for i in ids])
    download(runner)
    assert [g["order_book_id"] for g in gap_records(runner.state)]==[IDS[3]]
    assert runner.state.latest(DATASET,gap_key(DAY,IDS[2])).status=="gap_resolved"
    download(runner)
    assert runner.client.stock_capital_flow_minute.call_args.args==([IDS[3]],DAY)


def test_gap_retry_resolution_requires_valid_nonempty_source(runner):
    download(runner)
    runner.client.stock_capital_flow_minute.side_effect=lambda *a:None
    download(runner)
    assert all(g["reason"]=="empty_response_on_retry" for g in gap_records(runner.state))
    runner.client.stock_capital_flow_minute.side_effect=lambda ids,day:source_frame(ids,day,buy=200)
    download(runner)
    assert gap_records(runner.state)==[] and len(gap_records(runner.state,include_resolved=True))==2
    assert runner.state.latest(DATASET,str(DAY)).status=="complete"
    assert runner.storage.final.loc[runner.storage.final.trading_date.eq(DAY)&runner.storage.final.order_book_id.isin(IDS[2:]),"buy_volume"].eq(200).all()
    assert not runner.storage.stages


def test_gap_retry_quota_resume_keeps_successful_stock_without_refetch(runner):
    download(runner)
    runner.settings=runner.settings.__class__(runner.settings.database,"unused",stock_capital_flow_minute_batch_size=1)
    def source(ids,day):
        if ids==[IDS[3]]:raise QuotaPaused("quota")
        return source_frame(ids,day,buy=200)
    runner.client.stock_capital_flow_minute.side_effect=source
    with pytest.raises(QuotaPaused):download(runner)
    paused=runner.state.latest(DATASET,str(DAY))
    assert paused.status=="quota_paused" and paused.cursor["phase"]=="repair"
    assert paused.cursor["last_order_book_id"]==IDS[2]
    count=runner.client.stock_capital_flow_minute.call_count
    runner.client.stock_capital_flow_minute.side_effect=lambda ids,day:source_frame(ids,day,buy=200)
    download(runner)
    assert runner.client.stock_capital_flow_minute.call_count==count+1
    assert runner.client.stock_capital_flow_minute.call_args.args==([IDS[3]],DAY)
    assert gap_records(runner.state)==[]


@pytest.mark.parametrize("failure",["replace","day_commit"])
def test_partial_publication_failure_retries_stage_without_api(runner,failure):
    if failure=="replace":runner.storage.fail_publish=True
    else:runner.state.fail_day_commit=True
    with pytest.raises(RuntimeError):download(runner)
    count=runner.client.stock_capital_flow_minute.call_count
    assert runner.storage.stages
    download(runner,dates=(DAY,),end=DAY)
    assert runner.client.stock_capital_flow_minute.call_count==count
    assert runner.state.latest(DATASET,str(DAY)).status=="published_with_gaps"
    assert len(gap_records(runner.state))==2 and not runner.storage.stages


@pytest.mark.parametrize("failure",["replace","day_commit","gap_commit"])
def test_gap_resolution_commit_failures_do_not_refetch_valid_response(runner,failure):
    download(runner)
    runner.client.stock_capital_flow_minute.side_effect=lambda ids,day:source_frame(ids,day,buy=200)
    if failure=="replace":runner.storage.fail_publish=True
    elif failure=="day_commit":runner.state.fail_day_commit=True
    else:runner.state.fail_gap_commit=True
    with pytest.raises(RuntimeError):download(runner)
    count=runner.client.stock_capital_flow_minute.call_count
    download(runner)
    assert runner.client.stock_capital_flow_minute.call_count==count and gap_records(runner.state)==[]
    assert runner.state.latest(DATASET,str(DAY)).status=="complete" and not runner.storage.stages


def test_incremental_includes_pending_gaps_before_its_regular_window(runner):
    download(runner)
    runner.state.latest_completed_end=lambda *a:DAY+timedelta(days=20)
    runner.client.stock_capital_flow_minute.side_effect=lambda ids,day:source_frame(ids,day)
    later=DAY+timedelta(days=21)
    download(runner,dates=(later,),mode="incremental",start=None,end=later)
    assert (IDS[2:],DAY) in [call.args for call in runner.client.stock_capital_flow_minute.call_args_list]
    assert runner.state.latest(DATASET,str(DAY)).status=="complete"


def test_explicit_range_does_not_retry_unrequested_historical_gap(runner):
    download(runner)
    count=runner.client.stock_capital_flow_minute.call_count
    download(runner,dates=(NEXT,),start=NEXT,end=NEXT)
    assert runner.client.stock_capital_flow_minute.call_count==count
    assert len(gap_records(runner.state))==2


def test_lost_gap_retry_stage_restarts_only_saved_gap_scope(runner):
    download(runner)
    runner.storage.fail_publish=True
    runner.client.stock_capital_flow_minute.side_effect=lambda ids,day:source_frame(ids,day)
    with pytest.raises(RuntimeError):download(runner)
    runner.storage.stages.clear()
    count=runner.client.stock_capital_flow_minute.call_count
    download(runner)
    assert runner.client.stock_capital_flow_minute.call_count==count+1
    assert runner.client.stock_capital_flow_minute.call_args.args==(IDS[2:],DAY)


def test_mixed_timestamps_quarantine_whole_stock_not_just_bad_rows():
    raw=pd.concat([source_frame([IDS[2]],DAY),source_frame([IDS[2]],NEXT),source_frame([IDS[0]],DAY)])
    frame,gaps=split_timestamp_gaps(raw,DAY,[IDS[0],IDS[2]],"test")
    assert frame.order_book_id.tolist()==[IDS[0]]
    assert gaps[IDS[2]]["invalid_rows"]==1 and gaps[IDS[2]]["quarantined_rows"]==2


@pytest.mark.parametrize("change",["missing_column","unexpected_stock","infinity","duplicate"])
def test_other_errors_are_not_silently_quarantined(change):
    raw=source_frame([IDS[0]],DAY)
    if change=="missing_column":raw=raw.drop(columns="buy_value")
    elif change=="unexpected_stock":raw=source_frame(["000002.XSHE"],DAY)
    elif change=="infinity":raw=raw.assign(buy_value=np.inf)
    else:raw=pd.concat([raw,raw])
    with pytest.raises(ValueError):split_timestamp_gaps(raw,DAY,[IDS[0]],"test")


def test_run_summary_explicitly_reports_incomplete_coverage(runner):
    result=runner.run("bootstrap",datasets=[DATASET],start=DAY,end=NEXT)
    assert result.status=="complete_with_gaps" and "2 stock/date gaps" in result.message
    assert runner.state.run_event.call_args.args==("bootstrap","complete_with_gaps")


def test_gaps_command_is_read_only_and_filters_without_token(runner,monkeypatch,capsys):
    import ricequant_integration.commands as commands
    download(runner)
    loader=Mock(return_value=RiceQuantSettings(DatabaseSettings("localhost"),""))
    monkeypatch.setattr(commands.RiceQuantSettings,"load",loader)
    client=Mock();monkeypatch.setattr(commands,"RiceQuantStorage",lambda *a:Mock(client=client))
    monkeypatch.setattr(commands,"StateStore",lambda *a:runner.state)
    api=Mock(side_effect=AssertionError("must not initialize API"));monkeypatch.setattr(commands,"RqDataClient",api)
    assert main(["gaps","--start",str(DAY),"--end",str(DAY),"--instrument",IDS[2]])==0
    result=json.loads(capsys.readouterr().out)
    assert len(result)==1 and result[0]["order_book_id"]==IDS[2] and result[0]["status"]=="gap_pending"
    assert loader.call_args.kwargs["require_token"] is False
    api.assert_not_called();client.close.assert_called_once()


def test_required_coverage_rejects_clamped_or_empty_incremental_run(monkeypatch, tmp_path):
    from types import SimpleNamespace
    import ricequant_integration.commands as commands

    settings = SimpleNamespace(lock_file=str(tmp_path / "runner.lock"))
    monkeypatch.setattr(commands.RiceQuantSettings, "load", lambda *a, **kw: settings)
    runner = Mock(today=DAY)
    runner.run.return_value = SimpleNamespace(run_id="test", status="complete")
    monkeypatch.setattr(commands, "RiceQuantRunner", lambda _: runner)
    args = ["incremental", "--dataset", "stock_daily", "--start", str(NEXT),
            "--end", str(NEXT), "--require-covered-date", str(NEXT)]
    with pytest.raises(ValueError, match="data cutoff"):
        main(args)
    runner.run.assert_not_called()

    runner.today = NEXT
    runner.state.completed_slice_ranges.return_value = {str(DAY): (DAY, DAY)}
    with pytest.raises(RuntimeError, match="no complete coverage"):
        main(args)
    assert runner.run.call_args.kwargs["start"] == NEXT
    assert runner.run.call_args.kwargs["end"] == NEXT

    runner.state.completed_slice_ranges.return_value = {str(NEXT): (NEXT, NEXT)}
    assert main(args) == 0


def test_gap_records_keep_resolved_history_and_limit(runner):
    download(runner)
    assert len(gap_records(runner.state,limit=1))==1
    runner.client.stock_capital_flow_minute.side_effect=lambda ids,day:source_frame(ids,day)
    download(runner)
    assert gap_records(runner.state)==[]
    assert all(g["status"]=="gap_resolved" for g in gap_records(runner.state,include_resolved=True))


def test_gaps_shell_can_run_without_ingestion_lock(tmp_path):
    root=Path(__file__).resolve().parents[1]
    config=tmp_path/"ricequant.yaml";config.write_text("database: {}\n")
    envfile=tmp_path/"ricequant.env";envfile.write_text("RQDATA_TOKEN=unused\n")
    docker=tmp_path/"docker";docker.write_text('#!/usr/bin/env bash\necho MOCK_DOCKER "$@"\n');docker.chmod(0o755)
    env={**os.environ,"RICEQUANT_CONFIG_FILE":str(config),"RICEQUANT_ENV_FILE":str(envfile),
         "RICEQUANT_LOG_DIR":str(tmp_path/"logs"),"RICEQUANT_JOB_LOCK_FILE":str(tmp_path/"missing"/"lock"),
         "DOCKER_BIN":str(docker),"USE_SUDO":"0"}
    result=subprocess.run([str(root/"scripts/run_ricequant_jobs.sh"),"gaps","--start",str(DAY)],
                          env=env,capture_output=True,text=True)
    assert result.returncode==0 and "ricequant-gaps-" in result.stdout
    assert subprocess.run(["bash","-n",str(root/"scripts/run_ricequant_jobs.sh")]).returncode==0
