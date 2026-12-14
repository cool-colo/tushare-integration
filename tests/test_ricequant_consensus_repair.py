from copy import deepcopy
from datetime import timedelta
from unittest.mock import Mock

import pandas as pd
import pytest

from ricequant_integration.client import RqDataClient
from ricequant_integration.consensus_boundary_repair import repair_completed_boundaries
from ricequant_integration.consensus_sources import INDICATOR, END_BOUNDARY_POLICY
from ricequant_integration.consensus_transform import consensus_frame, value_statistics
from ricequant_integration.quota import QuotaPaused
from ricequant_integration.transform import METADATA
from tests.test_ricequant_consensus import MemoryConsensusStorage, raw, runner, sync, DAY, IDS


ZERO_STATISTICS = {"rows": 0, "finite_values": 0, "null_values": 0, "zero_values": 0,
                   "positive_infinity": 0, "negative_infinity": 0}


@pytest.mark.parametrize("frame", [pd.DataFrame(), pd.DataFrame(columns=["net_profit_t"]),
                                  pd.DataFrame(columns=["unrelated"])])
def test_zero_row_statistics_do_not_require_driver_column_metadata(frame):
    assert value_statistics(frame, ["net_profit_t"]) == ZERO_STATISTICS


@pytest.mark.parametrize("frame", [pd.DataFrame({"unrelated": [1]}), pd.DataFrame(index=[0])])
def test_nonempty_statistics_still_require_all_requested_fields(frame):
    with pytest.raises(KeyError):
        value_statistics(frame, ["net_profit_t"])


def test_nonempty_statistics_preserve_null_zero_and_infinity_counts():
    frame = pd.DataFrame({"net_profit_t": [None, 0., 1.25, float("inf"), -float("inf")]})
    assert value_statistics(frame, ["net_profit_t"]) == {
        "rows": 5, "finite_values": 2, "null_values": 1, "zero_values": 1,
        "positive_infinity": 1, "negative_infinity": 1}


class EmptyQueryConsensusStorage(MemoryConsensusStorage):
    """Match the driver's zero-row read and SQL-based publication separately."""
    def stage_frame(self, stage):
        frame = super().stage_frame(stage)
        return pd.DataFrame() if len(frame) == 0 else frame

    def publish(self, spec, stage, *, preserve_newer_source=False, allow_equal_source=False):
        # Real publication uses SQL, not the metadata-less query_df result.
        return MemoryConsensusStorage(self.storage).publish(
            spec, stage, preserve_newer_source=preserve_newer_source, allow_equal_source=allow_equal_source)


@pytest.mark.parametrize("module", ["consensus_ingestion", "consensus_boundary_repair"])
def test_empty_stage_read_preserves_ods_and_completes(runner, monkeypatch, module):
    sync(runner, datasets=(INDICATOR,))
    before = runner.storage.final[INDICATOR].copy()
    key, proof = legacy_proofs(runner)
    request_id = proof["cursor"]["request_id"]
    monkeypatch.setattr(f"ricequant_integration.{module}.ConsensusStorage", EmptyQueryConsensusStorage)
    runner.client.consensus_data.side_effect = lambda *a, **kw: None
    if module == "consensus_ingestion":
        # Isolate the normal ingestion path from automatic legacy repair.
        proof["cursor"]["end_boundary_policy"] = END_BOUNDARY_POLICY
        sync(runner, datasets=(INDICATOR,))
        assert runner.state.events[(INDICATOR, key)]["cursor"]["statistics"] == ZERO_STATISTICS
    else:
        repair_completed_boundaries(runner, DAY, DAY)
        repaired = runner.state.events[(INDICATOR, key)]["cursor"]
        assert repaired["end_boundary_policy"] == END_BOUNDARY_POLICY
        assert repaired["request_id"] == request_id
        assert repaired["boundary_repair"]["statistics"] == ZERO_STATISTICS
        count = runner.client.consensus_data.call_count
        repair_completed_boundaries(runner, DAY, DAY)
        assert runner.client.consensus_data.call_count == count
    pd.testing.assert_frame_equal(before, runner.storage.final[INDICATOR])
    assert not runner.storage.stages


def test_empty_repair_statistics_failure_resumes_without_refetching(runner, monkeypatch):
    sync(runner, datasets=(INDICATOR,))
    before = runner.storage.final[INDICATOR].copy()
    key, proof = legacy_proofs(runner)
    request_id = proof["cursor"]["request_id"]
    monkeypatch.setattr("ricequant_integration.consensus_boundary_repair.ConsensusStorage", EmptyQueryConsensusStorage)
    runner.client.consensus_data.side_effect = lambda *a, **kw: None
    with monkeypatch.context() as old_code:
        old_code.setattr("ricequant_integration.consensus_boundary_repair.value_statistics",
                         lambda frame, fields: frame[list(fields)])
        with pytest.raises(KeyError):
            repair_completed_boundaries(runner, DAY, DAY)
    work = next(e for (d, k), e in runner.state.events.items()
                if d == INDICATOR and k.startswith("consensus_boundary_repair:"))
    assert work["status"] == "partial" and work["cursor"]["downloaded"] is True
    assert work["cursor"]["last_id"] == IDS[-1]
    assert "end_boundary_policy" not in runner.state.events[(INDICATOR, key)]["cursor"]
    assert runner.storage.stages
    calls = runner.client.consensus_data.call_count
    runner.client.consensus_data.side_effect = AssertionError("must reuse downloaded empty stage")
    repair_completed_boundaries(runner, DAY, DAY)
    repaired = runner.state.events[(INDICATOR, key)]["cursor"]
    assert runner.client.consensus_data.call_count == calls
    assert repaired["request_id"] == request_id
    assert repaired["boundary_repair"]["statistics"] == ZERO_STATISTICS
    pd.testing.assert_frame_equal(before, runner.storage.final[INDICATOR])
    assert not runner.storage.stages


def test_summary_whitespace_changes_keep_the_latest_raw_record(caplog):
    old=raw(INDICATOR,summary="     unchanged text",rice_create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=10))
    new=raw(INDICATOR,summary="    unchanged text",rice_create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=23),
            create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=22),create_time=pd.Timestamp(DAY)+pd.Timedelta(hours=21))
    f=consensus_frame(INDICATOR,pd.concat([new,old]),"b",IDS,DAY,DAY)
    assert len(f)==2 and f.summary.eq("    unchanged text").all()
    assert f.rice_create_tm.dt.hour.eq(23).all()
    assert "consensus_latest_source_record_selected" in caplog.text
    # Reversing input order must not change selection or stored source hash.
    g=consensus_frame(INDICATOR,pd.concat([old,new]),"c",IDS,DAY,DAY)
    assert f._record_hash.tolist()==g._record_hash.tolist()


@pytest.mark.parametrize("changes",[
    {"net_profit_t":2.5},{"net_profit_t":None},{"net_profit_t":float("inf")},
    {"summary":"different text"},{"summary":"same  text"},
    {"chg_reason_t":"different reason"},{"share_cap_chg_date":DAY-timedelta(days=1)},
])
def test_substantive_changes_keep_the_complete_latest_source_record(changes):
    old=raw(INDICATOR,summary="same text",rice_create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=10))
    new=raw(INDICATOR,summary="same text",rice_create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=23))
    for k,v in changes.items():new[k]=float("nan") if k=="net_profit_t" and v is None else v
    selected=consensus_frame(INDICATOR,pd.concat([old,new]),"b",IDS,DAY,DAY)
    expected=consensus_frame(INDICATOR,new,"b",IDS,DAY,DAY)
    pd.testing.assert_frame_equal(selected.drop(columns=list(METADATA)),expected.drop(columns=list(METADATA)))


def test_receipt_ties_are_not_arbitrarily_resolved():
    old=raw(INDICATOR,summary=" same text")
    new=raw(INDICATOR,summary="  same text")
    with pytest.raises(ValueError,match="ambiguous latest receipt"):
        consensus_frame(INDICATOR,pd.concat([old,new]),"b",IDS,DAY,DAY)


def test_inclusive_ingestion_end_day_and_boundary_trimming():
    rq=Mock()
    late=raw(INDICATOR,rice_create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=23,minutes=59,seconds=59))
    tomorrow=raw(INDICATOR,days=[DAY+timedelta(days=1)],
                 rice_create_tm=pd.Timestamp(DAY+timedelta(days=1)))
    rq.consensus.get_indicator.return_value=pd.concat([late,tomorrow])
    result=RqDataClient("t",rq).consensus_data(INDICATOR,IDS,DAY,DAY)
    assert rq.consensus.get_indicator.call_args.kwargs["end_date"]==DAY+timedelta(days=1)
    f=consensus_frame(INDICATOR,result,"b",IDS,DAY,DAY)
    assert len(f)==2 and f.rice_create_tm.dt.day.eq(DAY.day).all()
    RqDataClient("t",rq).consensus_data(INDICATOR,IDS,DAY,DAY,date_rule="rpt_dt")
    assert rq.consensus.get_indicator.call_args.kwargs["end_date"]==DAY


@pytest.mark.parametrize("bad",["fields","instrument","missing_time","early","far_future"])
def test_trim_does_not_hide_unexpected_response(bad):
    rq=Mock()
    r=raw(INDICATOR,days=[DAY+timedelta(days=1)])
    if bad=="fields":r["unknown"]=1
    elif bad=="instrument":r=raw(INDICATOR,ids=["600000.XSHG"],days=[DAY+timedelta(days=1)])
    elif bad=="missing_time":r["rice_create_tm"]=None
    elif bad=="early":r["rice_create_tm"]=pd.Timestamp(DAY-timedelta(days=1))
    else:r["rice_create_tm"]=pd.Timestamp(DAY+timedelta(days=2))
    rq.consensus.get_indicator.return_value=r
    with pytest.raises(ValueError):
        result=RqDataClient("t",rq).consensus_data(INDICATOR,IDS,DAY,DAY)
        consensus_frame(INDICATOR,result,"b",IDS,DAY,DAY)


def legacy_proofs(r):
    for (d,k),e in r.state.events.items():
        if d==INDICATOR and k.startswith("consensus:"):
            e["cursor"].pop("end_boundary_policy",None)
    return next((k,e) for (d,k),e in r.state.events.items() if d==INDICATOR and k.startswith("consensus:"))


def test_completed_repair_adds_missing_keys_without_regressing_newer_receipts(runner):
    sync(runner,datasets=(INDICATOR,))
    key,proof=legacy_proofs(runner)
    request_id=proof["cursor"]["request_id"]
    f=runner.storage.final[INDICATOR]
    f.loc[f.order_book_id.eq(IDS[0]),"rice_create_tm"]=pd.Timestamp(DAY+timedelta(days=1),tz="Asia/Shanghai")
    f.loc[f.order_book_id.eq(IDS[0]),"net_profit_t"]=9.9
    runner.storage.final[INDICATOR]=f.loc[f.order_book_id.eq(IDS[0])].copy()
    repair_completed_boundaries(runner,DAY,DAY)
    assert runner.state.events[(INDICATOR,key)]["cursor"]["end_boundary_policy"]==END_BOUNDARY_POLICY
    assert runner.state.events[(INDICATOR,key)]["cursor"]["request_id"]==request_id
    f=runner.storage.final[INDICATOR]
    assert len(f)==2 and f.loc[f.order_book_id.eq(IDS[0]),"net_profit_t"].iloc[0]==9.9
    count=runner.client.consensus_data.call_count
    repair_completed_boundaries(runner,DAY,DAY)
    assert runner.client.consensus_data.call_count==count and not runner.storage.stages


def test_completed_boundary_quota_resume_does_not_certify_partial_repair(runner):
    sync(runner,datasets=(INDICATOR,))
    key,proof=legacy_proofs(runner)
    original=runner.client.consensus_data.side_effect
    runner.client.consensus_data.side_effect=[raw(INDICATOR,[IDS[0]]),QuotaPaused("quota")]
    with pytest.raises(QuotaPaused):repair_completed_boundaries(runner,DAY,DAY)
    assert "end_boundary_policy" not in runner.state.events[(INDICATOR,key)]["cursor"]
    runner.client.consensus_data.side_effect=original
    repair_completed_boundaries(runner,DAY,DAY)
    assert runner.client.consensus_data.call_count==5 and not runner.storage.stages


def test_partial_stage_end_day_supplement_keeps_earlier_days_and_original_cursor(runner):
    start=DAY-timedelta(days=2)
    original=runner.client.consensus_data.side_effect
    runner.client.consensus_data.side_effect=[raw(INDICATOR,[IDS[0]],days=[start]),QuotaPaused("quota")]
    with pytest.raises(QuotaPaused):sync(runner,start=start,datasets=(INDICATOR,))
    work=next(e for (d,k),e in runner.state.events.items() if k.startswith("work:"))
    work["cursor"].pop("end_boundary_policy",None)
    runner.client.consensus_data.side_effect=original
    sync(runner,start=start,datasets=(INDICATOR,))
    calls=runner.client.consensus_data.call_args_list
    assert calls[2].args[1:4]==([IDS[0]],DAY,DAY)
    assert calls[3].args[1:4]==([IDS[1]],start,DAY)
    f=runner.storage.final[INDICATOR]
    assert len(f)==3
    assert set(f.loc[f.order_book_id.eq(IDS[0]),"report_date"])=={start,DAY}


def test_completed_proof_ack_failure_is_recovered_without_repeating_api(runner):
    sync(runner,datasets=(INDICATOR,))
    key,proof=legacy_proofs(runner)
    event=runner.state.coverage_event
    fail=True
    def fail_work(spec,k,status,**kw):
        nonlocal fail
        if k.startswith("consensus_boundary_repair:") and status=="complete" and fail:
            fail=False
            raise RuntimeError("ack lost")
        return event(spec,k,status,**kw)
    runner.state.coverage_event=fail_work
    with pytest.raises(RuntimeError):repair_completed_boundaries(runner,DAY,DAY)
    assert runner.state.events[(INDICATOR,key)]["cursor"]["end_boundary_policy"]==END_BOUNDARY_POLICY
    calls=runner.client.consensus_data.call_count
    repair_completed_boundaries(runner,DAY,DAY)
    assert runner.client.consensus_data.call_count==calls and not runner.storage.stages
