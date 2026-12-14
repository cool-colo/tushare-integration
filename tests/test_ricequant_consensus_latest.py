"""Whole latest source-record selection; no field-level filling or invented PIT."""
from datetime import date

import pandas as pd
import pytest

from ricequant_integration.consensus_sources import CONSENSUS_SOURCES, INDICATOR, COMP
from ricequant_integration.consensus_transform import consensus_frame
from ricequant_integration.quota import QuotaPaused
from ricequant_integration.transform import METADATA
from tests.test_ricequant_consensus import raw as raw_fixture, runner, sync, DAY, IDS


def raw(dataset, *args, **kwargs):
    frame=raw_fixture(dataset,*args,**kwargs)
    # Match SDK typed NULL columns instead of pandas object-only test inputs.
    for column in CONSENSUS_SOURCES[dataset].columns:
        if column.name not in frame:
            continue
        if "Float64" in column.sql_type and frame[column.name].isna().all():
            frame[column.name]=frame[column.name].astype("float64")
        elif "Date" in column.sql_type:
            frame[column.name]=pd.to_datetime(frame[column.name],format="ISO8601")
    return frame


def normalise(source, *, axis="rice_create_tm"):
    return consensus_frame(INDICATOR,source,"latest-test",IDS,DAY,DAY,axis=axis)


@pytest.mark.parametrize("reverse",[False,True])
def test_whole_latest_record_keeps_nulls_and_does_not_fill_from_older_fields(reverse,caplog):
    old=raw(INDICATOR,net_profit_t=2.5,eps_t=None,summary="old text",
            rice_create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=10))
    new=raw(INDICATOR,net_profit_t=None,eps_t=3.5,summary="new raw text\n  ",
            rice_create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=23))
    selected=normalise(pd.concat([new,old] if reverse else [old,new]))
    expected=normalise(new)
    pd.testing.assert_frame_equal(selected.drop(columns=list(METADATA)),expected.drop(columns=list(METADATA)))
    assert selected.net_profit_t.isna().all() and selected.eps_t.eq(3.5).all()
    assert selected.summary.eq("new raw text\n  ").all()
    assert "discarded_rows=1" in caplog.text and "net_profit_t" in caplog.text


def test_bxjc_202112_source_identity_selects_latest_null_prediction():
    day=date(2021,12,27)
    code="000786.XSHE"
    common=dict(fiscal_year=2021,institute="中银国际证券",author="陈浩武",data_source=1,
                report_main_id="",report_title="建材行业周报：持续推荐基建端的水泥与早周期板块")
    old=raw(INDICATOR,ids=[code],days=[day],**common,net_profit_t=3801392644.5,eps_t=2.25,
            share_cap_chg_date=date(2021,6,30),grade_coef=1.,targ_price=41.2003,
            rice_create_tm="2021-12-27T22:22:02",create_tm="2021-12-27T22:22:02",
            create_time="2021-12-27T18:20:08",summary="第一段。第二段。")
    new=raw(INDICATOR,ids=[code],days=[day],**common,net_profit_t=None,eps_t=None,
            share_cap_chg_date=None,grade_coef=None,targ_price=None,
            rice_create_tm="2021-12-28T10:41:31",create_tm="2021-12-28T10:41:30",
            create_time="2021-12-28T11:20:59",summary="第一段。\n　　第二段。")
    frame=consensus_frame(INDICATOR,pd.concat([new,old]),"bxjc",[code],date(2021,12,1),date(2021,12,31))
    assert len(frame)==1
    assert frame.report_key.iloc[0]=="bb4beb97ab95f60cea707d6d47d6eeec038bd5ee2bb06281d1cb687abc5b15b5"
    assert frame[["net_profit_t","eps_t","share_cap_chg_date","grade_coef","targ_price"]].isna().all().all()
    assert frame.rice_create_tm.iloc[0]==pd.Timestamp("2021-12-28T10:41:31",tz="Asia/Shanghai")
    assert frame.summary.iloc[0]==new.summary.iloc[0]


@pytest.mark.parametrize("changed",[{"net_profit_t":2.5},{"summary":"different"},
                                    {"create_time":pd.Timestamp(DAY)+pd.Timedelta(hours=22)}])
def test_conflicting_latest_receipt_ties_still_fail(changed):
    with pytest.raises(ValueError,match="ambiguous latest receipt"):
        normalise(pd.concat([raw(INDICATOR),raw(INDICATOR,**changed)]))


def test_identical_latest_ties_are_safe_even_with_older_conflicting_values():
    old=raw(INDICATOR,net_profit_t=2.5,rice_create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=10))
    new=raw(INDICATOR,net_profit_t=None)
    selected=normalise(pd.concat([old,new,new]))
    assert len(selected)==2 and selected.net_profit_t.isna().all()


def test_earlier_ties_do_not_override_a_unique_latest_record():
    old=raw(INDICATOR,net_profit_t=2.5,rice_create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=10))
    other=old.copy();other["net_profit_t"]=3.5
    latest=raw(INDICATOR,net_profit_t=None)
    selected=normalise(pd.concat([old,other,latest]))
    assert len(selected)==2 and selected.net_profit_t.isna().all()


@pytest.mark.parametrize("both_missing",[False,True])
def test_conflicting_missing_receipts_are_not_sorted_by_other_times(both_missing):
    old=raw(INDICATOR,rice_create_tm=None,create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=23))
    new=raw(INDICATOR,net_profit_t=2.5,rice_create_tm=None if both_missing else pd.Timestamp(DAY),
            create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=1))
    with pytest.raises(ValueError,match="missing source receipt time"):
        normalise(pd.concat([old,new]),axis="rpt_dt")


def test_exact_duplicate_unknown_receipts_do_not_need_ordering():
    one=raw(INDICATOR,rice_create_tm=None)
    assert len(normalise(pd.concat([one,one]),axis="rpt_dt"))==2


def test_invalid_older_source_values_are_not_hidden_by_latest_selection():
    old=raw(INDICATOR,net_profit_t="not-a-number",rice_create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=10))
    with pytest.raises(ValueError):
        normalise(pd.concat([old,raw(INDICATOR)]))


def test_aggregate_consensus_conflicts_are_unchanged():
    source=pd.concat([raw(COMP),raw(COMP,comp_con_eps_t1=2.5)])
    with pytest.raises(ValueError,match="conflicting"):
        consensus_frame(COMP,source,"aggregate",IDS,DAY,DAY)


def test_source_selection_does_not_change_schema_or_business_identity():
    original=normalise(raw(INDICATOR))
    old=raw(INDICATOR,rice_create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=10))
    current=normalise(pd.concat([old,raw(INDICATOR,net_profit_t=None)]))
    assert list(current.columns)==list(original.columns)
    assert current.report_key.tolist()==original.report_key.tolist()
    assert not current.duplicated(list(CONSENSUS_SOURCES[INDICATOR].keys)).any()


def test_selected_latest_rows_survive_quota_resume_without_repeating_completed_batch(runner):
    def response(ids):
        old=raw(INDICATOR,ids=ids,net_profit_t=2.5,rice_create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=10))
        new=raw(INDICATOR,ids=ids,net_profit_t=None)
        return pd.concat([old,new])
    runner.client.consensus_data.side_effect=[response([IDS[0]]),QuotaPaused("quota")]
    with pytest.raises(QuotaPaused):
        sync(runner,datasets=(INDICATOR,))
    work=next(e for (d,k),e in runner.state.events.items() if d==INDICATOR and k.startswith("work:"))
    assert work["cursor"]["last_id"]==IDS[0] and runner.storage.stages
    runner.client.consensus_data.side_effect=lambda dataset,ids,*a,**kw:response(ids)
    sync(runner,datasets=(INDICATOR,))
    assert runner.client.consensus_data.call_count==3
    assert len(runner.storage.final[INDICATOR])==2
    assert runner.storage.final[INDICATOR].net_profit_t.isna().all()
    assert not runner.storage.stages


def test_latest_verifier_requires_explicit_isolated_switch(monkeypatch):
    monkeypatch.delenv("RICEQUANT_LATEST_VERIFY_ISOLATED",raising=False)
    from scripts.verify_ricequant_consensus_latest import main
    with pytest.raises(SystemExit,match="127.0.0.1:18123"):
        main()
