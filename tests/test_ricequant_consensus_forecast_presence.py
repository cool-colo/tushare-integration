"""Independent forecast/target responses, explicit NULLs, and resumability."""
from copy import deepcopy

import numpy as np
import pandas as pd
import pytest

from ricequant_integration.consensus_response import FORECAST_PRESENT, FORECAST_FIELDS, TARGET_PRESENT
from ricequant_integration.consensus_sources import COMP, CONSENSUS_SOURCES
from ricequant_integration.consensus_transform import restore_unreturned_comp_groups
from ricequant_integration.quota import QuotaPaused
from ricequant_integration.transform import _record_hash
from tests.test_ricequant_consensus import raw, runner, sync, DAY, IDS
from tests.test_ricequant_consensus_target_presence import native, normalise


def target_only(ids=IDS, value=None, **changes):
    return raw(COMP,ids=ids,report_range=3,report_year_t=None,con_targ_price=value,
               **changes).drop(columns=list(FORECAST_FIELDS))


def test_whole_forecast_group_absent_is_not_explicit_null():
    frame=normalise(target_only())
    assert len(frame)==2 and frame[FORECAST_PRESENT].eq(0).all() and frame[TARGET_PRESENT].eq(1).all()
    assert frame[list(FORECAST_FIELDS)].isna().all().all() and frame.report_year_t.isna().all()
    explicit=normalise(raw(COMP,report_range=3,**{name:None for name in FORECAST_FIELDS},
                           report_year_t=None,con_targ_price=None))
    assert explicit[FORECAST_PRESENT].eq(1).all()
    assert frame._record_hash.tolist()==explicit._record_hash.tolist()


@pytest.mark.parametrize("missing",[FORECAST_FIELDS[:1],FORECAST_FIELDS[:-1]])
def test_partial_forecast_columns_still_rejected(missing):
    with pytest.raises(ValueError,match="missing forecast columns"):
        normalise(raw(COMP,report_range=3).drop(columns=list(missing)))


@pytest.mark.parametrize("value",[None,np.nan,0.,17.,np.inf,-np.inf])
def test_native_mixed_response_preserves_each_keys_group_presence(native,value):
    forecast=raw(COMP,ids=[IDS[0]],report_range=3).drop(columns="con_targ_price").reset_index().to_dict("records")
    targets=target_only(ids=[IDS[1]],value=value).reset_index().to_dict("records")
    frame=normalise(native[0](forecast+targets))
    assert frame[FORECAST_PRESENT].tolist()==[1,0] and frame[TARGET_PRESENT].tolist()==[0,1]
    assert frame[list(FORECAST_FIELDS)].iloc[0].eq(1.25).all()
    assert frame[list(FORECAST_FIELDS)].iloc[1].isna().all()
    if pd.isna(value):assert pd.isna(frame.con_targ_price.iloc[1])
    else:assert frame.con_targ_price.iloc[1]==value


def test_native_partial_per_key_not_hidden_by_other_keys_complete_grid(native):
    complete=raw(COMP,ids=[IDS[0]],report_range=3).reset_index().to_dict("records")
    partial=target_only(ids=[IDS[1]]).reset_index().to_dict("records")
    partial[0][FORECAST_FIELDS[0]]=None
    with pytest.raises(ValueError,match="partial forecast columns"):
        native[0](complete+partial)


def test_native_reserved_forecast_marker_rejected(native):
    with pytest.raises(ValueError,match="reserved"):
        native[0]([{"order_book_id":IDS[0],"date":DAY,FORECAST_PRESENT:1}])


@pytest.mark.parametrize("marker",[None,2,-1,"0"])
def test_invalid_forecast_presence_marker_rejected(marker):
    with pytest.raises(ValueError,match="invalid forecast presence"):
        normalise(target_only().assign(**{FORECAST_PRESENT:marker}))


def test_marker_does_not_hide_value_missing_columns_or_no_groups():
    with pytest.raises(ValueError,match="unreturned forecast has a value"):
        normalise(raw(COMP,report_range=3).assign(**{FORECAST_PRESENT:0}))
    with pytest.raises(ValueError,match="marked returned"):
        normalise(target_only().assign(**{FORECAST_PRESENT:1}))
    with pytest.raises(ValueError,match="no returned"):
        normalise(target_only().drop(columns="con_targ_price"))
    with pytest.raises(ValueError,match="columns"):
        normalise(target_only().drop(columns="report_year_t"))
    with pytest.raises(ValueError,match="columns"):
        normalise(target_only().assign(unknown=1))


def test_absent_and_explicit_null_forecast_duplicates_not_conflated():
    absent=raw(COMP,report_range=3,**{name:None for name in FORECAST_FIELDS}).assign(**{FORECAST_PRESENT:0})
    explicit=absent.assign(**{FORECAST_PRESENT:1})
    with pytest.raises(ValueError,match="conflicting consensus forecast presence"):
        normalise(pd.concat([absent,explicit]))


@pytest.mark.parametrize("target",[None,0.,17.,np.inf])
def test_restore_preserves_forecasts_and_year_but_applies_returned_target(target,caplog):
    incoming=normalise(target_only(value=target,rice_create_tm="2021-04-14T15:56:51"))
    old=normalise(raw(COMP,ids=[IDS[0]],report_range=3,report_year_t=2014,con_targ_price=42.))
    different_range=old.copy();different_range["report_range"]=0;different_range["order_book_id"]=IDS[1]
    result=restore_unreturned_comp_groups(incoming,pd.concat([old,different_range],ignore_index=True))
    assert result[list(FORECAST_FIELDS)].iloc[0].eq(1.25).all() and result.report_year_t.iloc[0]==2014
    assert result[list(FORECAST_FIELDS)].iloc[1].isna().all() and pd.isna(result.report_year_t.iloc[1])
    assert result.con_targ_price.isna().all() if target is None else result.con_targ_price.eq(target).all()
    assert result.rice_create_tm.eq(pd.Timestamp("2021-04-14T15:56:51",tz="Asia/Shanghai")).all()
    assert FORECAST_PRESENT not in result and TARGET_PRESENT not in result
    assert result._record_hash.tolist()==[_record_hash(row) for row in result.to_dict("records")]
    assert "retained_report_years=1" in caplog.text


def test_both_kinds_of_partial_row_can_share_one_publication():
    forecast=raw(COMP,ids=[IDS[0]],report_range=3,comp_con_eps_t1=8.).drop(columns="con_targ_price")
    forecast=normalise(forecast,ids=[IDS[0]])
    target=normalise(target_only(ids=[IDS[1]],value=17.),ids=[IDS[1]])
    incoming=pd.concat([forecast,target],ignore_index=True)
    old=normalise(raw(COMP,report_range=3,report_year_t=2014,con_targ_price=42.))
    result=restore_unreturned_comp_groups(incoming,old)
    assert result.con_targ_price.tolist()==[42.,17.]
    assert result.comp_con_eps_t1.tolist()==[8.,1.25] and result.report_year_t.tolist()==[2015,2014]


@pytest.mark.parametrize("failure",["quota","replace","checkpoint"])
def test_forecast_absence_resumes_without_refetch_and_reads_latest_ods(runner,failure):
    sync(runner,datasets=(COMP,),ranges=[0,3])
    runner.client.consensus_data.reset_mock()
    if failure=="quota":
        runner.client.consensus_data.side_effect=[target_only(ids=[IDS[0]]),QuotaPaused("quota")]
    else:
        runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:target_only(ids=ids)
        if failure=="replace":runner.storage.fail=True
        else:runner.state.fail=True
    with pytest.raises((QuotaPaused,RuntimeError)):
        sync(runner,datasets=(COMP,),ranges=[3])
    saved=deepcopy(runner.storage.stages)
    assert any(frame[FORECAST_PRESENT].eq(0).any() for frame in saved.values())
    old=runner.storage.final[COMP]
    same_range=old.report_range.eq(3)
    old.loc[same_range,"comp_con_eps_t1"]=8.
    old.loc[same_range,"report_year_t"]=2014
    old.loc[same_range,"con_targ_price"]=42.
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:target_only(ids=ids)
    sync(runner,datasets=(COMP,),ranges=[3])
    final=runner.storage.final[COMP]
    assert len(final)==4 and not final.duplicated(list(CONSENSUS_SOURCES[COMP].keys)).any()
    selected=final.loc[final.report_range.eq(3)]
    assert selected.comp_con_eps_t1.eq(8.).all() and selected.report_year_t.eq(2014).all()
    assert selected.con_targ_price.isna().all()
    assert final.loc[final.report_range.eq(0),"comp_con_eps_t1"].eq(1.25).all()
    assert runner.client.consensus_data.call_count==(3 if failure=="quota" else 2)
    assert not runner.storage.stages and FORECAST_PRESENT not in final and TARGET_PRESENT not in final


def test_explicit_null_forecast_group_overwrites_values_and_baseline_year(runner):
    sync(runner,datasets=(COMP,),ranges=[3])
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:raw(
        COMP,ids=ids,report_range=3,**{name:None for name in FORECAST_FIELDS},report_year_t=None,con_targ_price=17.)
    sync(runner,datasets=(COMP,),ranges=[3])
    final=runner.storage.final[COMP]
    assert final[list(FORECAST_FIELDS)].isna().all().all() and final.report_year_t.isna().all()
    assert final.con_targ_price.eq(17.).all()


def test_new_target_only_rows_preserve_no_invented_forecast_or_year(runner):
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:target_only(ids=ids,value=17.)
    sync(runner,datasets=(COMP,),ranges=[3])
    final=runner.storage.final[COMP]
    assert len(final)==2 and final[list(FORECAST_FIELDS)].isna().all().all()
    assert final.report_year_t.isna().all() and final.con_targ_price.eq(17.).all()


def test_legacy_target_marker_stage_keeps_rows_hashes_and_cursor_on_upgrade(runner):
    sync(runner,datasets=(COMP,),ranges=[3])
    runner.client.consensus_data.reset_mock()
    first=raw(COMP,ids=[IDS[0]],report_range=3,comp_con_eps_t1=8.).drop(columns="con_targ_price")
    runner.client.consensus_data.side_effect=[first,QuotaPaused("quota")]
    with pytest.raises(QuotaPaused):sync(runner,datasets=(COMP,),ranges=[3])
    stage=next(iter(runner.storage.stages))
    before=runner.storage.stages[stage].drop(columns=FORECAST_PRESENT)
    runner.storage.stages[stage]=before.copy()
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:target_only(ids=ids,value=17.)
    sync(runner,datasets=(COMP,),ranges=[3])
    assert runner.client.consensus_data.call_count==3
    final=runner.storage.final[COMP].sort_values("order_book_id")
    assert final.comp_con_eps_t1.tolist()==[8.,1.25] and final.con_targ_price.tolist()==[1.25,17.]
    assert not runner.storage.stages


def test_isolated_verifier_requires_explicit_switch(monkeypatch):
    monkeypatch.delenv("RICEQUANT_FORECAST_VERIFY_ISOLATED",raising=False)
    from scripts.verify_ricequant_consensus_forecast_presence import main
    with pytest.raises(SystemExit,match="disposable ClickHouse"):
        main()


def test_value_verifier_compares_nullable_years_without_nan_list_inequality():
    from scripts.verify_ricequant_consensus import assert_values
    from scripts.verify_ricequant_consensus_target_presence import rehash
    expected=normalise(target_only())
    expected.loc[0,"report_year_t"]=2018
    actual=expected.copy();actual["report_year_t"]=actual.report_year_t.astype("float64")
    assert_values(expected,actual,COMP)
    assert rehash(expected)._record_hash.tolist()==rehash(actual)._record_hash.tolist()
