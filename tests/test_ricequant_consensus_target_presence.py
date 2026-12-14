"""Absent target-price keys, explicit NULLs, and stable resumable stages."""
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import Mock

import numpy as np
import pandas as pd
import pytest
import rqdatac.services.consensus as sdk

from ricequant_integration.client import RqDataClient
from ricequant_integration.consensus_response import TARGET_PRESENT, native_comp3_frame
from ricequant_integration.consensus_sources import COMP, CONSENSUS_SOURCES, COMP3_FIELDS
from ricequant_integration.consensus_transform import consensus_frame, restore_unreturned_target_prices
from ricequant_integration.quota import QuotaPaused
from ricequant_integration.transform import _record_hash, METADATA
from tests.test_ricequant_consensus import raw, runner, sync, DAY, IDS


def normalise(source, ids=IDS):
    return consensus_frame(COMP,source,"target-presence",ids,DAY,DAY,report_range=3)


@pytest.fixture
def native(monkeypatch):
    rpc=Mock()
    monkeypatch.setattr(sdk,"get_client",lambda:rpc)
    monkeypatch.setattr(sdk,"ensure_order_book_ids",lambda ids,**kw:ids)
    def fetch(records):
        rpc.execute.return_value=records
        return native_comp3_frame(SimpleNamespace(__version__="3.8.1"),IDS,COMP3_FIELDS,DAY,DAY)
    return fetch,rpc


def test_missing_whole_target_column_is_narrowly_accepted(caplog):
    source=raw(COMP,report_range=3).drop(columns="con_targ_price")
    frame=normalise(source)
    assert len(frame)==2 and frame[TARGET_PRESENT].eq(0).all()
    assert frame.con_targ_price.isna().all()
    expected=normalise(raw(COMP,report_range=3,con_targ_price=None))
    assert expected[TARGET_PRESENT].eq(1).all()
    assert frame._record_hash.tolist()==expected._record_hash.tolist()
    with pytest.raises(ValueError,match="columns"):
        normalise(source.drop(columns="comp_con_eps_t1"))
    with pytest.raises(ValueError,match="columns"):
        consensus_frame(COMP,raw(COMP).drop(columns="con_targ_price"),"b",IDS,DAY,DAY)


@pytest.mark.parametrize("value",[None,np.nan,0.,1.25,np.inf,-np.inf])
def test_native_union_keeps_per_key_absence_and_explicit_value(native,value):
    records=raw(COMP,report_range=3).drop(columns="con_targ_price").reset_index().to_dict("records")
    records.append({"order_book_id":IDS[1],"date":DAY,"con_targ_price":value})
    frame=normalise(native[0](records))
    assert frame[TARGET_PRESENT].tolist()==[0,1]
    assert pd.isna(frame.con_targ_price.iloc[0])
    if pd.isna(value): assert pd.isna(frame.con_targ_price.iloc[1])
    else: assert frame.con_targ_price.iloc[1]==value
    native[1].execute.assert_called_once_with("consensus.get_comp_indicators",IDS,20150105,20150105,
                                            list(COMP3_FIELDS),report_range=3,market="cn")


def test_native_no_target_subresponse_does_not_hide_forecasts(native):
    records=raw(COMP,report_range=3).drop(columns="con_targ_price").reset_index().to_dict("records")
    frame=normalise(native[0](records))
    assert frame.comp_con_eps_t1.eq(1.25).all() and frame[TARGET_PRESENT].eq(0).all()


@pytest.mark.parametrize("records",[None,[]])
def test_native_empty_response_creates_no_records(native,records):
    assert native[0](records) is None


@pytest.mark.parametrize("records",[{},[None],[{"order_book_id":IDS[0]}],
                                     [{"order_book_id":IDS[0],"date":DAY,TARGET_PRESENT:0}]])
def test_native_malformed_response_rejected(native,records):
    with pytest.raises(ValueError):native[0](records)


def test_native_matches_sdk_first_key_union_without_mutating_source(native):
    records=raw(COMP,report_range=3,con_targ_price=None).reset_index().to_dict("records")
    records.append({"order_book_id":IDS[0],"date":DAY,"con_targ_price":99.})
    saved=deepcopy(records)
    frame=normalise(native[0](records))
    assert records==saved and frame[TARGET_PRESENT].eq(1).all()
    assert frame.con_targ_price.isna().all()


def test_client_uses_native_only_for_range3(native):
    native[1].execute.return_value=raw(COMP,report_range=3).reset_index().to_dict("records")
    rq=SimpleNamespace(__version__="3.8.1",consensus=Mock())
    client=RqDataClient("unused",rq)
    assert TARGET_PRESENT in client.consensus_data(COMP,IDS,DAY,DAY,report_range=3)
    rq.consensus.get_comp_indicators.assert_not_called()
    client.consensus_data(COMP,IDS,DAY,DAY,report_range=0)
    rq.consensus.get_comp_indicators.assert_called_once()
    with pytest.raises(RuntimeError,match="3.8.1"):
        native_comp3_frame(SimpleNamespace(__version__="3.9.0"),IDS,COMP3_FIELDS,DAY,DAY)


@pytest.mark.parametrize("marker",[None,2,-1,"0"])
def test_invalid_marker_rejected(marker):
    with pytest.raises(ValueError,match="presence"):
        normalise(raw(COMP,report_range=3).assign(**{TARGET_PRESENT:marker}))


def test_marker_cannot_hide_values_or_unknown_columns():
    with pytest.raises(ValueError,match="unreturned"):
        normalise(raw(COMP,report_range=3).assign(**{TARGET_PRESENT:0}))
    with pytest.raises(ValueError,match="marked returned"):
        normalise(raw(COMP,report_range=3).drop(columns="con_targ_price").assign(**{TARGET_PRESENT:1}))
    with pytest.raises(ValueError,match="columns"):
        normalise(raw(COMP,report_range=3).assign(unknown=1))


def test_absent_and_explicit_null_duplicate_keys_are_not_conflated():
    absent=raw(COMP,report_range=3,con_targ_price=None).assign(**{TARGET_PRESENT:0})
    explicit=absent.assign(**{TARGET_PRESENT:1})
    with pytest.raises(ValueError,match="conflicting.*presence"):
        normalise(pd.concat([absent,explicit]))


def test_restore_preserves_same_key_not_other_range_and_rehashes_business_values(caplog):
    incoming=normalise(raw(COMP,report_range=3).drop(columns="con_targ_price"))
    old=normalise(raw(COMP,ids=[IDS[0]],report_range=3,con_targ_price=42.))
    other=consensus_frame(COMP,raw(COMP,ids=[IDS[1]],con_targ_price=99.),"other",IDS,DAY,DAY)
    result=restore_unreturned_target_prices(incoming,pd.concat([old,other],ignore_index=True))
    assert result.con_targ_price.iloc[0]==42. and pd.isna(result.con_targ_price.iloc[1])
    assert TARGET_PRESENT not in result
    assert result._record_hash.tolist()==[_record_hash(row) for row in result.to_dict("records")]
    expected=normalise(raw(COMP,report_range=3,con_targ_price=42.))
    assert result._record_hash.iloc[0]==expected._record_hash.iloc[0]
    assert "retained_non_null_values=1" in caplog.text
    with pytest.raises(ValueError,match="only unreturned"):
        restore_unreturned_target_prices(old,old)


@pytest.mark.parametrize("failure",["quota","replace","checkpoint"])
def test_absence_survives_resume_and_resolves_against_latest_published_value(runner,failure):
    sync(runner,datasets=(COMP,),ranges=[0,3])
    runner.client.consensus_data.reset_mock()
    def absent(ids): return raw(COMP,ids=ids,report_range=3,comp_con_eps_t1=8.).drop(columns="con_targ_price")
    if failure=="quota":
        runner.client.consensus_data.side_effect=[absent([IDS[0]]),QuotaPaused("quota")]
    else:
        runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:absent(ids)
        if failure=="replace":runner.storage.fail=True
        else:runner.state.fail=True
    with pytest.raises((QuotaPaused,RuntimeError)):
        sync(runner,datasets=(COMP,),ranges=[3])
    saved=deepcopy(runner.storage.stages)
    assert any(TARGET_PRESENT in f and f[TARGET_PRESENT].eq(0).any() for f in saved.values())
    latest=runner.storage.final[COMP].report_range.eq(3)
    runner.storage.final[COMP].loc[latest,"con_targ_price"]=77.
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:absent(ids)
    sync(runner,datasets=(COMP,),ranges=[3])
    final=runner.storage.final[COMP]
    assert len(final)==4 and not final.duplicated(list(CONSENSUS_SOURCES[COMP].keys)).any()
    assert final.loc[final.report_range.eq(3),"con_targ_price"].eq(77.).all()
    assert final.loc[final.report_range.eq(3),"comp_con_eps_t1"].eq(8.).all()
    assert final.loc[final.report_range.eq(0),"con_targ_price"].eq(1.25).all()
    assert runner.client.consensus_data.call_count==(3 if failure=="quota" else 2)
    assert not runner.storage.stages and TARGET_PRESENT not in final


def test_explicit_null_still_overwrites_target_price(runner):
    sync(runner,datasets=(COMP,),ranges=[3])
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:raw(COMP,ids=ids,report_range=3,con_targ_price=None)
    sync(runner,datasets=(COMP,),ranges=[3])
    assert runner.storage.final[COMP].con_targ_price.isna().all()


def test_new_rows_without_target_price_remain_null(runner):
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:raw(COMP,ids=ids,report_range=3).drop(columns="con_targ_price")
    sync(runner,datasets=(COMP,),ranges=[3])
    final=runner.storage.final[COMP]
    assert len(final)==2 and final.con_targ_price.isna().all()
    assert TARGET_PRESENT not in final


def test_isolated_verifier_requires_explicit_switch(monkeypatch):
    monkeypatch.delenv("RICEQUANT_TARGET_VERIFY_ISOLATED",raising=False)
    from scripts.verify_ricequant_consensus_target_presence import main
    with pytest.raises(SystemExit,match="disposable ClickHouse"):
        main()
