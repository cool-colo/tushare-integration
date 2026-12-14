"""Secondary provider time on equal RiceQuant time, in selection and publish."""
from datetime import date

import pandas as pd
import pytest

from ricequant_integration.consensus_sources import INDICATOR
from ricequant_integration.consensus_transform import consensus_frame
from ricequant_integration.specs import DATASET_SPECS
from tests.test_ricequant_consensus import MemoryConsensusStorage, runner, sync, DAY, IDS
from tests.test_ricequant_consensus_latest import raw, normalise


@pytest.mark.parametrize("reverse",[False,True])
@pytest.mark.parametrize("value",[None,2.5])
def test_primary_ties_choose_complete_latest_provider_record(reverse,value,caplog):
    old=raw(INDICATOR,net_profit_t=9.9,create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=10),
            create_time=pd.Timestamp(DAY)+pd.Timedelta(hours=22),summary="earlier provider")
    new=raw(INDICATOR,net_profit_t=value,create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=11),
            create_time=pd.Timestamp(DAY)+pd.Timedelta(hours=1),summary="latest provider\n  ")
    selected=normalise(pd.concat([new,old] if reverse else [old,new]))
    assert selected.create_tm.dt.hour.eq(11).all()
    assert selected.create_time.dt.hour.eq(1).all()
    assert selected.summary.eq("latest provider\n  ").all()
    assert selected._record_hash.tolist()==normalise(new)._record_hash.tolist()
    assert "selected_create_tm=" in caplog.text and "selection_order=rice_create_tm,create_tm" in caplog.text


def test_primary_time_dominates_provider_time_even_when_it_is_earlier():
    old=raw(INDICATOR,rice_create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=10),
            create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=23),net_profit_t=9.9)
    new=raw(INDICATOR,rice_create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=11),
            create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=1),net_profit_t=None)
    selected=normalise(pd.concat([old,new]))
    assert selected.net_profit_t.isna().all() and selected.rice_create_tm.dt.hour.eq(11).all()


@pytest.mark.parametrize("both_missing",[False,True])
def test_missing_provider_time_in_primary_tie_is_not_guessed(both_missing):
    old=raw(INDICATOR,create_tm=None,net_profit_t=9.9)
    new=raw(INDICATOR,create_tm=None if both_missing else pd.Timestamp(DAY),net_profit_t=None)
    with pytest.raises(ValueError,match="missing provider receipt time"):
        normalise(pd.concat([old,new]))


def test_unique_primary_latest_does_not_need_provider_time():
    old=raw(INDICATOR,rice_create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=10),net_profit_t=9.9)
    new=raw(INDICATOR,create_tm=None,net_profit_t=None)
    selected=normalise(pd.concat([old,new]))
    assert selected.net_profit_t.isna().all() and selected.create_tm.isna().all()


def test_identical_primary_ties_do_not_need_provider_time():
    old=raw(INDICATOR,rice_create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=10),net_profit_t=9.9)
    new=raw(INDICATOR,create_tm=None,net_profit_t=None)
    assert normalise(pd.concat([old,new,new])).net_profit_t.isna().all()


def test_lzlj_source_receipt_tie_selects_latest_provider_not_latest_create_time():
    day=date(2025,6,1);ids=["000568.XSHE"]
    common=dict(fiscal_year=2025,institute="华鑫证券",author="孙山山",data_source=1,report_main_id="",
                report_title="食品饮料行业周报：白酒需求磨底 新消费延续高景气",rice_create_tm="2025-06-02T18:08:40")
    old=raw(INDICATOR,ids=ids,days=[day],**common,create_tm="2025-06-02T17:13:10",create_time="2025-06-02T10:52:54",
            net_profit_t=None,net_profit_t1=None,eps_t=None,eps_t1=None,grade_coef=None,targ_price=None,
            share_cap_chg_date=None,summary="earlier source")
    new=raw(INDICATOR,ids=ids,days=[day],**common,create_tm="2025-06-02T17:14:26",create_time="2025-06-02T10:46:38",
            net_profit_t=13644990432.81,net_profit_t1=14940307755.45,eps_t=9.27,eps_t1=10.15,grade_coef=1.,
            targ_price=137.1426,share_cap_chg_date=date(2025,2,24),summary="latest source raw text")
    selected=consensus_frame(INDICATOR,pd.concat([old,new]),"lzlj",ids,date(2025,6,1),date(2025,6,30))
    assert len(selected)==1
    assert selected.report_key.iloc[0]=="8e654b9f921f73214e4e92b1adfef84d8bbc9d88405f394b482049261e7fdd83"
    assert selected.net_profit_t.iloc[0]==13644990432.81 and selected.eps_t.iloc[0]==9.27
    assert selected.create_tm.iloc[0]==pd.Timestamp("2025-06-02T17:14:26",tz="Asia/Shanghai")
    assert selected.create_time.iloc[0]==pd.Timestamp("2025-06-02T10:46:38",tz="Asia/Shanghai")


@pytest.mark.parametrize("incoming_provider,expected",[(9,9.9),(10,None),(11,None)])
def test_regular_publish_uses_provider_order_and_accepts_equal_tuple_corrections(runner,incoming_provider,expected):
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:raw(d,ids,create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=10),net_profit_t=9.9)
    sync(runner,datasets=(INDICATOR,))
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:raw(d,ids,create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=incoming_provider),net_profit_t=None)
    sync(runner,datasets=(INDICATOR,))
    values=runner.storage.final[INDICATOR].net_profit_t
    assert values.isna().all() if expected is None else values.eq(expected).all()


@pytest.mark.parametrize("old_missing,new_missing",[(True,False),(False,True),(True,True)])
def test_publish_missing_provider_ties_preserve_existing_without_guessing(runner,old_missing,new_missing):
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:raw(d,ids,create_tm=None if old_missing else pd.Timestamp(DAY),net_profit_t=9.9)
    sync(runner,datasets=(INDICATOR,))
    before=runner.storage.final[INDICATOR].copy()
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:raw(d,ids,create_tm=None if new_missing else pd.Timestamp(DAY),net_profit_t=None)
    sync(runner,datasets=(INDICATOR,))
    pd.testing.assert_frame_equal(before,runner.storage.final[INDICATOR])


def test_publish_new_primary_time_dominates_missing_or_older_provider_time(runner):
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:raw(d,ids,rice_create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=10),
        create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=23),net_profit_t=9.9)
    sync(runner,datasets=(INDICATOR,))
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:raw(d,ids,rice_create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=11),
        create_tm=None,net_profit_t=None)
    sync(runner,datasets=(INDICATOR,))
    assert runner.storage.final[INDICATOR].net_profit_t.isna().all()


@pytest.mark.parametrize("incoming_provider,expected",[(9,9.9),(10,9.9),(11,None)])
def test_repair_publish_requires_strictly_newer_complete_time_tuple(runner,incoming_provider,expected):
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:raw(d,ids,create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=10),net_profit_t=9.9)
    sync(runner,datasets=(INDICATOR,))
    spec=DATASET_SPECS[INDICATOR]
    stage,_=runner.storage.prepare_partition_stage(spec,"provider-repair")
    incoming=normalise(raw(INDICATOR,create_tm=pd.Timestamp(DAY)+pd.Timedelta(hours=incoming_provider),net_profit_t=None))
    storage=MemoryConsensusStorage(runner.storage)
    storage.replace_batch(spec,stage,IDS,incoming)
    storage.publish(spec,stage,preserve_newer_source=True)
    values=runner.storage.final[INDICATOR].net_profit_t
    assert values.isna().all() if expected is None else values.eq(expected).all()
