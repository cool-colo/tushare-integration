"""Small authenticated API/ODS/DWD regression, only on isolated port 18123."""
from dataclasses import replace
from datetime import date
import json
import os
from time import monotonic
import uuid

import numpy as np
import pandas as pd

from ricequant_integration.client import RqDataClient
from ricequant_integration.consensus_sources import CONSENSUS_SOURCES, INDICATOR, COMP
from ricequant_integration.consensus_storage import ConsensusStorage
from ricequant_integration.consensus_transform import consensus_frame, value_statistics
from ricequant_integration.consensus_coverage import consensus_coverage
from ricequant_integration.runner import RiceQuantRunner
from ricequant_integration.settings import RiceQuantSettings
from ricequant_integration.specs import DATASET_SPECS
from ricequant_integration.storage import RiceQuantStorage
from ricequant_integration.transform import add_metadata
from ricequant_integration.state import StateStore
from ricequant_integration.consensus_ingestion import consensus_prefix
from ricequant_integration.consensus_sources import END_BOUNDARY_POLICY
from tushare_integration.db_engine import ClickhouseEngine
from tushare_integration.dwd import DWDManager


class RecordingClient(RqDataClient):
    def __init__(self,token):
        super().__init__(token)
        self.expected=[]
        self.calls=0
    def consensus_data(self,dataset,ids,lo,hi,**kwargs):
        raw=super().consensus_data(dataset,ids,lo,hi,**kwargs)
        self.calls+=1
        self.expected.append(consensus_frame(dataset,raw,"verify",ids,lo,hi,
            axis=kwargs["date_rule"],report_range=kwargs["report_range"]))
        return raw


def assert_values(expected,actual,dataset):
    contract=CONSENSUS_SOURCES[dataset]
    expected,actual=expected.copy(),actual.copy()
    for column in contract.columns:
        name,kind=column.name,column.sql_type
        for frame in (expected,actual):
            if "DateTime" in kind:
                frame[name]=pd.to_datetime(frame[name],utc=True)
            elif "Date32" in kind:
                frame[name]=pd.to_datetime(frame[name]).dt.date
            elif "String" in kind:
                frame[name]=frame[name].map(lambda v:v.decode() if isinstance(v,bytes) else v)
    keys=list(contract.keys)
    expected=expected.sort_values(keys).reset_index(drop=True)
    actual=actual.sort_values(keys).reset_index(drop=True)
    assert len(expected)==len(actual),(dataset,len(expected),len(actual))
    assert not actual.duplicated(keys).any()
    for column in contract.columns:
        name=column.name
        if "Float64" in column.sql_type:
            assert np.array_equal(expected[name].to_numpy(dtype="float64",na_value=np.nan),
                actual[name].to_numpy(dtype="float64",na_value=np.nan),equal_nan=True),name
        else:
            # map(None) can re-infer a float dtype for nullable integers and
            # turn NULL back into NaN; list equality then compares NaN != NaN.
            left=expected[name].astype(object).where(expected[name].notna(),None).tolist()
            right=actual[name].astype(object).where(actual[name].notna(),None).tolist()
            assert left==right,(name,left[:2],right[:2])


def synthetic_row(identifier,day,range_,value):
    columns=CONSENSUS_SOURCES[COMP].columns
    row={c.name:None for c in columns}
    row.update(report_range=range_,order_book_id=identifier,trading_date=day,report_year_t=2015,
               comp_con_eps_t1=value)
    return row


def synthetic_checks(storage):
    d1,d2=date(2015,4,1),date(2015,4,2)
    original=add_metadata(pd.DataFrame([
        synthetic_row("000002.XSHE",d1,0,1.25),synthetic_row("000002.XSHE",d2,0,2.5),
        synthetic_row("600000.XSHG",d1,0,3.5),synthetic_row("000002.XSHE",d1,3,4.5),
    ]),"consensus.get_comp_indicators","synthetic")
    table=CONSENSUS_SOURCES[COMP].table
    storage.insert_frame(table,original)
    cs=ConsensusStorage(storage)
    spec=DATASET_SPECS[COMP]
    stage,_=storage.prepare_partition_stage(spec,"isolated_synthetic")
    expected=original.copy()
    for value in (None,0.,np.inf,-np.inf):
        change=add_metadata(pd.DataFrame([synthetic_row("000002.XSHE",d1,0,value)]),spec.name,"synthetic_change")
        cs.replace_batch(spec,stage,["000002.XSHE"],change)
        cs.publish(spec,stage)
        expected.loc[expected.report_range.eq(0)&expected.order_book_id.eq("000002.XSHE")&expected.trading_date.eq(d1),"comp_con_eps_t1"]=value
        actual=storage.client.query_df(f"SELECT * FROM {storage.db}.`{table}` WHERE toYYYYMM(trading_date)=201504")
        assert_values(expected,actual,COMP)
    # Actual REPLACE succeeds; only its acknowledgement is lost. Persistent stage retries safely.
    change=add_metadata(pd.DataFrame([synthetic_row("000002.XSHE",d1,0,5.75)]),spec.name,"lost_ack")
    cs.replace_batch(spec,stage,["000002.XSHE"],change)
    command=storage.client.command
    def lose_ack(sql,*args,**kwargs):
        result=command(sql,*args,**kwargs)
        if "REPLACE PARTITION" in sql:raise RuntimeError("synthetic lost ack")
        return result
    storage.client.command=lose_ack
    try:
        try:cs.publish(spec,stage)
        except RuntimeError:pass
        else:raise AssertionError("lost ack not exercised")
    finally:storage.client.command=command
    cs.publish(spec,stage)
    expected.loc[expected.report_range.eq(0)&expected.order_book_id.eq("000002.XSHE")&expected.trading_date.eq(d1),"comp_con_eps_t1"]=5.75
    assert_values(expected,storage.client.query_df(f"SELECT * FROM {storage.db}.`{table}` WHERE toYYYYMM(trading_date)=201504"),COMP)
    storage.discard_partition_stage(spec,"isolated_synthetic")
    return {"synthetic_rows":4,"null_zero_infinity_preserved":True,"unrequested_ranges_dates_stocks_preserved":True,"lost_ack_recovered":True}


def report_synthetic_row(title,report_day,receipt_day,value):
    row={c.name:None for c in CONSENSUS_SOURCES[INDICATOR].columns}
    row.update(order_book_id="600000.XSHG",report_date=report_day,fiscal_year=2015,report_key=title*64,
               institute="isolated synthetic",report_title=title,data_source=0,
               rice_create_tm=pd.Timestamp(receipt_day,tz="Asia/Shanghai"),net_profit_t=value)
    return row


def report_storage_checks(storage):
    spec=DATASET_SPECS[INDICATOR]
    table=spec.table
    d1,d2,d3,d4=date(2015,4,1),date(2015,4,2),date(2015,4,3),date(2015,4,4)
    old=add_metadata(pd.DataFrame([
        report_synthetic_row("a",d1,date(2015,4,10),9.9),
        report_synthetic_row("b",d2,d3,2.5),report_synthetic_row("d",d3,d3,4.5),
    ]),"consensus.get_indicator","isolated-old")
    storage.insert_frame(table,old)
    stage,_=storage.prepare_partition_stage(spec,"isolated_report_stage")
    earlier=add_metadata(pd.DataFrame([
        report_synthetic_row("a",d1,d1,1.25),report_synthetic_row("b",d2,d3,2.5),
    ]),"consensus.get_indicator","isolated-earlier")
    storage.insert_frame(stage,earlier)
    change=add_metadata(pd.DataFrame([
        report_synthetic_row("a",d1,date(2015,4,5),3.5),
        report_synthetic_row("c",d4,date(2015,4,5),6.5),
    ]),"consensus.get_indicator","isolated-supplement")
    cs=ConsensusStorage(storage)
    cs.merge_stage_keys(spec,stage,["600000.XSHG"],change)
    staged=cs.stage_frame(stage)
    assert len(staged)==3 and staged.report_title.eq("b").sum()==1
    expected_stage=pd.concat([earlier.loc[earlier.report_title.eq("b")],change],ignore_index=True)
    assert_values(expected_stage,staged,INDICATOR)
    cs.publish(spec,stage,preserve_newer_source=True)
    expected=pd.concat([old,change.loc[change.report_title.eq("c")]],ignore_index=True)
    actual=storage.client.query_df(f"SELECT * FROM {storage.db}.{table} WHERE order_book_id='600000.XSHG'")
    assert_values(expected,actual,INDICATOR)
    # Repeat both operations to exercise idempotent stage exchange/publication.
    cs.merge_stage_keys(spec,stage,["600000.XSHG"],change)
    cs.publish(spec,stage,preserve_newer_source=True)
    assert_values(expected,storage.client.query_df(f"SELECT * FROM {storage.db}.{table} WHERE order_book_id='600000.XSHG'"),INDICATOR)
    storage.discard_partition_stage(spec,"isolated_report_stage")
    return {"stage_earlier_rows_preserved":True,"newer_ods_receipts_preserved":True,"missing_keys_added":True}


def empty_stage_checks(storage):
    """Exercise real zero-row query_df results without spending vendor quota."""
    results = []
    expected = {"rows":0,"finite_values":0,"null_values":0,"zero_values":0,
                "positive_infinity":0,"negative_infinity":0}
    for dataset in (INDICATOR,COMP):
        spec = DATASET_SPECS[dataset]
        cs = ConsensusStorage(storage)
        before = storage.table_frame(spec.table)
        suffix = "isolated_empty_"+uuid.uuid4().hex
        stage,_ = storage.prepare_partition_stage(spec,suffix)
        try:
            frame = cs.stage_frame(stage)
            assert len(frame)==0
            numeric = [c.name for c in CONSENSUS_SOURCES[dataset].columns if "Float64" in c.sql_type]
            assert value_statistics(frame,numeric)==expected
            assert cs.publish(spec,stage,preserve_newer_source=dataset==INDICATOR)==[]
            pd.testing.assert_frame_equal(before,storage.table_frame(spec.table))
            results.append({"dataset":dataset,"empty_query_columns":len(frame.columns),
                            "zero_statistics":True,"existing_ods_preserved":True})
        finally:
            storage.discard_partition_stage(spec,suffix)
    return results


def legacy_end_day_checks(settings,storage,client):
    assert storage.database.startswith("rq_consensus_verify_") and settings.database.port==18123
    spec=DATASET_SPECS[INDICATOR]
    before=storage.table_frame(spec.table)
    predicate="order_book_id='600887.XSHG' AND toDate(rice_create_tm, 'Asia/Shanghai')='2020-08-31'"
    storage.client.command(f"ALTER TABLE {storage.db}.{spec.table} DELETE WHERE {predicate} SETTINGS mutations_sync=2")
    state=StateStore(storage,"isolated-legacy-fixture")
    universe="isolated_legacy_universe"
    state.coverage_event(spec,universe,"manifest",cursor={"instruments":["600887.XSHG"]})
    prefix=consensus_prefix(INDICATOR,"rice_create_tm",None,("600887.XSHG",))
    proof=prefix+"2020-08-01:2020-08-31"
    state.coverage_event(spec,proof,"complete",range_start="2020-08-01",range_end="2020-08-31",
        cursor={"range_start":"2020-08-01","range_end":"2020-08-31","universe_key":universe,
                "request_id":"isolated-original-request","scope":["600887.XSHG"]},row_count=0)
    count=client.calls
    for _ in range(2):
        summary=RiceQuantRunner(settings,client=client,storage=storage).run(
            "repair-consensus-boundaries",[INDICATOR],date(2020,8,1),date(2020,8,31),instruments=["600887.XSHG"])
        assert summary.status=="complete"
    assert client.calls-count==1
    assert_values(before,storage.table_frame(spec.table),INDICATOR)
    restored=state.latest(INDICATOR,proof).cursor
    assert restored["end_boundary_policy"]==END_BOUNDARY_POLICY and restored["request_id"]=="isolated-original-request"
    return {"end_day_restored":True,"repair_api_calls":1,"second_run_skips_completed_repair":True,"original_request_preserved":True}


def main():
    if os.environ.get("RICEQUANT_ISOLATED_VERIFY") != "1":
        raise SystemExit("requires RICEQUANT_ISOLATED_VERIFY=1 and disposable ClickHouse on 127.0.0.1:18123")
    original=RiceQuantSettings.load()
    db=replace(original.database,host="127.0.0.1",port=18123,user="factor_test",password="factor-test-only",secure=False,database="default")
    admin=RiceQuantStorage(db)
    name="rq_consensus_verify_"+uuid.uuid4().hex
    admin.client.command(f"CREATE DATABASE `{name}`")
    settings=replace(original,database=replace(db,database=name),consensus_batch_size=100)
    storage=RiceQuantStorage(settings.database)
    client=RecordingClient(settings.token)
    manager=DWDManager()
    manager.settings=manager.settings.model_copy(update={"database":manager.settings.database.model_copy(update={
        "db_name":name,"db_type":"clickhouse","host":"127.0.0.1","port":18123,"user":"factor_test","password":"factor-test-only"})})
    manager.db_engine=ClickhouseEngine(manager.settings)
    started=monotonic()
    results=[]
    try:
        cases=[(INDICATOR,date(2015,1,1),date(2015,1,7),"rice_create_tm"),
               (INDICATOR,date(2026,11,1),date(2026,11,30),"rice_create_tm"),
               (INDICATOR,date(2026,11,1),date(2026,11,2),"rpt_dt"),
               (COMP,date(2015,1,5),date(2015,1,6),None),
               (COMP,date(2026,12,8),date(2026,12,9),None)]
        cases=[(*case,["000001.XSHE","600519.XSHG"]) for case in cases]
        cases.extend([
            (INDICATOR,date(2020,8,31),date(2020,8,31),"rice_create_tm",["600887.XSHG"]),
            (INDICATOR,date(2020,9,1),date(2020,9,30),"rice_create_tm",["600887.XSHG"]),
        ])
        for dataset,lo,hi,axis,identifiers in cases:
            for pass_ in range(2):
                client.expected=[]
                summary=RiceQuantRunner(settings,client=client,storage=storage).run("backfill",[dataset],lo,hi,
                    instruments=identifiers,consensus_date_rule=axis)
                assert summary.status=="complete",summary
                expected=pd.concat(client.expected,ignore_index=True)
                contract=CONSENSUS_SOURCES[dataset]
                if dataset==INDICATOR:
                    predicate=f"toDate(rice_create_tm, 'Asia/Shanghai') BETWEEN '{lo}' AND '{hi}'" if axis=="rice_create_tm" else f"report_date BETWEEN '{lo}' AND '{hi}'"
                else:predicate=f"trading_date BETWEEN '{lo}' AND '{hi}'"
                stock_list=",".join("'"+s+"'" for s in identifiers)
                actual=storage.client.query_df(f"SELECT * FROM {storage.db}.`{contract.table}` WHERE {predicate} AND order_book_id IN ({stock_list})")
                assert_values(expected,actual,dataset)
                for prefix in ("", "dwd_"):
                    if prefix:manager.sync_table(prefix+contract.table)
                    stored=storage.client.query_df(f"SELECT * FROM {storage.db}.`{prefix+contract.table}` WHERE {predicate} AND order_book_id IN ({stock_list})")
                    assert_values(expected,stored,dataset)
                    if prefix:
                        assert stored.available_trade_date.notna().all()
                        assert (pd.to_datetime(stored.available_trade_date).dt.date>pd.to_datetime(stored[contract.date_column]).dt.date).all()
                coverage=consensus_coverage(storage,dataset,lo,hi,identifiers,axis or "rice_create_tm")
                assert all(c["continuous_completed_end"]==str(hi) for c in coverage)
                if pass_==1:results.append({"dataset":dataset,"axis":axis or "trading_date","start":str(lo),"end":str(hi),"rows":len(actual),"ods_dwd_values_equal":True})
        legacy=legacy_end_day_checks(settings,storage,client)
        synthetic=synthetic_checks(storage)
        report_checks=report_storage_checks(storage)
        empty_checks=empty_stage_checks(storage)
        # DWD must preserve artificial NULL/zero/Inf as well, not filter them.
        manager.sync_table("dwd_"+CONSENSUS_SOURCES[COMP].table)
        assert_values(storage.table_frame(CONSENSUS_SOURCES[COMP].table),storage.table_frame("dwd_"+CONSENSUS_SOURCES[COMP].table),COMP)
        manager.sync_table("dwd_"+CONSENSUS_SOURCES[INDICATOR].table)
        assert_values(storage.table_frame(CONSENSUS_SOURCES[INDICATOR].table),storage.table_frame("dwd_"+CONSENSUS_SOURCES[INDICATOR].table),INDICATOR)
        print(json.dumps({"cases":results,"synthetic":synthetic,"report_storage":report_checks,"empty_stage":empty_checks,"legacy_boundary":legacy,"api_calls":client.calls,"elapsed_seconds":round(monotonic()-started,1)},ensure_ascii=False))
    finally:
        admin.client.command(f"DROP DATABASE `{name}` SYNC")


if __name__=="__main__":main()
