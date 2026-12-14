"""Authenticated small samples and storage checks, ONLY on the isolated test instance."""
from dataclasses import replace
from datetime import date
import json
import os
import uuid
from time import monotonic

import numpy as np
import pandas as pd

from ricequant_integration.client import RqDataClient
from ricequant_integration.factor_catalog import FACTOR_TABLE, FACTOR_DATASET, FACTOR_KEYS, FACTOR_COLUMNS, PHASE1_FACTORS
from ricequant_integration.factor_coverage import factor_coverage
from ricequant_integration.factor_ingestion import factor_frame
from ricequant_integration.factor_storage import FactorStorage
from ricequant_integration.runner import RiceQuantRunner
from ricequant_integration.settings import RiceQuantSettings
from ricequant_integration.specs import DATASET_SPECS
from ricequant_integration.storage import RiceQuantStorage


class RecordingClient(RqDataClient):
    def __init__(self, token):
        super().__init__(token)
        self.expected = []
        self.calls = 0
    def stock_factor_daily(self, ids, factors, lower, upper):
        self.calls += 1
        raw = super().stock_factor_daily(ids, factors, lower, upper)
        dates = [] if raw is None else list(pd.DatetimeIndex(raw["date"]).date)
        self.expected.append(factor_frame(raw, factors, ids, lower, upper, dates, "verification"))
        return raw


def assert_values(expected, actual):
    expected = expected.copy()
    actual = actual.copy()
    for frame in (expected,actual):
        frame["trading_date"] = pd.to_datetime(frame.trading_date).dt.date
    expected = expected.sort_values(list(FACTOR_KEYS)).reset_index(drop=True)
    actual = actual.sort_values(list(FACTOR_KEYS)).reset_index(drop=True)
    assert list(expected[list(FACTOR_KEYS)].itertuples(index=False,name=None)) == list(
        actual[list(FACTOR_KEYS)].itertuples(index=False,name=None))
    assert np.array_equal(expected.factor_value.to_numpy(dtype="float64",na_value=np.nan),
                          actual.factor_value.to_numpy(dtype="float64",na_value=np.nan),equal_nan=True)


def synthetic_frame(records):
    frame = pd.DataFrame(records,columns=(*FACTOR_KEYS,"factor_value"))
    frame["_batch_id"] = "synthetic-verification"
    frame["_ingest_time"] = pd.Timestamp.now(tz="Asia/Shanghai")
    return frame[list(FACTOR_COLUMNS)]


def synthetic_checks(settings):
    # The caller has already verified the isolated port/database. This second
    # DB separates artificial records from the authenticated source comparison.
    admin = RiceQuantStorage(settings.database)
    database = "rq_factor_phase1_verify_" + uuid.uuid4().hex
    admin.client.command(f"CREATE DATABASE `{database}`")
    try:
        return _synthetic_checks(settings, database)
    finally:
        # Exact unique test database created above; never a production target.
        admin.client.command(f"DROP DATABASE `{database}` SYNC")


def _synthetic_checks(settings, database):
    target = RiceQuantStorage(replace(settings.database,database=database))
    target.initialize()
    fs = FactorStorage(target)
    fs.check_schema()
    rows = target.client.query("SELECT arrayJoin([" + ",".join("'"+n+"'" for n in PHASE1_FACTORS)
                               + "]) AS name, cityHash64(name)%16 AS bucket").result_rows
    by_bucket = {}
    for name,bucket in rows: by_bucket.setdefault(bucket,[]).append(name)
    a,b = next(names[:2] for names in by_bucket.values() if len(names)>1)
    d1,d2 = date(2015,1,5),date(2015,1,6)
    original = synthetic_frame([(a,d1,"000001.XSHE",1.25),(a,d2,"000001.XSHE",2.5),
                                (a,d1,"600519.XSHG",3.5),(b,d1,"000001.XSHE",4.5)])
    target.insert_frame(FACTOR_TABLE,original)
    spec = DATASET_SPECS[FACTOR_DATASET]
    stage,_=target.prepare_partition_stage(spec,"synthetic")
    change=synthetic_frame([(a,d1,"000001.XSHE",None)])
    fs.replace_batch(spec,stage,["000001.XSHE"],[a],change)
    result=fs.publish_month(spec,stage,201501)
    assert len(result)==1 and result[0]["replaced"]
    expected=original.copy()
    expected.loc[(expected.factor_name==a)&(expected.trading_date==d1)&(expected.order_book_id=="000001.XSHE"),"factor_value"]=np.nan
    assert_values(expected,target.table_frame(FACTOR_TABLE))
    assert not fs.publish_month(spec,stage,201501)[0]["replaced"]
    # A real replacement succeeds but its acknowledgement is lost. Source
    # staging survives, and repeating the publication must be harmless.
    change.loc[:,"factor_value"]=np.inf
    fs.replace_batch(spec,stage,["000001.XSHE"],[a],change)
    command=target.client.command
    def lost_ack(sql,*args,**kwargs):
        result=command(sql,*args,**kwargs)
        if "REPLACE PARTITION" in sql: raise RuntimeError("synthetic lost acknowledgement")
        return result
    target.client.command=lost_ack
    try:
        try: fs.publish_month(spec,stage,201501)
        except RuntimeError: pass
        else: raise AssertionError("lost acknowledgement was not exercised")
    finally: target.client.command=command
    assert not fs.publish_month(spec,stage,201501)[0]["replaced"]
    expected.loc[(expected.factor_name==a)&(expected.trading_date==d1)&(expected.order_book_id=="000001.XSHE"),"factor_value"]=np.inf
    assert_values(expected,target.table_frame(FACTOR_TABLE))
    # Negative infinity and zero are preserved too; absent old keys remain.
    changed=synthetic_frame([(a,d2,"000001.XSHE",-np.inf),(a,d1,"600519.XSHG",0.)])
    fs.replace_batch(spec,stage,["000001.XSHE","600519.XSHG"],[a],changed)
    fs.publish_month(spec,stage,201501)
    actual=target.table_frame(FACTOR_TABLE)
    assert len(actual)==4 and np.isneginf(actual.factor_value).sum()==1
    assert actual.loc[actual.factor_name==b,"factor_value"].iloc[0]==4.5
    target.discard_partition_stage(spec,"synthetic")
    # 500 future synthetic names across three months: at most 48 partitions,
    # not 1500. Insert month-by-month, keeping <=16 partitions per insert.
    for month in (1,2,3):
        frame=synthetic_frame([(f"synthetic_{i}",date(2020,month,6),"000001.XSHE",float(i)) for i in range(500)])
        target.insert_frame(FACTOR_TABLE,frame)
    partitions=target.client.query("SELECT count(DISTINCT partition_id),count() FROM system.parts WHERE active "
        f"AND database='{database}' AND table='{FACTOR_TABLE}'").first_row
    assert int(partitions[0])<=49
    sql=(f"SELECT * FROM {target.db}.`{FACTOR_TABLE}` WHERE factor_name='synthetic_42' "
        "AND trading_date BETWEEN '2020-02-01' AND '2020-02-29' "
        "AND cityHash64(factor_name)%16=cityHash64('synthetic_42')%16")
    query=target.client.query(sql)
    assert len(query.result_rows)==1
    return dict(same_bucket_preserved=True,null_and_signed_infinity_preserved=True,lost_ack_recovered=True,
                future_factor_count=500,synthetic_partition_count=int(partitions[0]),
                parts=int(partitions[1]),query_summary=query.summary,
                explain=[r[0] for r in target.client.query("EXPLAIN indexes=1 "+sql).result_rows])


def main():
    settings=RiceQuantSettings.load()
    if (os.environ.get("FACTOR_VERIFY_ISOLATED")!="1" or settings.database.host!="127.0.0.1"
            or settings.database.port!=18123 or settings.database.database!="rq_factor_phase1_verify"):
        raise RuntimeError("verification only runs on the explicit isolated localhost:18123 test database")
    storage=RiceQuantStorage(settings.database)
    client=RecordingClient(settings.token)
    client.initialize()
    before=client.quota()
    if before.bytes_remaining<=512*1024*1024:
        raise RuntimeError("insufficient quota reserve for authenticated sample verification")
    started=monotonic()
    results=[]
    for lower,upper,names,ids in [
        (date(2015,1,5),date(2015,1,6),PHASE1_FACTORS,["000001.XSHE","600519.XSHG"]),
        (date(2026,12,8),date(2026,12,9),PHASE1_FACTORS,["000001.XSHE","600519.XSHG"]),
        (date(2015,4,21),date(2015,4,22),("ps_ratio_lyr","ps_ratio_ttm"),["000892.XSHE"]),
    ]:
        fs=FactorStorage(storage)
        for _ in range(2):
            client.expected=[]
            summary=RiceQuantRunner(settings,client=client,storage=storage).run(
                "backfill",[FACTOR_DATASET],lower,upper,instruments=ids,factors=names)
            if summary.status!="complete": raise RuntimeError(str(summary))
            expected=pd.concat(client.expected,ignore_index=True)
            actual=fs.current_frame(names,lower,upper,ids)
            assert_values(expected,actual)
            assert not actual.duplicated(list(FACTOR_KEYS)).any()
            if actual.empty: raise AssertionError("source smoke sample unexpectedly empty")
        coverage=factor_coverage(storage,names,lower,upper,ids)
        assert len(coverage)==len(names) and all(r["status"]=="complete" for r in coverage)
        results.append(dict(start=str(lower),end=str(upper),factors=len(names),rows=len(actual),
                            nulls=int(actual.factor_value.isna().sum()),
                            infinity=int(np.isinf(actual.factor_value).sum())))
    synthetic=synthetic_checks(settings)
    print(json.dumps(dict(real_samples=results,api_calls=client.calls,
                          quota_bytes=max(0,client.quota().bytes_used-before.bytes_used),
                          elapsed_seconds=round(monotonic()-started,1),synthetic=synthetic),ensure_ascii=False))


if __name__=="__main__": main()
