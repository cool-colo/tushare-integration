"""Verify the target-only failed batch against disposable ODS/DWD tables."""
from dataclasses import replace
from datetime import date, timedelta
import hashlib
import json
import os
import uuid

import pandas as pd

from ricequant_integration.client import RqDataClient
from ricequant_integration.consensus_ingestion import consensus_work_prefix
from ricequant_integration.consensus_response import TARGET_PRESENT, FORECAST_PRESENT, FORECAST_FIELDS
from ricequant_integration.consensus_sources import COMP, CONSENSUS_SOURCES
from ricequant_integration.consensus_storage import ConsensusStorage
from ricequant_integration.consensus_transform import consensus_frame
from ricequant_integration.schema import TABLE_SCHEMAS
from ricequant_integration.settings import DatabaseSettings, RiceQuantSettings
from ricequant_integration.specs import DATASET_SPECS
from ricequant_integration.state import StateStore
from ricequant_integration.storage import RiceQuantStorage
from scripts.verify_ricequant_consensus import assert_values
from scripts.verify_ricequant_consensus_target_presence import rehash
from tushare_integration.dwd import DWDManager


LOWER,UPPER=date(2019,3,1),date(2019,3,31)


def production_snapshot(storage):
    state=StateStore(storage,"read-only-forecast-presence-verification")
    key=consensus_work_prefix(COMP,"trading_date",3,())+"201903"
    work=state.latest(COMP,key)
    if not work:raise ValueError("original failed month checkpoint missing")
    manifest=state.latest(COMP,work.cursor["universe_key"])
    ids=[i for i in manifest.cursor["instruments"] if "605180.XSHG"<=i<="688047.XSHG"]
    if len(ids)!=100 or ids[0]!="605180.XSHG" or ids[-1]!="688047.XSHG":
        raise ValueError("original failed batch does not match")
    stage=DATASET_SPECS[COMP].table+"_stage_"+hashlib.sha256(key.encode()).hexdigest()
    fingerprint=None
    if storage.client.query(f"EXISTS TABLE {storage.db}.`{stage}`").first_row[0]:
        fingerprint=list(storage.client.query(
            f"SELECT count(),groupBitXor(cityHash64(_record_hash)) FROM {storage.db}.`{stage}`").first_row)
    return dict(status=work.status,cursor=work.cursor,stage_fingerprint=fingerprint),ids


def verify(storage,client,ids):
    source=client.consensus_data(COMP,ids,LOWER,UPPER,report_range=3)
    if source is None or set(FORECAST_FIELDS)&set(source) or not source[FORECAST_PRESENT].eq(0).all():
        raise ValueError("original batch no longer exhibits missing forecast group")
    frame=consensus_frame(COMP,source,"forecast-presence-verify",ids,LOWER,UPPER,report_range=3)
    assert len(frame)>1 and frame[TARGET_PRESENT].eq(1).all() and frame.con_targ_price.isna().all()
    spec=DATASET_SPECS[COMP];cs=ConsensusStorage(storage)
    seed=rehash(frame.iloc[:1])
    seed[list(FORECAST_FIELDS)]=1.25;seed["report_year_t"]=2018;seed["con_targ_price"]=42.
    seed=rehash(seed)
    other_range=rehash(frame.iloc[[1]])
    other_range["report_range"]=0;other_range[list(FORECAST_FIELDS)]=99.;other_range["report_year_t"]=2017
    storage.insert_frame(spec.table,rehash(pd.concat([seed,other_range],ignore_index=True)))

    stage,_=storage.prepare_partition_stage(spec,"forecast_presence_old_target_stage")
    # Simulate the preceding image's populated stage, including a target=0 row.
    storage.client.command(f"ALTER TABLE {storage.db}.`{stage}` ADD COLUMN `{TARGET_PRESENT}` UInt8 DEFAULT 1")
    legacy=seed.copy();legacy["order_book_id"]="605179.XSHG";legacy[list(FORECAST_FIELDS)]=11.
    legacy["con_targ_price"]=None;legacy=rehash(legacy)
    storage.insert_frame(stage,legacy.assign(**{TARGET_PRESENT:0}))
    cs.replace_batch(spec,stage,ids,frame)
    expected=rehash(frame)
    expected.loc[0,list(FORECAST_FIELDS)]=1.25;expected.loc[0,"report_year_t"]=2018
    expected=rehash(pd.concat([expected,other_range,legacy],ignore_index=True))

    def check():
        actual=storage.table_frame(spec.table)
        assert_values(expected,actual,COMP)
        keys=list(CONSENSUS_SOURCES[COMP].keys)
        hashes=actual.sort_values(keys)._record_hash.map(lambda v:v.decode() if isinstance(v,bytes) else v).tolist()
        assert expected.sort_values(keys)._record_hash.tolist()==hashes
        assert TARGET_PRESENT not in actual and FORECAST_PRESENT not in actual
    for _ in range(2):cs.publish(spec,stage);check()

    update_stage,_=storage.prepare_partition_stage(spec,"forecast_explicit_correction")
    correction=seed.copy();correction[list(FORECAST_FIELDS)]=8.;correction["report_year_t"]=2017
    correction["con_targ_price"]=88.
    cs.replace_batch(spec,update_stage,[seed.order_book_id.iloc[0]],
                     rehash(correction).assign(**{TARGET_PRESENT:1,FORECAST_PRESENT:1}))
    cs.publish(spec,update_stage)
    cs.publish(spec,stage)
    selected=(expected.report_range.eq(3)&expected.order_book_id.eq(seed.order_book_id.iloc[0])&
              expected.trading_date.eq(seed.trading_date.iloc[0]))
    expected.loc[selected,list(FORECAST_FIELDS)]=8.;expected.loc[selected,"report_year_t"]=2017
    expected=rehash(expected);check()

    # A non-NULL target updates independently, then the real explicit NULL
    # clears it without touching the latest forecast group or baseline year.
    target_change=frame.copy();target_change["con_targ_price"]=17.
    cs.replace_batch(spec,update_stage,ids,target_change)
    cs.publish(spec,update_stage)
    changed=expected.report_range.eq(3)&expected.order_book_id.isin(ids)
    expected.loc[changed,"con_targ_price"]=17.;expected=rehash(expected);check()
    cs.publish(spec,stage)
    expected.loc[changed,"con_targ_price"]=None;expected=rehash(expected);check()

    # Explicitly returned forecast NULLs (marker=1) still clear known values.
    correction[list(FORECAST_FIELDS)]=None;correction["report_year_t"]=None;correction["con_targ_price"]=None
    cs.replace_batch(spec,update_stage,[seed.order_book_id.iloc[0]],
                     rehash(correction).assign(**{TARGET_PRESENT:1,FORECAST_PRESENT:1}))
    for _ in range(2):cs.publish(spec,update_stage)
    expected.loc[selected,list(FORECAST_FIELDS)]=None;expected.loc[selected,"report_year_t"]=None
    expected=rehash(expected);check()

    calendar=pd.date_range(LOWER,UPPER+timedelta(days=14))
    trading=set(client.trading_dates(LOWER,UPPER+timedelta(days=14)))
    storage.insert_frame("ricequant_trading_calendar",pd.DataFrame({"calendar_date":calendar.date,
        "is_trading_day":[int(day in trading) for day in calendar.date]}))
    manager=DWDManager()
    manager.settings=manager.settings.model_copy(update={"database":manager.settings.database.model_copy(update={
        "db_name":storage.database,"db_type":"clickhouse","host":"127.0.0.1","port":18123,
        "user":"factor_test","password":"factor-test-only"})})
    for _ in range(2):
        manager.sync_table("dwd_"+spec.table)
        assert_values(expected,storage.table_frame("dwd_"+spec.table),COMP)
    for suffix in ("forecast_presence_old_target_stage","forecast_explicit_correction"):
        storage.discard_partition_stage(spec,suffix)
    return dict(source_rows=len(frame),stock_count=len(ids),absent_forecast_rows=len(frame),
        explicit_null_target_rows=int(frame.con_targ_price.isna().sum()),same_key_forecasts_and_year_retained=True,
        other_range_not_used=True,new_rows_do_not_invent_forecasts=True,explicit_null_target_overwrites=True,
        explicit_null_forecast_overwrites=True,publication_rechecks_latest_ods_forecasts=True,
        repeat_publication_idempotent=True,ods_hash_matches_business_values=True,ods_dwd_values_equal=True,
        legacy_target_marker_rows_preserved=True,ods_dwd_schemas_unchanged=True)


def main():
    if os.environ.get("RICEQUANT_FORECAST_VERIFY_ISOLATED")!="1":
        raise SystemExit("requires RICEQUANT_FORECAST_VERIFY_ISOLATED=1 and disposable ClickHouse on 127.0.0.1:18123")
    settings=RiceQuantSettings.load();production=RiceQuantStorage(settings.database)
    admin=RiceQuantStorage(DatabaseSettings("127.0.0.1",port=18123,user="factor_test",password="factor-test-only"))
    name="rq_consensus_forecast_verify_"+uuid.uuid4().hex
    admin.client.command(f"CREATE DATABASE `{name}`")
    storage=RiceQuantStorage(replace(settings.database,host="127.0.0.1",port=18123,user="factor_test",
        password="factor-test-only",database=name,secure=False))
    try:
        before,ids=production_snapshot(production)
        for table in (DATASET_SPECS[COMP].table,"ricequant_trading_calendar"):
            storage.client.command(TABLE_SCHEMAS[table].create_sql(name))
        client=RqDataClient(settings.token);client.initialize();quota=client.quota()
        if not quota.unlimited and quota.bytes_remaining<128*1024*1024:
            raise RuntimeError("insufficient quota reserve for one-batch verification")
        result=verify(storage,client,ids)
        after,_=production_snapshot(production)
        assert before==after,"production work changed; no verification writes were directed there"
        result.update(production_checkpoint_unchanged=True,production_stage_rows=before["stage_fingerprint"][0]
            if before["stage_fingerprint"] else None,production_last_id=before["cursor"]["last_id"],
            quota_bytes=max(0,client.quota().bytes_used-quota.bytes_used))
        print(json.dumps(result))
    finally:
        storage.client.close();production.client.close()
        admin.client.command(f"DROP DATABASE `{name}` SYNC");admin.client.close()


if __name__=="__main__":main()
