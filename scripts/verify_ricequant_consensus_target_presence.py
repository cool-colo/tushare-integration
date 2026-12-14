"""Original failed aggregate batch, only publishing to a disposable database."""
from dataclasses import replace
from datetime import date, timedelta
import hashlib
import json
import os
import uuid

import pandas as pd

from ricequant_integration.client import RqDataClient
from ricequant_integration.consensus_ingestion import consensus_work_prefix
from ricequant_integration.consensus_response import TARGET_PRESENT, FORECAST_PRESENT
from ricequant_integration.consensus_sources import COMP, CONSENSUS_SOURCES
from ricequant_integration.consensus_storage import ConsensusStorage
from ricequant_integration.consensus_transform import consensus_frame
from ricequant_integration.schema import TABLE_SCHEMAS
from ricequant_integration.settings import DatabaseSettings, RiceQuantSettings
from ricequant_integration.specs import DATASET_SPECS
from ricequant_integration.state import StateStore
from ricequant_integration.storage import RiceQuantStorage
from ricequant_integration.transform import _record_hash
from scripts.verify_ricequant_consensus import assert_values
from tushare_integration.dwd import DWDManager


LOWER, UPPER = date(2015,6,1), date(2015,6,30)


def production_snapshot(storage):
    state = StateStore(storage, "read-only-target-price-verification")
    key = consensus_work_prefix(COMP,"trading_date",3,()) + "201506"
    work = state.latest(COMP,key)
    if not work:
        raise ValueError("original failed month checkpoint missing")
    manifest = state.latest(COMP,work.cursor["universe_key"])
    ids = [i for i in manifest.cursor["instruments"] if "002774.XSHE" <= i <= "002881.XSHE"]
    if len(ids)!=100 or ids[0]!="002774.XSHE" or ids[-1]!="002881.XSHE":
        raise ValueError("original failed stock batch does not match")
    stage = DATASET_SPECS[COMP].table + "_stage_" + hashlib.sha256(key.encode()).hexdigest()
    fingerprint = None
    if storage.client.query(f"EXISTS TABLE {storage.db}.`{stage}`").first_row[0]:
        fingerprint = list(storage.client.query(
            f"SELECT count(),groupBitXor(cityHash64(_record_hash)) FROM {storage.db}.`{stage}`").first_row)
    return dict(status=work.status,cursor=work.cursor,stage_fingerprint=fingerprint), ids


def rehash(frame):
    result=frame.drop(columns=[TARGET_PRESENT,FORECAST_PRESENT],errors="ignore").copy()
    # Concatenating nullable years with integer seed rows can promote to a
    # float dtype. Match normalized business types before hashing test values.
    result["report_year_t"]=result.report_year_t.astype("UInt32")
    result["report_range"]=result.report_range.astype("UInt8")
    result["_record_hash"]=[_record_hash(row) for row in result.to_dict("records")]
    return result


def verify(storage, client, ids):
    raw=client.consensus_data(COMP,ids,LOWER,UPPER,report_range=3)
    if raw is None or "con_targ_price" in raw or not raw[TARGET_PRESENT].eq(0).all():
        raise ValueError("failed batch no longer exhibits the missing-target-column response")
    frame=consensus_frame(COMP,raw,"target-presence-verify",ids,LOWER,UPPER,report_range=3)
    assert len(frame)>1 and frame[TARGET_PRESENT].eq(0).all()
    spec=DATASET_SPECS[COMP]
    # Seed a same-key target price and a different-range value to prove that
    # only same-range existing values are retained, with no cross-range fill.
    seed=frame.iloc[:1].copy().drop(columns=TARGET_PRESENT)
    seed["con_targ_price"]=42.
    other_range=frame.iloc[[1]].copy().drop(columns=TARGET_PRESENT)
    other_range["report_range"]=0
    other_range["con_targ_price"]=99.
    seeds=rehash(pd.concat([seed,other_range],ignore_index=True))
    storage.insert_frame(spec.table,seeds)

    cs=ConsensusStorage(storage)
    stage,_=storage.prepare_partition_stage(spec,"target_presence_legacy_stage")
    # This stage initially has the old schema. Upgrade it in place rather than
    # changing work identity or discarding already successful stock batches.
    legacy=seed.copy()
    legacy["order_book_id"]="002773.XSHE"
    legacy["con_targ_price"]=11.
    legacy=rehash(legacy)
    storage.insert_frame(stage,legacy)
    cs.replace_batch(spec,stage,ids,frame)
    expected=frame.drop(columns=TARGET_PRESENT).copy()
    expected.loc[0,"con_targ_price"]=42.
    expected=rehash(pd.concat([expected,other_range,legacy],ignore_index=True))
    for _ in range(2):
        cs.publish(spec,stage)
        actual=storage.table_frame(spec.table)
        assert_values(expected,actual,COMP)
        keys=list(CONSENSUS_SOURCES[COMP].keys)
        left=expected.sort_values(keys).reset_index(drop=True)
        right=actual.sort_values(keys).reset_index(drop=True)
        right["_record_hash"]=right._record_hash.map(lambda v:v.decode() if isinstance(v,bytes) else v)
        if left._record_hash.tolist()!=right._record_hash.tolist():
            mismatch=next(i for i,(a,b) in enumerate(zip(left._record_hash,right._record_hash)) if a!=b)
            fields={c.name:(str(left[c.name].iloc[mismatch]),str(right[c.name].iloc[mismatch]),
                           str(type(left[c.name].iloc[mismatch])),str(type(right[c.name].iloc[mismatch])))
                    for c in CONSENSUS_SOURCES[COMP].columns
                    if _record_hash({c.name:left[c.name].iloc[mismatch]})!=_record_hash({c.name:right[c.name].iloc[mismatch]})}
            raise AssertionError(dict(expected_hash=left._record_hash.iloc[mismatch],
                                      stored_hash=right._record_hash.iloc[mismatch],fields=fields,
                                      key=left[keys].iloc[mismatch].to_dict()))

    # While the persistent stage remains unchanged, the same-key ODS target
    # changes. Re-publication must resolve omissions against this new value.
    seed["con_targ_price"]=77.
    correction=rehash(seed).assign(**{TARGET_PRESENT:1})
    update_stage,_=storage.prepare_partition_stage(spec,"explicit_correction")
    cs.replace_batch(spec,update_stage,[seed.order_book_id.iloc[0]],correction)
    cs.publish(spec,update_stage)
    cs.publish(spec,stage)
    expected.loc[expected.report_range.eq(3)&expected.order_book_id.eq(seed.order_book_id.iloc[0])&
                 expected.trading_date.eq(seed.trading_date.iloc[0]),"con_targ_price"]=77.
    expected=rehash(expected)
    assert_values(expected,storage.table_frame(spec.table),COMP)

    # Explicit NULL must still remove the same-key target, including on retry.
    correction["con_targ_price"]=None
    correction=rehash(correction).assign(**{TARGET_PRESENT:1})
    cs.replace_batch(spec,update_stage,[seed.order_book_id.iloc[0]],correction)
    for _ in range(2):cs.publish(spec,update_stage)
    expected.loc[expected.report_range.eq(3)&expected.order_book_id.eq(seed.order_book_id.iloc[0])&
                 expected.trading_date.eq(seed.trading_date.iloc[0]),"con_targ_price"]=None
    expected=rehash(expected)
    assert_values(expected,storage.table_frame(spec.table),COMP)
    assert TARGET_PRESENT not in storage.table_frame(spec.table)

    # Exercise actual Date32/nullable UInt/Float round-trip and DWD projection.
    last=UPPER+timedelta(days=14)
    trading=set(client.trading_dates(LOWER,last))
    calendar=pd.date_range(LOWER,last)
    storage.insert_frame("ricequant_trading_calendar",pd.DataFrame({"calendar_date":calendar.date,
        "is_trading_day":[int(day in trading) for day in calendar.date]}))
    manager=DWDManager()
    manager.settings=manager.settings.model_copy(update={"database":manager.settings.database.model_copy(update={
        "db_name":storage.database,"db_type":"clickhouse","host":"127.0.0.1","port":18123,
        "user":"factor_test","password":"factor-test-only"})})
    for _ in range(2):
        manager.sync_table("dwd_"+spec.table)
        assert_values(expected,storage.table_frame("dwd_"+spec.table),COMP)
    storage.discard_partition_stage(spec,"target_presence_legacy_stage")
    storage.discard_partition_stage(spec,"explicit_correction")
    return dict(source_rows=len(frame),stock_count=len(ids),absent_target_rows=int(frame[TARGET_PRESENT].eq(0).sum()),
        source_forecasts_preserved=True,same_key_target_retained=True,other_range_not_used=True,
        repeat_publication_idempotent=True,publication_rechecks_latest_ods_target=True,
        explicit_null_overwrites=True,ods_hash_matches_business_values=True,ods_dwd_values_equal=True,
        ods_dwd_schemas_unchanged=True,legacy_stage_upgraded_in_place=True,legacy_stage_successful_rows_preserved=True)


def main():
    if os.environ.get("RICEQUANT_TARGET_VERIFY_ISOLATED")!="1":
        raise SystemExit("requires RICEQUANT_TARGET_VERIFY_ISOLATED=1 and disposable ClickHouse on 127.0.0.1:18123")
    settings=RiceQuantSettings.load()
    production=RiceQuantStorage(settings.database)
    admin=RiceQuantStorage(DatabaseSettings("127.0.0.1",port=18123,user="factor_test",password="factor-test-only"))
    name="rq_consensus_target_verify_"+uuid.uuid4().hex
    admin.client.command(f"CREATE DATABASE `{name}`")
    storage=RiceQuantStorage(replace(settings.database,host="127.0.0.1",port=18123,user="factor_test",
        password="factor-test-only",database=name,secure=False))
    try:
        before,ids=production_snapshot(production)
        for table in (DATASET_SPECS[COMP].table,"ricequant_trading_calendar"):
            storage.client.command(TABLE_SCHEMAS[table].create_sql(name))
        client=RqDataClient(settings.token);client.initialize();quota=client.quota()
        if not quota.unlimited and quota.bytes_remaining<128*1024*1024:
            raise RuntimeError("insufficient quota reserve for original-batch verification")
        result=verify(storage,client,ids)
        after,_=production_snapshot(production)
        assert before==after,"production work changed during verification; no test writes targeted it"
        result.update(production_checkpoint_unchanged=True,production_stage_rows=before["stage_fingerprint"][0]
            if before["stage_fingerprint"] else None,production_last_id=before["cursor"]["last_id"],
            quota_bytes=max(0,client.quota().bytes_used-quota.bytes_used))
        print(json.dumps(result))
    finally:
        storage.client.close();production.client.close()
        admin.client.command(f"DROP DATABASE `{name}` SYNC");admin.client.close()


if __name__=="__main__":main()
