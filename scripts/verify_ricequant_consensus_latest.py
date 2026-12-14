"""Read-only original failed batch, disposable ODS/DWD publication verification."""
from dataclasses import dataclass, replace
import argparse
from datetime import date, timedelta
import hashlib
import json
import os
import uuid

import pandas as pd

from ricequant_integration.client import RqDataClient
from ricequant_integration.consensus_ingestion import consensus_work_prefix
from ricequant_integration.consensus_sources import CONSENSUS_SOURCES, INDICATOR, IDENTITY_FIELDS
from ricequant_integration.consensus_storage import ConsensusStorage
from ricequant_integration.consensus_transform import consensus_frame
from ricequant_integration.schema import TABLE_SCHEMAS
from ricequant_integration.settings import DatabaseSettings, RiceQuantSettings
from ricequant_integration.specs import DATASET_SPECS
from ricequant_integration.state import StateStore
from ricequant_integration.storage import RiceQuantStorage
from scripts.verify_ricequant_consensus import assert_values
from tushare_integration.dwd import DWDManager


@dataclass(frozen=True)
class VerificationCase:
    lower: date
    upper: date
    first_stock: str
    last_stock: str
    stock: str
    report_key: str
    rice_time: str
    provider_time: str
    expected_values: dict


CASES = {
    "bxjc": VerificationCase(date(2021,12,1),date(2021,12,31),"000720.XSHE","000859.XSHE","000786.XSHE",
        "bb4beb97ab95f60cea707d6d47d6eeec038bd5ee2bb06281d1cb687abc5b15b5",
        "2021-12-28 10:41:31","2021-12-28 10:41:30",
        dict(net_profit_t=None,eps_t=None,share_cap_chg_date=None,grade_coef=None,targ_price=None)),
    "lzlj": VerificationCase(date(2025,6,1),date(2025,6,30),"000421.XSHE","000596.XSHE","000568.XSHE",
        "8e654b9f921f73214e4e92b1adfef84d8bbc9d88405f394b482049261e7fdd83",
        "2025-06-02 18:08:40","2025-06-02 17:14:26",
        dict(net_profit_t=13644990432.81,net_profit_t1=14940307755.45,eps_t=9.27,eps_t1=10.15,
             share_cap_chg_date=date(2025,2,24),grade_coef=1.,targ_price=137.1426)),
}


def production_snapshot(storage, case):
    # No initialization, locks, mutation or event writes on this connection.
    state = StateStore(storage, "read-only-latest-source-verification")
    key = consensus_work_prefix(INDICATOR,"rice_create_tm",None,())+case.lower.strftime("%Y%m")
    work = state.latest(INDICATOR, key)
    if not work:
        raise ValueError("original work checkpoint is missing")
    manifest = state.latest(INDICATOR, work.cursor["universe_key"])
    if not manifest:
        raise ValueError("original failed batch stock manifest is missing")
    ids = [i for i in manifest.cursor["instruments"] if case.first_stock <= i <= case.last_stock]
    if not ids or ids[0] != case.first_stock or ids[-1] != case.last_stock or case.stock not in ids:
        raise ValueError("original failed stock batch could not be resolved exactly")
    stage = DATASET_SPECS[INDICATOR].table + "_stage_" + hashlib.sha256(key.encode()).hexdigest()
    fingerprint = None
    if storage.client.query(f"EXISTS TABLE {storage.db}.`{stage}`").first_row[0]:
        fingerprint = list(storage.client.query(
            f"SELECT count(),groupBitXor(cityHash64(_record_hash)) FROM {storage.db}.`{stage}`").first_row)
    return {"status":work.status,"cursor":work.cursor,"stage_fingerprint":fingerprint}, ids


def verify(storage, client, ids, case):
    raw = client.consensus_data(INDICATOR, ids, case.lower, case.upper)
    if raw is None or raw.empty:
        raise ValueError("original failed batch unexpectedly returned no records")
    selected = consensus_frame(INDICATOR, raw, "latest-source-verify", ids, case.lower, case.upper)
    # Independent whole-row latest selection, then run normalization without
    # duplicate identities. No old field is used to fill the chosen source row.
    source = raw.reset_index()
    identity = ["order_book_id","date","fiscal_year",*IDENTITY_FIELDS]
    latest = source.sort_values(["rice_create_tm","create_tm"],kind="stable").drop_duplicates(identity,keep="last")
    latest = latest.set_index(["order_book_id","date"])
    expected = consensus_frame(INDICATOR, latest, "expected-latest", ids, case.lower, case.upper)
    assert_values(expected, selected, INDICATOR)
    target = selected.loc[selected.order_book_id.eq(case.stock) & selected.report_key.eq(case.report_key)]
    assert len(target) == 1
    for name, value in case.expected_values.items():
        actual = target[name].iloc[0]
        assert pd.isna(actual) if value is None else actual == value, (name,actual,value)
    assert target.rice_create_tm.iloc[0] == pd.Timestamp(case.rice_time,tz="Asia/Shanghai")
    assert target.create_tm.iloc[0] == pd.Timestamp(case.provider_time,tz="Asia/Shanghai")

    spec = DATASET_SPECS[INDICATOR]
    # Exact target identity: seed its earlier whole source row, then prove
    # latest publication and reverse replay preserve the chosen full record.
    target_row = target.iloc[0]
    match = source.order_book_id.eq(case.stock) & pd.to_datetime(source.date).dt.date.eq(target_row.report_date)
    match &= source.fiscal_year.eq(target_row.fiscal_year)
    for name in IDENTITY_FIELDS:
        value = target_row[name]
        match &= source[name].isna() if pd.isna(value) else source[name].eq(value)
    older = source.loc[match].sort_values(["rice_create_tm","create_tm"],kind="stable").iloc[:1]
    older = older.set_index(["order_book_id","date"])
    older = consensus_frame(INDICATOR, older, "earlier-source", ids, case.lower, case.upper)
    storage.insert_frame(spec.table, older)
    cs = ConsensusStorage(storage)
    stage, _ = storage.prepare_partition_stage(spec,"latest-source-batch")
    cs.replace_batch(spec, stage, ids, selected)
    for _ in range(2):
        cs.publish(spec, stage, preserve_newer_source=True, allow_equal_source=True)
        assert_values(selected, storage.table_frame(spec.table), INDICATOR)
    cs.replace_batch(spec,stage,[case.stock],older)
    cs.publish(spec,stage,preserve_newer_source=True,allow_equal_source=True)
    assert_values(selected,storage.table_frame(spec.table),INDICATOR)
    storage.discard_partition_stage(spec,"latest-source-batch")

    first = min(selected.report_date)
    last = max(selected.report_date) + timedelta(days=14)
    trading = set(client.trading_dates(first,last))
    calendar = pd.date_range(first,last)
    storage.insert_frame("ricequant_trading_calendar",pd.DataFrame({"calendar_date":calendar.date,
        "is_trading_day":[int(day in trading) for day in calendar.date]}))
    manager = DWDManager()
    manager.settings = manager.settings.model_copy(update={"database":manager.settings.database.model_copy(update={
        "db_name":storage.database,"db_type":"clickhouse","host":"127.0.0.1","port":18123,
        "user":"factor_test","password":"factor-test-only"})})
    for _ in range(2):
        manager.sync_table("dwd_"+spec.table)
        assert_values(selected,storage.table_frame("dwd_"+spec.table),INDICATOR)
    return {"source_rows":len(raw),"latest_rows":len(selected),"discarded_rows":len(raw)-len(selected),
            "stock_count":len(ids),"selected_stock":case.stock,"selected_rice_time":str(target.rice_create_tm.iloc[0]),
            "selected_provider_time":str(target.create_tm.iloc[0]),"target_values_preserved":True,
            "all_latest_source_values_equal":True,"older_replay_keeps_latest_record":True,
            "ods_dwd_values_equal":True,"repeat_publication_idempotent":True,
            "consensus_requests":1,"calendar_requests":1}


def main():
    if os.environ.get("RICEQUANT_LATEST_VERIFY_ISOLATED") != "1":
        raise SystemExit("requires RICEQUANT_LATEST_VERIFY_ISOLATED=1 and disposable ClickHouse on 127.0.0.1:18123")
    parser = argparse.ArgumentParser()
    parser.add_argument("--case",choices=tuple(CASES),default="bxjc")
    case = CASES[parser.parse_args().case]
    original = RiceQuantSettings.load()
    production = RiceQuantStorage(original.database)
    admin = RiceQuantStorage(DatabaseSettings("127.0.0.1",port=18123,user="factor_test",password="factor-test-only"))
    name = "rq_consensus_latest_verify_"+uuid.uuid4().hex
    admin.client.command(f"CREATE DATABASE `{name}`")
    storage = RiceQuantStorage(replace(original.database,host="127.0.0.1",port=18123,user="factor_test",
        password="factor-test-only",database=name,secure=False))
    try:
        before, ids = production_snapshot(production,case)
        for table in (DATASET_SPECS[INDICATOR].table,"ricequant_trading_calendar"):
            storage.client.command(TABLE_SCHEMAS[table].create_sql(name))
        client = RqDataClient(original.token)
        client.initialize()
        quota = client.quota()
        if not quota.unlimited and quota.bytes_remaining < 128*1024*1024:
            raise RuntimeError("insufficient quota reserve for one-batch source verification")
        result = verify(storage,client,ids,case)
        after, _ = production_snapshot(production,case)
        assert before == after,"production work changed during verification; no test writes were directed there"
        result.update(production_checkpoint_unchanged=True,production_stage_rows=before["stage_fingerprint"][0]
            if before["stage_fingerprint"] else None,production_last_id=before["cursor"]["last_id"],
            quota_bytes=max(0,client.quota().bytes_used-quota.bytes_used))
        print(json.dumps(result))
    finally:
        storage.client.close()
        production.client.close()
        admin.client.command(f"DROP DATABASE `{name}` SYNC")
        admin.client.close()


if __name__ == "__main__":main()
