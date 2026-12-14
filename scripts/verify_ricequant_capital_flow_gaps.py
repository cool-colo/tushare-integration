"""Original failed batch; writes only to disposable ClickHouse on port 18123."""
from dataclasses import replace
from datetime import date
import json
import os
import uuid

import numpy as np
import pandas as pd

from ricequant_integration.client import RqDataClient
from ricequant_integration.data_gaps import CAPITAL_FLOW_DATASET as DATASET, gap_records
from ricequant_integration.runner import RiceQuantRunner
from ricequant_integration.schema import TABLE_SCHEMAS, STATE_DDL, ESTIMATE_DDL
from ricequant_integration.settings import DatabaseSettings, RiceQuantSettings
from ricequant_integration.specs import DATASET_SPECS
from ricequant_integration.state import StateStore
from ricequant_integration.storage import RiceQuantStorage
from ricequant_integration.transform import stock_capital_flow_minute_frame

DAY=date(2026,2,9)
BAD=["688799.XSHG","688802.XSHG"]
STAGE="ricequant_stock_capital_flow_minute_stage_20260209"


def production_snapshot(storage):
    state=StateStore(storage,"read-only-capital-gap-verification")
    work=state.latest(DATASET,str(DAY))
    if not work or work.cursor["last_order_book_id"]!="688528.XSHG":
        raise ValueError("original failed checkpoint has changed; do not emulate a different work interval")
    fingerprint=list(storage.client.query(f"SELECT count(),groupBitXor(cityHash64(_record_hash)) "
                                         f"FROM {storage.db}.`{STAGE}`").first_row)
    return dict(status=work.status,cursor=work.cursor,row_count=work.row_count,fingerprint=fingerprint)


def assert_values(expected,actual):
    keys=list(DATASET_SPECS[DATASET].primary_key)
    expected,actual=expected.copy(),actual.copy()
    for frame in (expected,actual):
        frame["datetime"]=pd.to_datetime(frame.datetime,utc=True)
        frame["trading_date"]=pd.to_datetime(frame.trading_date).dt.date
        frame["_record_hash"]=frame._record_hash.map(lambda v:v.decode() if isinstance(v,bytes) else v)
    expected=expected.sort_values(keys).reset_index(drop=True);actual=actual.sort_values(keys).reset_index(drop=True)
    assert len(expected)==len(actual) and not actual.duplicated(keys).any()
    for key in keys:assert expected[key].tolist()==actual[key].tolist(),key
    for name in ("buy_volume","sell_volume","buy_value","sell_value"):
        assert np.array_equal(expected[name].to_numpy(dtype="float64",na_value=np.nan),
                              actual[name].to_numpy(dtype="float64",na_value=np.nan),equal_nan=True),name
    assert expected._record_hash.tolist()==actual._record_hash.tolist()


class RecordingClient(RqDataClient):
    def __init__(self,token):super().__init__(token);self.calls=[];self.frames=[]
    def stock_capital_flow_minute(self,ids,day):
        raw=super().stock_capital_flow_minute(ids,day)
        self.calls.append((list(ids),day));self.frames.append(raw)
        return raw


def simulated_source(ids,day,value):
    index=pd.MultiIndex.from_product([ids,[pd.Timestamp(day)+pd.Timedelta(hours=9,minutes=31)]],
                                     names=["order_book_id","datetime"])
    return pd.DataFrame(dict(buy_volume=value,sell_volume=0.,buy_value=value*10,sell_value=0.),index=index)


def verify(storage,production,original):
    before=production_snapshot(production)
    ins=production.client.query_df(f"SELECT * FROM {production.db}.ricequant_instrument "
                                  "WHERE snapshot_date=toDate('2026-02-09')")
    ids=RiceQuantRunner._active_order_book_ids(ins,DAY)
    pending=[i for i in ids if i>before["cursor"]["last_order_book_id"]]
    assert len(pending)==187 and pending[0]=="688529.XSHG" and pending[-1]=="689009.XSHG"
    samples=[r[0] for r in production.client.query(
        f"SELECT DISTINCT order_book_id FROM {production.db}.`{STAGE}` ORDER BY order_book_id LIMIT 4").result_rows]
    prefix=production.client.query_df(f"SELECT * FROM {production.db}.`{STAGE}` "
        "WHERE order_book_id IN {ids:Array(String)}",parameters={"ids":samples})
    spec=DATASET_SPECS[DATASET]
    stage,_=storage.prepare_daily_stage(spec,DAY);storage.insert_frame(stage,prefix)
    old_gap=stock_capital_flow_minute_frame(simulated_source(BAD,DAY,5.),DAY,"isolated-old-data")
    storage.insert_frame(spec.table,old_gap)
    state=StateStore(storage,"isolated-legacy-checkpoint")
    state.coverage_event(spec,str(DAY),"partial",range_start=str(DAY),range_end=str(DAY),
                         cursor=before["cursor"],row_count=len(prefix))
    client=RecordingClient(original.token);client.initialize();quota=client.quota()
    if not quota.unlimited and quota.bytes_remaining<128*1024*1024:
        raise RuntimeError("insufficient quota reserve for one failed batch plus two gap stocks")
    isolated_settings=replace(original,database=replace(original.database,host="127.0.0.1",port=18123,
        user="factor_test",password="factor-test-only",database=storage.database,secure=False))
    runner=RiceQuantRunner(isolated_settings,client=client,storage=storage,today=DAY)
    runner._sync_instruments=lambda day:ins
    runner._sync_stock_bars(DATASET,"bootstrap",[DAY],DAY,DAY)
    assert client.calls==[(pending,DAY)]
    raw=client.frames[0]
    dates=raw.index.get_level_values("datetime").date
    bad_ids=set(raw.index.get_level_values("order_book_id")[dates!=DAY])
    assert bad_ids==set(BAD)
    valid_raw=raw.loc[~raw.index.get_level_values("order_book_id").isin(bad_ids)]
    valid=stock_capital_flow_minute_frame(valid_raw,DAY,runner.run_id)
    expected=pd.concat([prefix,valid,old_gap],ignore_index=True)
    assert_values(expected,storage.table_frame(spec.table))
    gaps=gap_records(runner.state)
    assert len(gaps)==2 and all(g["reason"]=="out_of_request_date" for g in gaps)
    assert runner.state.latest(DATASET,str(DAY)).status=="published_with_gaps"
    assert not storage.client.query(f"EXISTS TABLE {storage.db}.`{stage}`").first_row[0]
    runner._sync_stock_bars(DATASET,"bootstrap",[DAY],DAY,DAY)
    assert client.calls[-1]==(BAD,DAY) and len(client.calls)==2
    assert_values(expected,storage.table_frame(spec.table))
    assert all(g["attempts"]==2 for g in gap_records(runner.state))
    # Simulate the future provider repair; do not invent a production date fix.
    client.stock_capital_flow_minute=lambda ids,day:simulated_source(ids,day,200.)
    runner._sync_stock_bars(DATASET,"bootstrap",[DAY],DAY,DAY)
    expected=pd.concat([prefix,valid,stock_capital_flow_minute_frame(simulated_source(BAD,DAY,200.),DAY,runner.run_id)],ignore_index=True)
    assert_values(expected,storage.table_frame(spec.table))
    assert gap_records(runner.state)==[] and len(gap_records(runner.state,include_resolved=True))==2
    assert runner.state.latest(DATASET,str(DAY)).status=="complete"
    assert not storage.client.query(f"EXISTS TABLE {storage.db}.`{stage}`").first_row[0]
    after=production_snapshot(production);assert before==after,"production checkpoint/stage changed during verification"
    return dict(source_batch_stocks=len(pending),source_rows=len(raw),quarantined_rows=int((dates!=DAY).sum()),
        gap_stocks=BAD,valid_rows=len(valid),legacy_sample_rows=len(prefix),original_stage_rows=before["row_count"],
        normal_source_values_and_hashes_preserved=True,old_gap_rows_not_deleted=True,
        wrong_date_records_not_inserted=True,gaps_persisted_in_existing_state_table=True,
        retry_only_requests_gap_stocks=True,empty_healthy_update_does_not_replace_ods=True,
        simulated_valid_provider_repair_closes_gaps=True,partial_then_complete_status_correct=True,
        persistent_stage_cleaned=True,production_checkpoint_unchanged=True,production_last_id=before["cursor"]["last_order_book_id"])


def main():
    if os.environ.get("RICEQUANT_CAPITAL_GAP_VERIFY_ISOLATED")!="1":
        raise SystemExit("requires RICEQUANT_CAPITAL_GAP_VERIFY_ISOLATED=1 and disposable ClickHouse on 127.0.0.1:18123")
    settings=RiceQuantSettings.load();production=RiceQuantStorage(settings.database)
    isolated=DatabaseSettings("127.0.0.1",port=18123,user="factor_test",password="factor-test-only")
    admin=RiceQuantStorage(isolated);name="rq_capital_gap_verify_"+uuid.uuid4().hex
    admin.client.command(f"CREATE DATABASE `{name}`")
    storage=RiceQuantStorage(replace(isolated,database=name))
    try:
        storage.client.command(TABLE_SCHEMAS[DATASET_SPECS[DATASET].table].create_sql(name))
        storage.client.command(STATE_DDL.format(database=name))
        storage.client.command(ESTIMATE_DDL.format(database=name))
        print(json.dumps(verify(storage,production,settings)))
    finally:
        storage.client.close();production.client.close()
        admin.client.command(f"DROP DATABASE `{name}` SYNC");admin.client.close()


if __name__=="__main__":main()
