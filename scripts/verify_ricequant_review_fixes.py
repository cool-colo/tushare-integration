"""Review-fix verification in a disposable localhost:18123 database only."""
from dataclasses import replace
from datetime import date
import json
import os
import uuid

import numpy as np
import pandas as pd

from ricequant_integration.client import RqDataClient
from ricequant_integration.consensus_sources import CONSENSUS_SOURCES, INDICATOR, COMP
from ricequant_integration.consensus_storage import ConsensusStorage
from ricequant_integration.factor_catalog import FACTOR_TABLE, FACTOR_DATASET
from ricequant_integration.factor_ingestion import factor_frame
from ricequant_integration.factor_storage import FactorStorage
from ricequant_integration.schema import TABLE_SCHEMAS
from ricequant_integration.settings import DatabaseSettings, RiceQuantSettings
from ricequant_integration.specs import DATASET_SPECS
from ricequant_integration.storage import RiceQuantStorage
from ricequant_integration.transform import add_metadata
from scripts.verify_ricequant_consensus import (
    report_synthetic_row, report_storage_checks, synthetic_checks, empty_stage_checks, assert_values,
)
from scripts.verify_ricequant_factor_daily import synthetic_frame, assert_values as assert_factor_values
from tushare_integration.dwd import DWDManager


IDS = ["000001.XSHE", "600519.XSHG"]
FACTORS = ["pe_ratio_ttm", "return_on_equity"]
LOWER, UPPER = date(2015, 1, 5), date(2015, 1, 6)


def storage_checks(storage):
    spec = DATASET_SPECS[FACTOR_DATASET]
    old = synthetic_frame([(f, d, i, 9.9) for f in FACTORS for d in (LOWER, UPPER) for i in IDS])
    storage.insert_frame(FACTOR_TABLE, old)
    source = pd.DataFrame([(IDS[0], LOWER, FACTORS[0], None)],
                          columns=["order_book_id", "date", "factor_name", "factor_value"])
    change = factor_frame(source, FACTORS, IDS, LOWER, UPPER, [LOWER, UPPER], "isolated")
    stage, _ = storage.prepare_partition_stage(spec, "actual_returned_null")
    fs = FactorStorage(storage)
    fs.replace_batch(spec, stage, IDS, FACTORS, change)
    expected = old.copy()
    expected.loc[expected.factor_name.eq(FACTORS[0]) & expected.order_book_id.eq(IDS[0])
                 & expected.trading_date.eq(LOWER), "factor_value"] = np.nan
    for _ in range(2):
        fs.publish_month(spec, stage, 201501)
        assert_factor_values(expected, storage.table_frame(FACTOR_TABLE))
    assert fs.statistics(stage)[FACTORS[0]]["rows"] == 1
    storage.discard_partition_stage(spec, "actual_returned_null")

    # Synthetic calendar tests the next-day projection, not actual market holidays.
    dates = pd.date_range("2015-04-01", "2015-06-15")
    storage.insert_frame("ricequant_trading_calendar", pd.DataFrame({
        "calendar_date": dates.date, "is_trading_day": (dates.dayofweek < 5).astype(int)}))
    manager = DWDManager()
    manager.settings = manager.settings.model_copy(update={"database": manager.settings.database.model_copy(update={
        "db_name": storage.database, "db_type": "clickhouse", "host": "127.0.0.1", "port": 18123,
        "user": "factor_test", "password": "factor-test-only"})})
    cs, spec = ConsensusStorage(storage), DATASET_SPECS[INDICATOR]
    row = report_synthetic_row("z", date(2015, 5, 1), date(2015, 5, 10), 9.9)
    row["create_tm"] = row["rice_create_tm"]
    row["order_book_id"] = IDS[0]  # Separate from the old synthetic helper's stock.
    storage.insert_frame(spec.table, add_metadata(pd.DataFrame([row]), "consensus.get_indicator", "original"))
    stage, _ = storage.prepare_partition_stage(spec, "receipt_order")
    values = []
    for receipt, value in [(date(2015, 5, 2), 1.25), (date(2015, 5, 10), None),
                           (None, 3.5), (date(2015, 5, 11), 4.5)]:
        row = report_synthetic_row("z", date(2015, 5, 1), receipt or date(2015, 5, 1), value)
        row["create_tm"] = row["rice_create_tm"] if receipt is not None else None
        row["order_book_id"] = IDS[0]
        if receipt is None:
            row["rice_create_tm"] = None
        change = add_metadata(pd.DataFrame([row]), "consensus.get_indicator", "change")
        cs.replace_batch(spec, stage, [IDS[0]], change)
        cs.publish(spec, stage, preserve_newer_source=True, allow_equal_source=True)
        actual = storage.table_frame(spec.table)
        assert len(actual) == 1
        current = actual.net_profit_t.iloc[0]
        values.append(None if pd.isna(current) else float(current))
        manager.sync_table("dwd_" + spec.table)
        assert_values(actual, storage.table_frame("dwd_" + spec.table), INDICATOR)
    assert values == [9.9, None, None, 4.5], values
    storage.discard_partition_stage(spec, "receipt_order")
    reports = report_storage_checks(storage)
    aggregate = synthetic_checks(storage)
    empty = empty_stage_checks(storage)
    for dataset in (INDICATOR, COMP):
        table = CONSENSUS_SOURCES[dataset].table
        manager.sync_table("dwd_" + table)
        assert_values(storage.table_frame(table), storage.table_frame("dwd_" + table), dataset)
    return {"native_null_rows": 1, "unreturned_factor_values_preserved": True,
            "factor_retry_idempotent": True, "report_values_after_old_equal_unknown_new": values,
            "ods_dwd_values_equal": True, "end_day_guard": reports,
            "aggregate_unchanged": aggregate, "empty_stages": empty}


def api_checks(storage):
    original = RiceQuantSettings.load()
    client = RqDataClient(original.token)
    client.initialize()
    before = client.quota()
    if not before.unlimited and before.bytes_remaining < 512 * 1024 * 1024:
        return {"status": "skipped", "reason": "quota_reserve", "real_factor_requests": 0}
    source = client.stock_factor_daily(IDS, FACTORS, LOWER, UPPER)
    frame = factor_frame(source, FACTORS, IDS, LOWER, UPPER, [LOWER, UPPER], "native-api-sample")
    public = client.rq.get_factor(IDS, factor=FACTORS, start_date=LOWER, end_date=UPPER, expect_df=True, market="cn")
    public = public.reset_index().melt(id_vars=["order_book_id", "date"], value_vars=FACTORS,
                                      var_name="factor_name", value_name="factor_value")
    public["trading_date"] = pd.to_datetime(public.date).dt.date
    selected = public.merge(frame[["factor_name", "trading_date", "order_book_id"]],
                            on=["factor_name", "trading_date", "order_book_id"], validate="one_to_one")
    assert_factor_values(selected, frame)
    assert 0 < len(frame) <= len(public)
    spec = DATASET_SPECS[FACTOR_DATASET]
    stage, _ = storage.prepare_partition_stage(spec, "native-api-sample")
    fs = FactorStorage(storage)
    fs.replace_batch(spec, stage, IDS, FACTORS, frame)
    fs.publish_month(spec, stage, 201501)
    assert_factor_values(frame, fs.current_frame(FACTORS, LOWER, UPPER, IDS))
    storage.discard_partition_stage(spec, "native-api-sample")
    return {"status": "passed", "actual_rows": len(frame), "public_grid_rows": len(public),
            "real_factor_requests": 2, "quota_bytes": max(0, client.quota().bytes_used - before.bytes_used),
            "source_ods_values_equal": True}


def main():
    if os.environ.get("RICEQUANT_REVIEW_VERIFY_ISOLATED") != "1":
        raise SystemExit("requires RICEQUANT_REVIEW_VERIFY_ISOLATED=1 and disposable ClickHouse on 127.0.0.1:18123")
    settings = DatabaseSettings("127.0.0.1", port=18123, user="factor_test", password="factor-test-only")
    admin = RiceQuantStorage(settings)
    name = "rq_review_fixes_verify_" + uuid.uuid4().hex
    admin.client.command(f"CREATE DATABASE `{name}`")
    storage = RiceQuantStorage(replace(settings, database=name))
    try:
        for table in (FACTOR_TABLE, "ricequant_trading_calendar", CONSENSUS_SOURCES[INDICATOR].table,
                      CONSENSUS_SOURCES[COMP].table):
            storage.client.command(TABLE_SCHEMAS[table].create_sql(name))
        results = {"isolated_storage": storage_checks(storage)}
        if os.environ.get("RICEQUANT_REVIEW_VERIFY_API") == "1":
            results["native_sdk_sample"] = api_checks(storage)
        print(json.dumps(results))
    finally:
        storage.client.close()
        admin.client.command(f"DROP DATABASE `{name}` SYNC")
        admin.client.close()


if __name__ == "__main__":
    main()
