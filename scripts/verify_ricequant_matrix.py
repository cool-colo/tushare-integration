"""Verify all ten source_matrix download tables in a disposable database.

This is a small authenticated test, NOT a production backfill or deployment.
"""
from __future__ import annotations

from dataclasses import replace
from datetime import date
import json
from time import monotonic
import uuid

import numpy as np
import pandas as pd

from ricequant_integration.client import RqDataClient
from ricequant_integration.matrix_sources import MATRIX_SOURCES, VALUATION_FIELDS, VALUATION_RATIO_FIELDS
from ricequant_integration.runner import RiceQuantRunner
from ricequant_integration.settings import RiceQuantSettings
from ricequant_integration.storage import RiceQuantStorage
from ricequant_integration.transform import matrix_source_frame
from tushare_integration.db_engine import ClickhouseEngine
from tushare_integration.dwd import DWDManager


CASES = {
    name: (["000001.XSHE", "600519.XSHG"], date(2015, 1, 5), date(2015, 1, 6))
    for name in MATRIX_SOURCES
}
CASES["stock_connect"] = (["000001.XSHE", "000002.XSHE"], date(2024, 6, 6), date(2024, 6, 7))
# Regression: 000892's 2014 annual revenue becomes zero on 2015-04-22;
# source ps_ratio_lyr/ttm changes from finite to +Inf, not missing.
CASES["stock_valuation"] = (["000001.XSHE", "000892.XSHE"], date(2015, 4, 21), date(2015, 4, 22))
for _name in ("stock_holder_number", "stock_main_shareholder", "stock_main_floatholder"):
    CASES[_name] = (["000001.XSHE", "600519.XSHG"], date(2023, 3, 9), date(2023, 3, 10))
for _name in ("stock_abnormal", "stock_abnormal_detail"):
    CASES[_name] = (["000037.XSHE", "002579.XSHE"], date(2024, 6, 6), date(2024, 6, 7))


class RecordingClient(RqDataClient):
    def __init__(self, token):
        super().__init__(token)
        self.expected = []

    def matrix_data(self, dataset, identifiers, start, end):
        raw = super().matrix_data(dataset, identifiers, start, end)
        frame = matrix_source_frame(dataset, raw, "verification_only")
        frame = frame.loc[frame.order_book_id.isin(identifiers)].copy()
        self.expected.append(frame)
        return raw


def hashes(frame, column="_record_hash"):
    return sorted(value.decode("ascii") if isinstance(value, bytes) else value for value in frame[column])


def verify_valuation_values(expected, actual):
    """Check stored values, not just copied hashes: Inf must not become NULL."""
    keys = ["trading_date", "order_book_id"]
    expected = expected.sort_values(keys).reset_index(drop=True)
    actual = actual.sort_values(keys).reset_index(drop=True)
    # query_df may represent Date32 as datetime64 rather than Python date.
    for frame in (expected, actual):
        frame["trading_date"] = pd.to_datetime(frame.trading_date, errors="raise").dt.date
    assert list(expected[keys].itertuples(index=False, name=None)) == list(
        actual[keys].itertuples(index=False, name=None)
    ), (expected[keys].to_dict("records"), actual[keys].to_dict("records"))
    for field in VALUATION_FIELDS:
        left = expected[field].to_numpy(dtype="float64", na_value=np.nan)
        right = actual[field].to_numpy(dtype="float64", na_value=np.nan)
        assert np.array_equal(left, right, equal_nan=True), f"stored valuation differs: {field}"
    for field in ("ps_ratio_lyr", "ps_ratio_ttm"):
        assert np.isposinf(actual[field]).any(), f"missing regression infinity: {field}"
        assert np.isfinite(actual[field]).any(), f"missing finite comparison: {field}"


def main():
    original = RiceQuantSettings.load()
    admin = RiceQuantStorage(original.database)
    name = "rq_matrix_verify_" + uuid.uuid4().hex
    admin.client.command(f"CREATE DATABASE `{name}`")
    settings = replace(original, database=replace(original.database, database=name), matrix_batch_size=1)
    storage = RiceQuantStorage(settings.database)
    client = RecordingClient(settings.token)
    manager = DWDManager()
    manager.settings = manager.settings.model_copy(update={"database":
        manager.settings.database.model_copy(update={
            "db_name": name, "db_type": "clickhouse", "host": settings.database.host,
            "port": settings.database.port, "user": settings.database.user,
            "password": settings.database.password,
        })})
    manager.db_engine = ClickhouseEngine(manager.settings)
    started = monotonic()
    results = []
    try:
        for dataset, cfg in MATRIX_SOURCES.items():
            identifiers, lower, upper = CASES[dataset]
            for _ in range(2):
                client.expected = []
                summary = RiceQuantRunner(settings, client=client, storage=storage).run(
                    "backfill", [dataset], lower, upper, instruments=identifiers
                )
                if summary.status != "complete":
                    raise RuntimeError(f"{dataset} did not complete: {summary}")
                expected = pd.concat(client.expected, ignore_index=True)
                actual = storage.table_frame(cfg.table)
                assert not actual.duplicated(list(cfg.keys)).any(), dataset
                assert hashes(actual) == hashes(expected), (dataset, len(actual), len(expected))
                if actual.empty:
                    raise AssertionError(f"{dataset} smoke sample unexpectedly empty")
                if dataset == "stock_valuation":
                    verify_valuation_values(expected, actual)
            manager.sync_table("dwd_" + cfg.table, validation_mode="strict")
            dwd = storage.table_frame("dwd_" + cfg.table)
            assert len(dwd) == len(actual), dataset
            assert hashes(dwd, "source_record_hash") == hashes(actual), dataset
            assert set(dwd.source) == {"ricequant"}
            assert set(dwd.source_history_basis) == {cfg.history_basis}
            if dwd.available_trade_date.isna().any():
                raise AssertionError(f"{dataset} smoke sample has an unmapped availability date")
            results.append({"dataset": dataset, "ods_rows": len(actual), "dwd_rows": len(dwd), "source_hashes_match": True})
            if dataset == "stock_valuation":
                verify_valuation_values(expected, dwd)
                results[-1]["source_infinity_cells_preserved"] = int(
                    np.isinf(dwd[list(VALUATION_RATIO_FIELDS)].to_numpy(dtype="float64", na_value=np.nan)).sum()
                )
        # Exercise actual ClickHouse preservation of both an unrequested date
        # and an unrequested stock within an already populated monthly partition.
        cfg = MATRIX_SOURCES["stock_turnover_rate"]
        previous = storage.table_frame(cfg.table)
        summary = RiceQuantRunner(settings, client=client, storage=storage).run(
            "backfill", ["stock_turnover_rate"], date(2015, 1, 5), date(2015, 1, 5),
            instruments=["000001.XSHE"],
        )
        assert summary.status == "complete"
        assert hashes(storage.table_frame(cfg.table)) == hashes(previous)
        print(json.dumps({"results": results, "partial_scope_preserved": True,
                          "elapsed_seconds": round(monotonic() - started, 1)}, ensure_ascii=False))
    finally:
        # Exact unique database created above; never a production database.
        admin.client.command(f"DROP DATABASE `{name}` SYNC")
        print(f"Removed disposable verification database: {name}")


if __name__ == "__main__":
    main()
