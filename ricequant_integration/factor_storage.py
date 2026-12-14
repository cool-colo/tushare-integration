"""Current-value factor storage. Atomic buckets, no publication ledger."""
from __future__ import annotations

from contextlib import suppress
from datetime import date
import uuid

import pandas as pd

from ricequant_integration.factor_catalog import FACTOR_TABLE, FACTOR_KEYS, FACTOR_COLUMNS, catalog_records
from ricequant_integration.storage import quote_string


def string_list(values):
    return ",".join(quote_string(str(v)) for v in values)


# NULL's sentinel is for checksum encoding only, never a replacement business value.
VALUE_DIGEST = """groupBitXor(cityHash64(factor_name, trading_date, order_book_id,
    isNull(factor_value), reinterpretAsUInt64(ifNull(factor_value, toFloat64(0)))))"""
STATS_SQL = """count() AS rows, countIf(isNotNull(factor_value) AND isFinite(factor_value)) AS finite,
    countIf(isNull(factor_value)) AS nulls, countIf(factor_value = 0) AS zeros,
    countIf(isInfinite(factor_value) AND factor_value > 0) AS positive_infinity,
    countIf(isInfinite(factor_value) AND factor_value < 0) AS negative_infinity"""


class FactorStorage:
    def __init__(self, storage):
        self.storage, self.client, self.db = storage, storage.client, storage.db

    def check_schema(self):
        row = self.client.query(
            "SELECT partition_key, sorting_key FROM system.tables WHERE database = "
            f"{quote_string(self.storage.database)} AND name = {quote_string(FACTOR_TABLE)}"
        ).result_rows
        if not row:
            raise ValueError("factor table is not initialized")
        partition = row[0][0].replace(" ", "").replace("`", "")
        sorting = row[0][1].replace(" ", "").replace("`", "")
        if (partition not in {"(toYYYYMM(trading_date),cityHash64(factor_name)%16)",
                              "tuple(toYYYYMM(trading_date),cityHash64(factor_name)%16)"}
                or sorting not in {"factor_name,trading_date,order_book_id",
                                   "(factor_name,trading_date,order_book_id)"}):
            raise ValueError("factor table schema differs; migrate explicitly before ingestion")
        columns = self.client.query(
            "SELECT name,type FROM system.columns WHERE database = "
            f"{quote_string(self.storage.database)} AND table={quote_string(FACTOR_TABLE)} ORDER BY position"
        ).result_rows
        types = ("LowCardinality(String)", "Date32", "String", "Nullable(Float64)",
                 "String", "DateTime64(6,'Asia/Shanghai')")
        if [(n,t.replace(" ","")) for n,t in columns] != list(zip(FACTOR_COLUMNS, types)):
            raise ValueError("factor table columns differ; migrate explicitly before ingestion")

    def sync_catalog(self, enabled):
        name = "_rq_factor_catalog_" + uuid.uuid4().hex
        self.client.command(f"CREATE TABLE {self.db}.`{name}` AS {self.db}.ricequant_stock_factor_catalog")
        try:
            self.storage.insert_frame(name, pd.DataFrame(catalog_records(enabled)))
            self.client.command(f"EXCHANGE TABLES {self.db}.`{name}` AND {self.db}.ricequant_stock_factor_catalog")
        finally:
            self.client.command(f"DROP TABLE IF EXISTS {self.db}.`{name}`")

    def replace_batch(self, spec, stage, ids, factors, frame):
        if set(frame.order_book_id) - set(ids) or set(frame.factor_name) - set(factors):
            raise ValueError("factor response is outside its requested batch")
        if frame.duplicated(list(FACTOR_KEYS)).any():
            raise ValueError("factor batch has duplicate business keys")
        self.client.command(
            f"ALTER TABLE {self.db}.`{stage}` DELETE WHERE order_book_id IN ({string_list(ids)}) "
            f"AND factor_name IN ({string_list(factors)}) SETTINGS mutations_sync=2"
        )
        self.storage.insert_frame(stage, frame)

    def statistics(self, stage):
        rows = self.client.query(
            f"SELECT factor_name, {STATS_SQL} FROM {self.db}.`{stage}` GROUP BY factor_name"
        ).result_rows
        return {r[0]: dict(zip(("rows", "finite", "nulls", "zeros", "positive_infinity", "negative_infinity"),
                               map(int, r[1:]))) for r in rows}

    def fingerprint(self, table, predicate="1"):
        row = self.client.query(
            f"SELECT count(), {VALUE_DIGEST} FROM {self.db}.`{table}` WHERE {predicate}"
        ).first_row
        return int(row[0]), str(row[1])

    def publish_month(self, spec, stage, month: int):
        self.storage._validate_non_null(stage, FACTOR_KEYS)
        self.storage._validate_unique(stage, FACTOR_KEYS)
        wrong = self.client.query(
            f"SELECT count() FROM {self.db}.`{stage}` WHERE toYYYYMM(trading_date) != {month}"
        ).first_row[0]
        if wrong:
            raise ValueError("factor stage contains a different month")
        buckets = sorted(int(r[0]) for r in self.client.query(
            f"SELECT DISTINCT cityHash64(factor_name)%16 FROM {self.db}.`{stage}`"
        ).result_rows)
        results = []
        for bucket in buckets:
            where = f"toYYYYMM(trading_date)={month} AND cityHash64(factor_name)%16={bucket}"
            temporary = "_rq_factor_publish_" + uuid.uuid4().hex
            self.client.command(f"CREATE TABLE {self.db}.`{temporary}` AS {self.db}.`{FACTOR_TABLE}`")
            try:
                # Update returned keys, not the whole requested interval. Missing
                # source rows are NOT evidence of a withdrawal.
                self.client.command(
                    f"INSERT INTO {self.db}.`{temporary}` SELECT old.* FROM "
                    f"(SELECT * FROM {self.db}.`{FACTOR_TABLE}` WHERE {where}) old "
                    f"LEFT ANTI JOIN (SELECT factor_name,trading_date,order_book_id FROM "
                    f"{self.db}.`{stage}` WHERE {where}) incoming USING "
                    "(factor_name,trading_date,order_book_id)"
                )
                self.client.command(
                    f"INSERT INTO {self.db}.`{temporary}` SELECT * FROM {self.db}.`{stage}` WHERE {where}"
                )
                self.storage._validate_non_null(temporary, FACTOR_KEYS)
                self.storage._validate_unique(temporary, FACTOR_KEYS)
                if self.client.query(
                    f"SELECT count() FROM {self.db}.`{temporary}` WHERE NOT ({where})"
                ).first_row[0]:
                    raise ValueError("factor publication has rows outside its bucket")
                target, prepared = self.fingerprint(FACTOR_TABLE, where), self.fingerprint(temporary)
                changed = target != prepared
                if changed:
                    self.client.command(
                        f"ALTER TABLE {self.db}.`{FACTOR_TABLE}` REPLACE PARTITION ({month},{bucket}) "
                        f"FROM {self.db}.`{temporary}`"
                    )
                results.append(dict(month=month, bucket=bucket, stored_rows=prepared[0],
                                    content_hash=prepared[1], replaced=changed))
            finally:
                with suppress(Exception):
                    self.client.command(f"DROP TABLE IF EXISTS {self.db}.`{temporary}`")
        return results

    def current_frame(self, factors, lower: date, upper: date, ids=()):
        # Use ClickHouse's hash, not Python hash(), so bucket predicates match DDL.
        names = string_list(factors)
        buckets = f"SELECT cityHash64(arrayJoin([{names}]))%16"
        where = (f"factor_name IN ({names}) AND trading_date BETWEEN {quote_string(str(lower))} "
                 f"AND {quote_string(str(upper))} AND cityHash64(factor_name)%16 IN ({buckets})")
        if ids:
            where += f" AND order_book_id IN ({string_list(ids)})"
        return self.client.query_df(f"SELECT * FROM {self.db}.`{FACTOR_TABLE}` WHERE {where}")
