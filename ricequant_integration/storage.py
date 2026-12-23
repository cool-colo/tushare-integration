from __future__ import annotations

import hashlib
import uuid
from contextlib import closing, contextmanager, suppress
from dataclasses import dataclass
from datetime import date, datetime
from typing import Iterable

import clickhouse_connect
import pandas as pd

from ricequant_integration.schema import ESTIMATE_DDL, RUN_DDL, STATE_DDL, TABLE_SCHEMAS
from ricequant_integration.settings import DatabaseSettings
from ricequant_integration.specs import DatasetSpec, TimeSemantics


def quote_string(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def dataframe_hash(frame: pd.DataFrame, keys: Iterable[str]) -> str:
    if frame.empty:
        return hashlib.md5(b"", usedforsecurity=False).hexdigest()
    ordered = frame.sort_values(list(keys), kind="stable").copy()
    if "_record_hash" in ordered:
        payload = "\n".join(ordered["_record_hash"].astype(str)).encode()
    else:
        payload = ordered.to_json(
            orient="records", date_format="iso", default_handler=str
        ).encode()
    return hashlib.md5(payload, usedforsecurity=False).hexdigest()


@dataclass(frozen=True)
class PublishResult:
    row_count: int
    content_hash: str


class RiceQuantStorage:
    """ClickHouse storage which never relies on background deduplication."""

    def __init__(self, settings: DatabaseSettings, client=None):
        self.settings = settings
        self.database = settings.database
        self.client = client or self._connect()

    def _connect(self, **options):
        return clickhouse_connect.get_client(
            host=self.settings.host,
            port=self.settings.port,
            username=self.settings.user,
            password=self.settings.password,
            database=self.database,
            secure=self.settings.secure,
            apply_server_timezone=True,
            **options,
        )

    @property
    def db(self) -> str:
        return f"`{self.database}`"

    def initialize(self) -> None:
        for schema in TABLE_SCHEMAS.values():
            self.client.command(schema.create_sql(self.database))
        self._migrate_fund_holding_symbol_key()
        self.client.command(STATE_DDL.format(database=self.database))
        self.client.command(RUN_DDL.format(database=self.database))
        self.client.command(ESTIMATE_DDL.format(database=self.database))

    def _migrate_fund_holding_symbol_key(self) -> None:
        """Add the source identity discriminator to final and resumable stages.

        RQData can return distinct overseas securities with the same bare ticker
        and otherwise identical classification fields. Existing partial stages
        must be upgraded in place so a quota-resumed month remains usable.
        """

        tables = self.client.query(
            "SELECT name FROM system.tables "
            f"WHERE database = {quote_string(self.database)} AND "
            "(name = 'ricequant_fund_holding' OR "
            "name LIKE 'ricequant_fund_holding_stage_%')"
        ).result_rows
        for (table,) in tables:
            self.client.command(
                f"ALTER TABLE {self.db}.`{table}` ADD COLUMN IF NOT EXISTS "
                "`symbol_key` String DEFAULT ifNull(`symbol`, '') AFTER `symbol`"
            )

    @contextmanager
    def distributed_runner_lock(self, owner: str, stale_after_seconds: int = 86_400):
        """Serialize runners across hosts using atomic ClickHouse DDL.

        A hard crash leaves the tiny Memory table behind. It is considered stale
        after one day, longer than a normal quota-bounded run.
        """
        lock_table = "ricequant_runtime_lock"
        create_sql = (
            f"CREATE TABLE {self.db}.`{lock_table}` "
            "(`owner` String, `acquired_at` DateTime64(6, 'Asia/Shanghai')) ENGINE = Memory"
        )
        try:
            self.client.command(create_sql)
        except Exception as exc:
            status = self.client.query(
                "SELECT count(), if(count() = 0, 0, dateDiff('second', max(metadata_modification_time), now())) "
                "FROM system.tables "
                f"WHERE database = {quote_string(self.database)} AND name = {quote_string(lock_table)}"
            ).first_row
            exists, age_seconds = int(status[0]), int(status[1])
            if not exists or age_seconds <= stale_after_seconds:
                raise RuntimeError(
                    "another RiceQuant runner holds the distributed ClickHouse lock"
                ) from exc
            self.client.command(f"DROP TABLE {self.db}.`{lock_table}`")
            self.client.command(create_sql)
        inserted = False
        try:
            self.client.insert(
                f"{self.database}.{lock_table}",
                [[owner, datetime.now()]],
                column_names=["owner", "acquired_at"],
            )
            inserted = True
            yield
        finally:
            with suppress(Exception):
                current = ""
                if inserted:
                    current = self.client.query(
                        f"SELECT any(owner) FROM {self.db}.`{lock_table}`"
                    ).first_row[0]
                if not inserted or current == owner:
                    self.client.command(f"DROP TABLE {self.db}.`{lock_table}`")

    def insert_frame(self, table: str, frame: pd.DataFrame) -> None:
        if frame.empty:
            return
        self.client.insert_df(f"{self.database}.{table}", frame)

    def _validate_unique(self, table: str, keys: tuple[str, ...]) -> None:
        group = ", ".join(f"`{key}`" for key in keys)
        result = self.client.query(
            f"SELECT count() FROM (SELECT {group} FROM {self.db}.`{table}` "
            f"GROUP BY {group} HAVING count() > 1 LIMIT 1)"
        )
        if result.first_row[0] != 0:
            raise ValueError(
                f"duplicate primary key detected in staging table {table}: {keys}"
            )

    def _validate_non_null(self, table: str, keys: tuple[str, ...]) -> None:
        predicate = " OR ".join(f"isNull(`{key}`)" for key in keys)
        result = self.client.query(
            f"SELECT count() FROM {self.db}.`{table}` WHERE {predicate}"
        )
        if result.first_row[0] != 0:
            raise ValueError(
                f"NULL primary key detected in staging table {table}: {keys}"
            )

    def publish_partition(
        self,
        spec: DatasetSpec,
        partition_sql: str,
        frame: pd.DataFrame,
        *,
        replace_keys: tuple[str, ...] | None = None,
        replace_values: tuple[object, ...] | None = None,
        replace_range: tuple[str, date, date] | None = None,
    ) -> PublishResult:
        """Rebuild one final partition and atomically swap it into place.

        ``replace_keys`` selects the subset being refreshed. Other rows already
        in the same ClickHouse partition are copied server-side into staging.
        This makes a one-day incremental update safe for a monthly partition.
        """
        schema = TABLE_SCHEMAS[spec.table]
        stage = f"_rq_stage_{uuid.uuid4().hex}"
        self.client.command(
            f"CREATE TABLE {self.db}.`{stage}` AS {self.db}.`{spec.table}`"
        )
        try:
            if replace_keys and replace_range:
                raise ValueError("use either replace_keys or replace_range")
            if replace_keys:
                if replace_values is None or len(replace_keys) != len(replace_values):
                    raise ValueError(
                        "replace_keys and replace_values must have the same length"
                    )
                keep_predicates = []
                for key, value in zip(replace_keys, replace_values, strict=True):
                    literal = self._literal(value)
                    keep_predicates.append(f"`{key}` != {literal}")
                keep_sql = " OR ".join(keep_predicates)
                self.client.command(
                    f"INSERT INTO {self.db}.`{stage}` SELECT * FROM {self.db}.`{spec.table}` "
                    f"WHERE {schema.partition_by} = {partition_sql} AND ({keep_sql})"
                )
            elif replace_range:
                column, range_start, range_end = replace_range
                if column not in spec.primary_key:
                    raise ValueError(
                        f"replace range column must be in primary key: {column}"
                    )
                self.client.command(
                    f"INSERT INTO {self.db}.`{stage}` SELECT * FROM {self.db}.`{spec.table}` "
                    f"WHERE {schema.partition_by} = {partition_sql} "
                    f"AND NOT (`{column}` BETWEEN {quote_string(str(range_start))} AND {quote_string(str(range_end))})"
                )
            self.insert_frame(stage, frame)
            self._validate_non_null(stage, spec.primary_key)
            self._validate_unique(stage, spec.primary_key)
            wrong_partition = int(
                self.client.query(
                    f"SELECT count() FROM {self.db}.`{stage}` "
                    f"WHERE {schema.partition_by} != {partition_sql}"
                ).first_row[0]
            )
            if wrong_partition:
                raise ValueError(
                    f"staging table {stage} has {wrong_partition} rows outside partition {partition_sql}"
                )
            count = int(
                self.client.query(f"SELECT count() FROM {self.db}.`{stage}`").first_row[
                    0
                ]
            )
            content = self.client.query(
                f"SELECT lower(hex(groupBitXor(cityHash64(_record_hash)))) "
                f"FROM {self.db}.`{stage}`"
            ).first_row[0]
            if count == 0:
                # An empty authoritative response must also remove stale data.
                existing = int(
                    self.client.query(
                        f"SELECT count() FROM {self.db}.`{spec.table}` "
                        f"WHERE {schema.partition_by} = {partition_sql}"
                    ).first_row[0]
                )
                if existing:
                    self.client.command(
                        f"ALTER TABLE {self.db}.`{spec.table}` DROP PARTITION {partition_sql}"
                    )
            else:
                self.client.command(
                    f"ALTER TABLE {self.db}.`{spec.table}` REPLACE PARTITION {partition_sql} "
                    f"FROM {self.db}.`{stage}`"
                )
            return PublishResult(
                row_count=count,
                content_hash=str(content or dataframe_hash(frame, spec.primary_key)),
            )
        finally:
            with suppress(Exception):
                self.client.command(f"DROP TABLE IF EXISTS {self.db}.`{stage}`")

    def publish_source_range_stage(
        self, spec: DatasetSpec, stage: str, partition_sql: str,
        date_column: str, lower: date, upper: date,
        instruments: tuple[str, ...] = (),
    ) -> PublishResult:
        """Publish one completed interval without deleting unrequested data.

        The persistent download stage remains intact until the caller records
        completion. A new publish table on every attempt prevents preserved
        rows being copied twice after a publish/checkpoint crash.
        """
        if date_column not in spec.primary_key:
            raise ValueError("source range date must be part of the business key")
        schema = TABLE_SCHEMAS[spec.table]
        publication = f"_rq_publish_{uuid.uuid4().hex}"
        within = f"`{date_column}` BETWEEN {quote_string(str(lower))} AND {quote_string(str(upper))}"
        if instruments:
            within += " AND order_book_id IN (" + ",".join(quote_string(i) for i in instruments) + ")"
        wrong_scope = int(self.client.query(
            f"SELECT count() FROM {self.db}.`{stage}` WHERE NOT ({within})"
        ).first_row[0])
        if wrong_scope:
            raise ValueError("source stage has rows outside the authoritative interval or scope")
        self.client.command(f"CREATE TABLE {self.db}.`{publication}` AS {self.db}.`{spec.table}`")
        try:
            self.client.command(
                f"INSERT INTO {self.db}.`{publication}` SELECT * FROM {self.db}.`{spec.table}` "
                f"WHERE {schema.partition_by} = {partition_sql} AND NOT ({within})"
            )
            self.client.command(
                f"INSERT INTO {self.db}.`{publication}` SELECT * FROM {self.db}.`{stage}` WHERE {within}"
            )
            return self.publish_partition_stage(spec, publication, partition_sql)
        finally:
            with suppress(Exception):
                self.client.command(f"DROP TABLE IF EXISTS {self.db}.`{publication}`")

    def prepare_daily_stage(
        self, spec: DatasetSpec, trading_date: date
    ) -> tuple[str, bool]:
        """Create or reopen a persistent per-day stage for resumable downloads."""

        stage = f"{spec.table}_stage_{trading_date:%Y%m%d}"
        existed = bool(
            self.client.query(
                "SELECT count() FROM system.tables "
                f"WHERE database = {quote_string(self.database)} "
                f"AND name = {quote_string(stage)}"
            ).first_row[0]
        )
        self.client.command(
            f"CREATE TABLE IF NOT EXISTS {self.db}.`{stage}` AS {self.db}.`{spec.table}`"
        )
        return stage, existed

    def prepare_partition_stage(
        self, spec: DatasetSpec, stage_suffix: str
    ) -> tuple[str, bool]:
        """Create a resumable stage for a non-daily authoritative partition."""

        safe_suffix = "".join(
            character if character.isalnum() else "_" for character in stage_suffix
        )
        stage = f"{spec.table}_stage_{safe_suffix}"
        existed = bool(
            self.client.query(
                "SELECT count() FROM system.tables "
                f"WHERE database = {quote_string(self.database)} "
                f"AND name = {quote_string(stage)}"
            ).first_row[0]
        )
        self.client.command(
            f"CREATE TABLE IF NOT EXISTS {self.db}.`{stage}` AS {self.db}.`{spec.table}`"
        )
        return stage, existed

    def discard_daily_stage(self, spec: DatasetSpec, trading_date: date) -> None:
        stage = f"{spec.table}_stage_{trading_date:%Y%m%d}"
        self.client.command(f"DROP TABLE IF EXISTS {self.db}.`{stage}`")

    def discard_partition_stage(self, spec: DatasetSpec, stage_suffix: str) -> None:
        """Discard an incomplete non-daily stage whose authority bounds changed."""

        safe_suffix = "".join(
            character if character.isalnum() else "_" for character in stage_suffix
        )
        stage = f"{spec.table}_stage_{safe_suffix}"
        self.client.command(f"DROP TABLE IF EXISTS {self.db}.`{stage}`")

    def replace_daily_stage_batch(
        self,
        spec: DatasetSpec,
        stage: str,
        order_book_ids: list[str],
        frame: pd.DataFrame,
    ) -> None:
        """Replace one authoritative instrument batch inside a daily stage."""

        if not order_book_ids:
            return
        unexpected = (
            set(frame["order_book_id"].dropna().astype(str)) - set(order_book_ids)
            if "order_book_id" in frame
            else set()
        )
        if unexpected:
            raise ValueError(
                f"source returned instruments outside requested batch: {sorted(unexpected)[:5]}"
            )
        if not frame.empty and frame.duplicated(list(spec.primary_key)).any():
            raise ValueError(
                f"duplicate primary key detected in source batch for {spec.name}: {spec.primary_key}"
            )
        identifiers = ", ".join(quote_string(value) for value in order_book_ids)
        self.client.command(
            f"ALTER TABLE {self.db}.`{stage}` DELETE WHERE order_book_id IN ({identifiers}) "
            "SETTINGS mutations_sync = 2"
        )
        self.insert_frame(stage, frame)

    def replace_partition_stage_batch(
        self,
        spec: DatasetSpec,
        stage: str,
        key_column: str,
        requested_values: list[str],
        frame: pd.DataFrame,
    ) -> None:
        """Replace one requested-identifier batch in a persistent stage."""

        if not requested_values:
            return
        if key_column not in spec.primary_key:
            raise ValueError(f"stage batch key must be in primary key: {key_column}")
        unexpected = (
            set(frame[key_column].dropna().astype(str)) - set(requested_values)
            if key_column in frame
            else set()
        )
        if unexpected:
            raise ValueError(
                f"source returned {key_column} values outside requested batch: "
                f"{sorted(unexpected)[:5]}"
            )
        if not frame.empty and frame.duplicated(list(spec.primary_key)).any():
            raise ValueError(
                f"duplicate primary key detected in source batch for {spec.name}: "
                f"{spec.primary_key}"
            )
        values = ", ".join(quote_string(value) for value in requested_values)
        self.client.command(
            f"ALTER TABLE {self.db}.`{stage}` DELETE WHERE `{key_column}` IN ({values}) "
            "SETTINGS mutations_sync = 2"
        )
        self.insert_frame(stage, frame)

    def publish_partition_stage(
        self,
        spec: DatasetSpec,
        stage: str,
        partition_sql: str,
        *,
        allow_empty: bool = True,
    ) -> PublishResult:
        """Validate and atomically publish a completed persistent partition stage."""

        schema = TABLE_SCHEMAS[spec.table]
        self._validate_non_null(stage, spec.primary_key)
        self._validate_unique(stage, spec.primary_key)
        wrong_partition = int(
            self.client.query(
                f"SELECT count() FROM {self.db}.`{stage}` "
                f"WHERE {schema.partition_by} != {partition_sql}"
            ).first_row[0]
        )
        if wrong_partition:
            raise ValueError(
                f"partition stage {stage} has {wrong_partition} rows outside {partition_sql}"
            )
        count = int(
            self.client.query(f"SELECT count() FROM {self.db}.`{stage}`").first_row[0]
        )
        if not count and not allow_empty:
            raise ValueError(f"refusing to publish empty {spec.name} partition")
        if count:
            content = str(
                self.client.query(
                    f"SELECT lower(hex(groupBitXor(cityHash64(_record_hash)))) "
                    f"FROM {self.db}.`{stage}`"
                ).first_row[0]
            )
            self.client.command(
                f"ALTER TABLE {self.db}.`{spec.table}` REPLACE PARTITION {partition_sql} "
                f"FROM {self.db}.`{stage}`"
            )
        else:
            content = dataframe_hash(pd.DataFrame(), spec.primary_key)
            self.client.command(
                f"ALTER TABLE {self.db}.`{spec.table}` DROP PARTITION {partition_sql}"
            )
        self.client.command(f"DROP TABLE {self.db}.`{stage}`")
        return PublishResult(row_count=count, content_hash=content)

    def stage_count(self, stage: str) -> int:
        return int(self.client.query(f"SELECT count() FROM {self.db}.`{stage}`").first_row[0])

    def publish_earnings_history(self, spec, stage, days, expected_rows):
        self._validate_non_null(stage, spec.primary_key)
        self._validate_unique(stage, spec.primary_key)
        records = self.client.query(
            f"SELECT info_date, count(), lower(hex(groupBitXor(cityHash64(_record_hash)))) "
            f"FROM {self.db}.`{stage}` GROUP BY info_date"
        ).result_rows
        results = {day: PublishResult(count, digest) for day, count, digest in records}
        if results.keys() - set(days) or sum(result.row_count for result in results.values()) != expected_rows:
            raise ValueError(f"unexpected dates or row count in {stage}")
        existing = self.client.query(
            f"SELECT DISTINCT info_date FROM {self.db}.`{spec.table}` "
            f"WHERE info_date BETWEEN '{days[0]}' AND '{days[-1]}'"
        ).result_rows
        erased = {day for day, in existing}.intersection(days) - results.keys()
        if erased:
            raise ValueError(f"refusing to erase {spec.name} announcements on {min(erased)}")
        empty = PublishResult(0, dataframe_hash(pd.DataFrame(), spec.primary_key))
        for day in days:
            if day in results:
                self.client.command(
                    f"ALTER TABLE {self.db}.`{spec.table}` REPLACE PARTITION '{day}' FROM {self.db}.`{stage}`"
                )
            else:
                results[day] = empty
        return results

    def publish_daily_stage(
        self,
        spec: DatasetSpec,
        stage: str,
        trading_date: date,
        *,
        allow_empty: bool = False,
        expected_rows: int | None = None,
    ) -> PublishResult:
        """Validate and atomically publish a complete all-market daily partition."""

        self._validate_non_null(stage, spec.primary_key)
        self._validate_unique(stage, spec.primary_key)
        schema = TABLE_SCHEMAS[spec.table]
        # Daily source tables do not all call their date ``trading_date``.
        # Their schema contract is a single bare date partition column, so use
        # it directly instead of guessing a shared source field name.
        date_column = schema.partition_by
        if not date_column.isidentifier():
            raise ValueError(
                f"daily table {spec.table} must partition by one date column, "
                f"got {date_column!r}"
            )
        day = quote_string(str(trading_date))
        wrong_dates = int(
            self.client.query(
                f"SELECT count() FROM {self.db}.`{stage}` "
                f"WHERE `{date_column}` != toDate({day})"
            ).first_row[0]
        )
        if wrong_dates:
            raise ValueError(
                f"daily staging {stage} contains {wrong_dates} rows outside {trading_date}"
            )
        count = int(
            self.client.query(f"SELECT count() FROM {self.db}.`{stage}`").first_row[0]
        )
        if expected_rows is not None and count != expected_rows:
            raise ValueError(f"daily staging {stage} contains {count} rows, expected {expected_rows}")
        if not count and not allow_empty:
            raise ValueError(
                f"refusing to publish empty all-market {spec.name} day: {trading_date}"
            )
        if count:
            content = str(
                self.client.query(
                    f"SELECT lower(hex(groupBitXor(cityHash64(_record_hash)))) "
                    f"FROM {self.db}.`{stage}`"
                ).first_row[0]
            )
            self.client.command(
                f"ALTER TABLE {self.db}.`{spec.table}` REPLACE PARTITION {day} "
                f"FROM {self.db}.`{stage}`"
            )
        else:
            content = dataframe_hash(pd.DataFrame(), spec.primary_key)
            if date_column == "info_date":
                if self.client.query(f"SELECT count() FROM {self.db}.`{spec.table}` WHERE info_date = {day}").first_row[0]:
                    raise ValueError(f"refusing to erase existing disclosures for {trading_date}")
            else:
                self.client.command(f"ALTER TABLE {self.db}.`{spec.table}` DROP PARTITION {day}")
        self.client.command(f"DROP TABLE {self.db}.`{stage}`")
        return PublishResult(row_count=count, content_hash=content)

    def publish_capital_flow_stage(self, spec, stage, trading_date, refreshed_ids):
        """Publish only healthy stock scopes; keep the download stage until commit.

        Unrequested stocks and pending-gap stocks retain their old ODS rows.
        Retaining old rows does not resolve a gap or assert source completeness.
        A fresh temporary candidate makes repeated/lost-ack publication idempotent.
        """
        if spec.name != "stock_capital_flow_minute":
            raise ValueError("scoped capital flow publication only supports minute capital flow")
        self._validate_non_null(stage, spec.primary_key)
        self._validate_unique(stage, spec.primary_key)
        day = quote_string(str(trading_date))
        ids = ",".join(quote_string(i) for i in sorted(set(refreshed_ids)))
        within = f"order_book_id IN ({ids})" if ids else "0"
        invalid = self.client.query(f"SELECT count() FROM {self.db}.`{stage}` WHERE trading_date!=toDate({day}) "
            f"OR toDate(datetime,'Asia/Shanghai')!=toDate({day}) OR NOT ({within})").first_row[0]
        if invalid:
            raise ValueError("capital flow stage has rows outside the validated date/stock scope")
        if not refreshed_ids:
            row = self.client.query(f"SELECT count(),lower(hex(groupBitXor(cityHash64(_record_hash)))) "
                f"FROM {self.db}.`{spec.table}` WHERE trading_date=toDate({day})").first_row
            return PublishResult(int(row[0]), str(row[1]))
        candidate = "_rq_capital_flow_publish_"+uuid.uuid4().hex
        self.client.command(f"CREATE TABLE {self.db}.`{candidate}` AS {self.db}.`{spec.table}`")
        try:
            self.client.command(f"INSERT INTO {self.db}.`{candidate}` SELECT * FROM {self.db}.`{spec.table}` "
                f"WHERE trading_date=toDate({day}) AND NOT ({within})")
            self.client.command(f"INSERT INTO {self.db}.`{candidate}` SELECT * FROM {self.db}.`{stage}`")
            return self.publish_daily_stage(spec, candidate, trading_date, allow_empty=True)
        finally:
            with suppress(Exception):
                self.client.command(f"DROP TABLE IF EXISTS {self.db}.`{candidate}`")

    def prepare_tick_day(self, trading_date: date) -> str:
        stage = f"ricequant_stock_tick_stage_{trading_date:%Y%m%d}"
        self.client.command(
            f"CREATE TABLE IF NOT EXISTS {self.db}.`{stage}` AS {self.db}.`ricequant_stock_tick`"
        )
        return stage

    def replace_tick_instrument(
        self, stage: str, order_book_id: str, frame: pd.DataFrame
    ) -> None:
        self.client.command(
            f"ALTER TABLE {self.db}.`{stage}` DELETE WHERE order_book_id = {quote_string(order_book_id)} "
            "SETTINGS mutations_sync = 2"
        )
        self.insert_frame(stage, frame)
        self._validate_unique(
            stage, ("trading_date", "order_book_id", "datetime", "tick_sequence")
        )

    def publish_tick_day(self, stage: str, trading_date: date) -> PublishResult:
        spec = __import__(
            "ricequant_integration.specs", fromlist=["DATASET_SPECS"]
        ).DATASET_SPECS["tick"]
        self._validate_non_null(stage, spec.primary_key)
        self._validate_unique(stage, spec.primary_key)
        day = quote_string(str(trading_date))
        wrong_dates = int(
            self.client.query(
                f"SELECT count() FROM {self.db}.`{stage}` WHERE trading_date != toDate({day})"
            ).first_row[0]
        )
        if wrong_dates:
            raise ValueError(
                f"tick staging {stage} contains {wrong_dates} rows outside {trading_date}"
            )
        count = int(
            self.client.query(f"SELECT count() FROM {self.db}.`{stage}`").first_row[0]
        )
        if not count:
            raise ValueError(
                f"refusing to publish empty all-market Tick day: {trading_date}"
            )
        content = str(
            self.client.query(
                f"SELECT lower(hex(groupBitXor(cityHash64(_record_hash)))) "
                f"FROM {self.db}.`{stage}`"
            ).first_row[0]
        )
        self.client.command(
            f"ALTER TABLE {self.db}.`ricequant_stock_tick` REPLACE PARTITION {day} FROM {self.db}.`{stage}`"
        )
        self.client.command(f"DROP TABLE {self.db}.`{stage}`")
        return PublishResult(row_count=count, content_hash=content)

    def table_frame(self, table: str, where: str = "1") -> pd.DataFrame:
        return self.client.query_df(f"SELECT * FROM {self.db}.`{table}` WHERE {where}")

    def count_target_rows(self, spec: DatasetSpec, target: date) -> int | None:
        if spec.time_semantics not in {TimeSemantics.TRADING_DATE, TimeSemantics.ANNOUNCEMENT_DATE}:
            return None
        date_columns = {"trading_date", "trade_date", "info_date"}.intersection(spec.primary_key)
        if len(date_columns) != 1:
            return None
        column = next(iter(date_columns))
        with closing(self._connect(
            connect_timeout=2, send_receive_timeout=12, query_retries=0, autogenerate_session_id=False,
        )) as client:
            result = client.query(
                f"SELECT count() FROM {self.db}.`{spec.table}` "
                f"WHERE `{column}` = {quote_string(target.isoformat())} "
                "SETTINGS max_execution_time = 10, timeout_before_checking_execution_speed = 0, timeout_overflow_mode = 'throw'"
            )
            return int(result.first_row[0])

    def estimate_bytes(self, dataset: str, default: int) -> int:
        result = self.client.query(
            "SELECT if(isNaN(q), toUInt64(0), toUInt64(q)) FROM ("
            f"SELECT quantile(0.8)(bytes_used) AS q FROM {self.db}.`ricequant_quota_observation` "
            f"WHERE dataset = {quote_string(dataset)} AND observed_at >= now() - INTERVAL 90 DAY)"
        )
        observed = int(result.first_row[0])
        return observed or default

    def record_quota_observation(
        self, dataset: str, slice_key: str, bytes_used: int, row_count: int
    ) -> None:
        frame = pd.DataFrame(
            [
                {
                    "event_id": uuid.uuid4().hex,
                    "dataset": dataset,
                    "slice_key": slice_key,
                    "bytes_used": max(0, bytes_used),
                    "row_count": max(0, row_count),
                    "observed_at": datetime.now(),
                }
            ]
        )
        self.insert_frame("ricequant_quota_observation", frame)

    @staticmethod
    def _literal(value: object) -> str:
        if isinstance(value, (date, datetime)):
            return quote_string(str(value))
        if isinstance(value, str):
            return quote_string(value)
        if value is None:
            return "NULL"
        return str(value)
