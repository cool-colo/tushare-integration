from __future__ import annotations
from contextlib import closing
from copy import deepcopy
from datetime import date
from pathlib import Path
from typing import Any

import yaml

from tushare_integration.db_engine import ClickhouseEngine, DatabaseEngineFactory
from tushare_integration.quality import QualityManager, ValidationMode, ValidationRun
from tushare_integration.settings import TushareIntegrationSettings
from tushare_integration.storage import build_raw_schema


ROOT_DIR = Path(__file__).resolve().parent.parent
DWD_SCHEMA_DIR = ROOT_DIR / "tushare_integration" / "schema" / "dwd"
ODS_SCHEMA_DIR = ROOT_DIR / "tushare_integration" / "schema"
FAR_FUTURE_TS_SQL = ClickhouseEngine.current_version_sql
# Date32上限约2299-12-31,9999会被静默截断,故区间右端哨兵用Date32可表达的远期日
FAR_FUTURE_DATE_SQL = "toDate32('2299-12-31')"
DWD_CALENDAR_TABLE = "dwd_trade_calendar"
MIN_LAYER_TRADE_DATE = "2010-01-01"
MIN_LAYER_TRADE_DATE_SQL = f"toDate32('{MIN_LAYER_TRADE_DATE}')"


COMMON_DWD_COLUMNS = [
    {"name": "instrument_id", "data_type": "str", "length": 64, "comment": "统一证券ID"},
    {"name": "instrument_type", "data_type": "str", "length": 32, "comment": "证券类型"},
    {"name": "exchange", "data_type": "str", "length": 32, "comment": "交易所"},
    {"name": "source_code", "data_type": "str", "length": 64, "comment": "源侧证券代码"},
    {"name": "event_date", "data_type": "date", "comment": "业务归属日期"},
    {"name": "available_trade_date", "data_type": "date", "comment": "最早可用交易日"},
    {"name": "sys_from", "data_type": "datetime", "comment": "版本开始时间"},
    {"name": "sys_to", "data_type": "datetime", "comment": "版本结束时间"},
    {"name": "source", "data_type": "str", "length": 32, "comment": "来源系统"},
    {"name": "source_table", "data_type": "str", "length": 64, "comment": "来源表"},
    {"name": "source_batch_id", "data_type": "str", "length": 64, "comment": "来源批次ID"},
    {"name": "source_record_hash", "data_type": "str", "length": 32, "comment": "来源记录哈希"},
]

COMMON_DWD_COLUMNS_NO_INSTRUMENT = [
    {"name": "event_date", "data_type": "date", "comment": "业务归属日期"},
    {"name": "available_trade_date", "data_type": "date", "comment": "最早可用交易日"},
    {"name": "sys_from", "data_type": "datetime", "comment": "版本开始时间"},
    {"name": "sys_to", "data_type": "datetime", "comment": "版本结束时间"},
    {"name": "source", "data_type": "str", "length": 32, "comment": "来源系统"},
    {"name": "source_table", "data_type": "str", "length": 64, "comment": "来源表"},
    {"name": "source_batch_id", "data_type": "str", "length": 64, "comment": "来源批次ID"},
    {"name": "source_record_hash", "data_type": "str", "length": 32, "comment": "来源记录哈希"},
]


def _load_yaml(path: Path) -> dict[str, Any]:
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f.read())


def _quote_column(name: str) -> str:
    return f"`{name}`"


def _nullable_copy(column: dict[str, Any]) -> dict[str, Any]:
    copied_column = deepcopy(column)
    copied_column["nullable"] = True
    copied_column.pop("default", None)
    return copied_column


def _source_column_copy(column: dict[str, Any], business_key: set[str]) -> dict[str, Any]:
    if column["name"] not in business_key:
        return _nullable_copy(column)

    copied_column = deepcopy(column)
    copied_column.pop("nullable", None)
    return copied_column


def _schema_has_column(schema: dict[str, Any], column_name: str) -> bool:
    return any(column["name"] == column_name for column in schema.get("columns", []))


class DWDManager:
    def __init__(self):
        self.settings = TushareIntegrationSettings.model_validate(
            yaml.safe_load(open("config.yaml", "r", encoding="utf-8").read())
        )
        self.db_engine = None

    def get_db_engine(self):
        if self.db_engine is None:
            self.db_engine = DatabaseEngineFactory.create(self.settings)
        return self.db_engine

    def count_target_rows(self, table_name: str, target: date) -> int | None:
        spec = self.load_spec(table_name)
        if self.settings.database.db_type != "clickhouse":
            return None
        if spec.get("target_date_column") == "info_date":
            column = "info_date"
        elif spec.get("event_date_expr") in {"src.trading_date", "src.trade_date"}:
            column = "event_date"
        else:
            return None
        db_name = self.settings.database.db_name
        qualified = f"{_quote_column(db_name)}.{_quote_column(spec['name'])}"
        engine = ClickhouseEngine(
            self.settings, connect_timeout=2, send_receive_timeout=12, query_retries=0,
            autogenerate_session_id=False,
        )
        with closing(engine.client) as client:
            result = client.query(
                f"SELECT count() FROM {qualified} WHERE {column} = '{target.isoformat()}' "
                f"AND sys_to = {FAR_FUTURE_TS_SQL} "
                "SETTINGS max_execution_time = 10, timeout_before_checking_execution_speed = 0, timeout_overflow_mode = 'throw'"
            )
            return int(result.first_row[0])

    def list_tables(self) -> list[str]:
        table_names = []
        for path in sorted(DWD_SCHEMA_DIR.glob("*.yaml")):
            spec = _load_yaml(path)
            table_names.append(spec["name"])
        return table_names

    def load_spec(self, table_name: str) -> dict[str, Any]:
        for path in DWD_SCHEMA_DIR.glob("*.yaml"):
            spec = _load_yaml(path)
            if spec["name"] == table_name:
                return spec
        raise ValueError(f"DWD table {table_name} not found")

    def load_source_schema(self, schema_name: str) -> dict[str, Any]:
        return _load_yaml(ODS_SCHEMA_DIR / f"{schema_name}.yaml")

    def _build_common_columns(self, spec: dict[str, Any]) -> list[dict[str, Any]]:
        common_columns = deepcopy(
            COMMON_DWD_COLUMNS if spec.get("with_instrument", True) else COMMON_DWD_COLUMNS_NO_INSTRUMENT
        )
        if spec.get("availability_mode") in {
            "unknown_disclosure",
            "partial_unknown_disclosure",
        }:
            # Preserve detail without inventing a public visibility date. Consumers
            # must require a populated available_trade_date before PIT selection.
            for column in common_columns:
                if column["name"] == "available_trade_date":
                    column["nullable"] = True
        extra_columns = [_nullable_copy(column) for column in spec.get("extra_columns", [])]
        return common_columns + extra_columns

    def build_schema(self, spec: dict[str, Any]) -> dict[str, Any]:
        builder = spec.get("builder", "raw_versioned")
        if builder == "security_master":
            schema = deepcopy(spec["schema"])
            schema["primary_key"] = []
            return schema
        if builder == "business_interval":
            # 业务时间轴驱动:schema在spec中显式声明,主键含业务时间维度(如in_date),
            # 不清空primary_key —— ClickHouse ORDER BY需保留in_date避免折叠历史进出。
            schema = deepcopy(spec["schema"])
            schema["partition_key"] = spec.get("partition_key", [])
            schema["indexes"] = spec.get("indexes", [])
            return schema

        source_schema = self.load_source_schema(spec["source"]["schema_name"])
        business_key = set(spec.get("business_key") or source_schema.get("primary_key", []))
        nullable_business_key = set(spec.get("nullable_business_key", []))
        source_column_excludes = set(spec.get("source_column_excludes", []))
        source_columns = [
            _nullable_copy(column)
            if column["name"] in nullable_business_key
            else _source_column_copy(column, business_key)
            for column in source_schema["columns"]
            if column["name"] not in source_column_excludes
        ]
        common_columns = self._build_common_columns(spec)

        return {
            "comment": spec["comment"],
            "primary_key": [],
            "partition_key": spec["partition_key"],
            "indexes": spec["indexes"],
            "columns": source_columns + common_columns,
        }

    def build_quarantine_schema(self, spec: dict[str, Any]) -> dict[str, Any]:
        if not spec.get("quarantine_same_time_conflicts"):
            raise ValueError(f"{spec['name']} does not define version-conflict quarantine")
        schema = deepcopy(self.build_schema(spec))
        schema["comment"] += "；同一观察时刻版本冲突隔离，不可用于PIT"
        schema["partition_key"] = ["toYear(event_date)"]
        for column in schema["columns"]:
            if column["name"] in {"available_trade_date", "sys_to"}:
                column["nullable"] = True
        schema["columns"].append({
            "name": "quarantine_reason", "data_type": "str",
            "comment": "隔离原因；保留整个冲突业务键的所有已观察版本，不择值",
        })
        return schema

    def build_sharded_source_schema(self, spec: dict[str, Any]) -> dict[str, Any]:
        source = self.load_source_schema(spec["source"]["schema_name"])
        keys = spec.get("snapshot_key") or spec.get("business_key") or source["primary_key"]
        shard_key = spec["sync_shard_key"]
        if shard_key not in keys or set(keys).intersection(spec.get("nullable_business_key", [])):
            raise ValueError("Sharded DWD staging requires a non-null business-key component")
        schema = build_raw_schema(source)
        schema["columns"] = [c for c in schema["columns"] if c["name"] not in {"_raw_json", "_api_name"}]
        for column in schema["columns"]:
            if column["name"] in keys:
                column.pop("nullable", None)
        schema["partition_key"] = [f"cityHash64(`{shard_key}`) % {int(spec['sync_shards'])}"]
        schema["indexes"] = [{"name": "dwd_source_shard_idx", "columns": keys + ["_ingest_time", "_batch_id", "_record_hash"]}]
        return schema

    def render_sharded_source_sql(self, spec: dict[str, Any], target_table_name: str) -> str:
        source = self.load_source_schema(spec["source"]["schema_name"])
        keys = spec.get("snapshot_key") or spec.get("business_key") or source["primary_key"]
        columns = self.build_sharded_source_schema(spec)["columns"]
        filters = [f"src.`{key}` IS NOT NULL" for key in keys]
        if spec.get("strict_version_keys"):
            valid_key = " AND ".join(filters)
            filters = [f"throwIf(NOT ({valid_key}), 'Missing business key in raw history') = 0"]
        filters.extend(f"({f})" for f in spec.get("source_filters", []))
        if _schema_has_column(source, "trade_date"):
            filters.append(f"src.trade_date >= {MIN_LAYER_TRADE_DATE_SQL}")
        return (f"INSERT INTO {self.settings.database.db_name}.{target_table_name} SELECT "
                + ",".join(f"src.`{c['name']}`" for c in columns)
                + f" FROM {self.settings.database.db_name}.{spec['source']['table_name']} src WHERE "
                + " AND ".join(filters))

    def sharded_source_spec(self, spec: dict[str, Any], source_table: str, shard: int) -> dict[str, Any]:
        result = deepcopy(spec)
        result["lineage_source_table"] = spec["source"]["table_name"]
        result["source"]["table_name"] = source_table
        result.setdefault("source_filters", []).append(
            f"cityHash64(src.`{spec['sync_shard_key']}`) % {int(spec['sync_shards'])} = {shard}"
        )
        return result

    def _calendar_map_sql(self, source_table: str = DWD_CALENDAR_TABLE) -> str:
        db_name = self.settings.database.db_name
        if source_table == "ricequant_trading_calendar":
            calendar_source = f"""
        SELECT
            calendar_date,
            max(is_trading_day) AS is_open
        FROM {db_name}.ricequant_trading_calendar
        GROUP BY calendar_date"""
        elif source_table == DWD_CALENDAR_TABLE:
            calendar_source = f"""
        SELECT
            event_date AS calendar_date,
            max(is_open) AS is_open
        FROM {db_name}.{source_table}
        WHERE exchange = 'SSE' AND sys_to = {FAR_FUTURE_TS_SQL}
        GROUP BY event_date"""
        else:
            raise ValueError(f"Unsupported calendar source: {source_table}")
        return f"""
calendar_map AS (
    SELECT
        calendar_date,
        -- The frame begins on the following calendar row, preserving the
        -- project's strict "next trading day" visibility convention.  The
        -- inner GROUP BY first collapses multiple ingested calendar versions;
        -- otherwise a duplicate open-day row can be mistaken for "following".
        nullIf(
            minIf(calendar_date, is_open = 1) OVER (
                ORDER BY calendar_date
                ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING
            ),
            toDate32('1970-01-01')
        ) AS next_trade_date
    FROM ({calendar_source})
)"""

    def _announcement_versions_sql(self, spec: dict[str, Any], source: str) -> str:
        keys = spec["snapshot_key"]
        group = ", ".join(map(_quote_column, keys))
        fields = [name for name in spec["business_key"] if name not in keys]
        payload = ", ".join(map(_quote_column, fields))
        projection = ", ".join(
            f"detail.1.{index} AS {_quote_column(name)}" for index, name in enumerate(fields, 1)
        )
        window = f"""PARTITION BY {group} ORDER BY _ingest_time, _batch_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"""
        return f"""
    SELECT {group}, {projection}, _ingest_time, _batch_id, _next_sys_from,
           detail.2.1 AS _record_hash, detail.2.2 AS _source,
           ann_date AS _calendar_lookup_date
    FROM (
        SELECT *, leadInFrame(_ingest_time, 1, {FAR_FUTURE_TS_SQL}) OVER ({window}) AS _next_sys_from
        FROM (
            SELECT *, arrayMap(row -> row.1, details) AS contents,
                   lagInFrame(contents) OVER ({window}) AS previous_contents,
                   lagInFrame(_ingest_time) OVER ({window}) AS previous_time
            FROM (
                SELECT {group}, _ingest_time, _batch_id,
                       arraySort(groupArray(tuple(payload, lineage))) AS details
                FROM (
                    SELECT {group}, _ingest_time, _batch_id, tuple({payload}) AS payload,
                           min(tuple(_record_hash, _source)) AS lineage
                    FROM {source}
                    GROUP BY {group}, _ingest_time, _batch_id, payload
                )
                GROUP BY {group}, _ingest_time, _batch_id
            )
        )
        WHERE contents != previous_contents AND throwIf(
            previous_time = _ingest_time AND contents != previous_contents,
            'Conflicting pledge snapshots at same time') = 0
    )
    ARRAY JOIN details AS detail"""

    def _render_generic_sync_sql(
        self, spec: dict[str, Any], target_table_name: str, *, quarantine: bool = False
    ) -> str:
        db_name = self.settings.database.db_name
        source_alias = spec.get("source_alias", "src")
        source_schema = self.load_source_schema(spec["source"]["schema_name"])
        business_key = spec.get("business_key") or source_schema.get("primary_key", [])
        if not business_key:
            raise ValueError(f"{spec['name']} requires business_key or source primary_key")
        nullable_business_key = set(spec.get("nullable_business_key", []))
        detect_conflicts = spec.get("quarantine_same_time_conflicts", False)
        if quarantine and not detect_conflicts:
            raise ValueError(f"{spec['name']} does not define version-conflict quarantine")

        source_column_excludes = set(spec.get("source_column_excludes", []))
        source_columns = [
            column["name"]
            for column in source_schema["columns"]
            if column["name"] not in source_column_excludes
        ]
        # The window input has a single source. Keeping its business-key
        # columns unqualified avoids ClickHouse losing the nested alias while
        # resolving window expressions through the outer calendar join.
        business_key_partition = ", ".join([_quote_column(column) for column in business_key])
        source_filters = [
            f"{source_alias}.{_quote_column(column)} IS NOT NULL"
            for column in business_key
            if column not in nullable_business_key
        ]
        if spec.get("strict_version_keys"):
            valid_key = " AND ".join(source_filters)
            source_filters = [f"throwIf(NOT ({valid_key}), 'Missing business key in raw history') = 0"]
        if _schema_has_column(source_schema, "trade_date"):
            source_filters.append(f"{source_alias}.`trade_date` >= {MIN_LAYER_TRADE_DATE_SQL}")
        for extra_filter in spec.get("source_filters", []):
            source_filters.append(f"({extra_filter})")
        source_filter_sql = " AND ".join(source_filters)
        source_column_select = ",\n    ".join([f"{source_alias}.{_quote_column(column)}" for column in source_columns])

        derived_selects: list[str] = []
        if spec.get("with_instrument", True):
            derived_selects.extend(
                [
                    f"{spec['instrument_id_expr']} AS `instrument_id`",
                    (
                        f"{spec['instrument_type_expr']} AS `instrument_type`"
                        if spec.get("instrument_type_expr")
                        else f"'{spec['instrument_type']}' AS `instrument_type`"
                    ),
                    f"{spec['exchange_expr']} AS `exchange`",
                    f"{spec['source_code_expr']} AS `source_code`",
                ]
            )

        availability_expr = "CAST(NULL, 'Nullable(Date32)')" if quarantine else spec['available_trade_date_expr']
        derived_selects.extend(
            [
                f"{spec['event_date_expr']} AS `event_date`",
                f"{availability_expr} AS `available_trade_date`",
                f"{source_alias}._ingest_time AS `sys_from`",
                ("CAST(NULL, 'Nullable(DateTime64(3))') AS `sys_to`" if quarantine
                 else f"{source_alias}._next_sys_from AS `sys_to`"),
                f"{source_alias}._source AS `source`",
                f"'{spec.get('lineage_source_table', spec['source']['table_name'])}' AS `source_table`",
                f"{source_alias}._batch_id AS `source_batch_id`",
                f"{source_alias}._record_hash AS `source_record_hash`",
            ]
        )

        for column in spec.get("extra_columns", []):
            derived_selects.append(f"{column['expr']} AS `{column['name']}`")
        if quarantine:
            derived_selects.append("'ambiguous_same_time_versions' AS `quarantine_reason`")

        derived_column_select = ",\n    ".join(derived_selects)
        with_items = []
        if spec.get("calendar_date_expr"):
            with_items.append(
                self._calendar_map_sql(
                    spec.get("calendar_source_table", DWD_CALENDAR_TABLE)
                )
            )

        with_item_sql = ",\n".join(with_items)
        with_clause = f"WITH\n{with_item_sql}" if with_items else ""
        calendar_join = (
            f"LEFT JOIN calendar_map ON calendar_map.calendar_date = {source_alias}._calendar_lookup_date"
            if spec.get("calendar_date_expr")
            else ""
        )
        if spec.get("calendar_offset") == 2:
            calendar_join += "\nLEFT JOIN calendar_map second_day ON second_day.calendar_date = calendar_map.next_trade_date"
        calendar_lookup_select = (
            f",\n        {spec['calendar_date_expr']} AS _calendar_lookup_date" if spec.get("calendar_date_expr") else ""
        )
        if spec.get("source_current_values"):
            if detect_conflicts or quarantine:
                raise ValueError("current-value sources cannot fabricate observation-version chains")
            # New RiceQuant ODS tables publish unique authoritative keys, not a
            # raw version log. Avoid two full-table window sorts, and do not
            # represent our daily observations as source revision histories.
            return f"""
INSERT INTO {db_name}.{target_table_name}
{with_clause}
SELECT
    {source_column_select},
    {derived_column_select}
FROM (
    SELECT {source_alias}.*, {FAR_FUTURE_TS_SQL} AS _next_sys_from
        {calendar_lookup_select}
    FROM {db_name}.{spec['source']['table_name']} {source_alias}
    WHERE {source_filter_sql}
) {source_alias}
{calendar_join}
"""
        conflict_select = ""
        previous_time_select = ""
        conflict_filter = ""
        window_source = f"{db_name}.{spec['source']['table_name']} {source_alias} WHERE {source_filter_sql}"
        if spec.get("builder") == "announcement_snapshot":
            return f"""
INSERT INTO {db_name}.{target_table_name}
{with_clause}
SELECT
    {source_column_select},
    {derived_column_select}
FROM ({self._announcement_versions_sql(spec, window_source)}) {source_alias}
{calendar_join}
"""
        version_value = "_record_hash"
        if spec.get("select_same_time_by_hash"):
            observation = f"PARTITION BY {business_key_partition}, _ingest_time"
            window_source = f"""(
                SELECT {source_alias}.*, uniqExact(_record_hash) OVER ({observation}) AS _conflict_count
                FROM {window_source}
                QUALIFY row_number() OVER ({observation} ORDER BY _record_hash, _batch_id) = 1
            ) {source_alias}"""
            version_value = "tuple(_record_hash, _conflict_count)"
        if spec.get("strict_version_keys"):
            conflict_filter = (
                f"WHERE throwIf({source_alias}._next_sys_from <= {source_alias}._ingest_time, "
                "'Invalid observation interval') = 0"
            )
        if detect_conflicts:
            window = f"""PARTITION BY {business_key_partition}
                ORDER BY _ingest_time, _batch_id, _record_hash
                ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"""
            previous_time_select = f", lagInFrame(_ingest_time) OVER ({window}) AS _prev_ingest_time"
            # Equal observation timestamps provide no chronology for different
            # payloads. Quarantine the entire identity, including earlier/later
            # observations, rather than extend a stale value through uncertainty.
            conflict_select = f""", max(toUInt8(ifNull(
                _prev_ingest_time = _ingest_time AND _prev_record_hash != _record_hash, 0
            ))) OVER ({window}) AS _key_conflict"""
            conflict_filter = f"WHERE {source_alias}._key_conflict = {1 if quarantine else 0}"

        return f"""
INSERT INTO {db_name}.{target_table_name}
{with_clause}
SELECT
    {source_column_select},
    {derived_column_select}
FROM (
    SELECT
        {source_alias}.*,
        leadInFrame(_ingest_time, 1, {FAR_FUTURE_TS_SQL}) OVER (
            PARTITION BY {business_key_partition}
            ORDER BY _ingest_time, _batch_id, _record_hash
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS _next_sys_from
        {conflict_select}
        {calendar_lookup_select}
    FROM (
        SELECT
            {source_alias}.*,
            lagInFrame({version_value}) OVER (
                PARTITION BY {business_key_partition}
                ORDER BY _ingest_time, _batch_id, _record_hash
                ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
            ) AS _prev_record_hash
            {previous_time_select}
        FROM {window_source}
    ) {source_alias}
    WHERE {source_alias}._prev_record_hash IS NULL OR {source_alias}._prev_record_hash != {version_value}
) {source_alias}
{calendar_join}
{conflict_filter}
"""

    def _render_security_master_sync_sql(self, spec: dict[str, Any], target_table_name: str) -> str:
        db_name = self.settings.database.db_name
        return f"""
INSERT INTO {db_name}.{target_table_name}
WITH
{self._calendar_map_sql()},
security_union AS (
    SELECT
        concat('stock:', src.ts_code) AS instrument_id,
        'stock' AS instrument_type,
        src.exchange AS exchange,
        src.ts_code AS source_code,
        src.symbol AS symbol,
        src.name AS instrument_name,
        src.fullname AS full_name,
        src.enname AS english_name,
        src.market AS market,
        CAST(NULL, 'Nullable(String)') AS category,
        CAST(NULL, 'Nullable(String)') AS publisher,
        src.curr_type AS currency,
        src.list_status AS list_status,
        src.list_date AS list_date,
        src.delist_date AS delist_date,
        src.area AS area,
        src.industry AS industry,
        src.is_hs AS is_hs,
        CAST(NULL, 'Nullable(String)') AS underlying_code,
        CAST(NULL, 'Nullable(Float64)') AS contract_multiplier,
        CAST(NULL, 'Nullable(String)') AS trade_unit,
        CAST(NULL, 'Nullable(String)') AS quote_unit,
        coalesce(src.list_date, toDate(src._ingest_time)) AS event_date,
        coalesce(src.list_date, calendar_map.next_trade_date, toDate(src._ingest_time)) AS available_trade_date,
        src._ingest_time AS sys_from,
        src._source AS source,
        'stock_basic_raw' AS source_table,
        src._batch_id AS source_batch_id,
        src._record_hash AS source_record_hash
    FROM {db_name}.stock_basic_raw src
    LEFT JOIN calendar_map ON calendar_map.calendar_date = toDate(src._ingest_time)
    WHERE src.ts_code IS NOT NULL

    UNION ALL

        SELECT
            concat('index:', src.ts_code) AS instrument_id,
            'index' AS instrument_type,
            arrayElement(splitByChar('.', assumeNotNull(src.ts_code)), 2) AS exchange,
            src.ts_code AS source_code,
            CAST(NULL, 'Nullable(String)') AS symbol,
            src.name AS instrument_name,
        src.fullname AS full_name,
        CAST(NULL, 'Nullable(String)') AS english_name,
        src.market AS market,
        src.category AS category,
        src.publisher AS publisher,
        CAST(NULL, 'Nullable(String)') AS currency,
        CAST(NULL, 'Nullable(String)') AS list_status,
        src.list_date AS list_date,
        src.exp_date AS delist_date,
        CAST(NULL, 'Nullable(String)') AS area,
        CAST(NULL, 'Nullable(String)') AS industry,
        CAST(NULL, 'Nullable(String)') AS is_hs,
        CAST(NULL, 'Nullable(String)') AS underlying_code,
        CAST(NULL, 'Nullable(Float64)') AS contract_multiplier,
        CAST(NULL, 'Nullable(String)') AS trade_unit,
        CAST(NULL, 'Nullable(String)') AS quote_unit,
        coalesce(src.list_date, toDate(src._ingest_time)) AS event_date,
        coalesce(src.list_date, calendar_map.next_trade_date, toDate(src._ingest_time)) AS available_trade_date,
        src._ingest_time AS sys_from,
        src._source AS source,
        'index_basic_raw' AS source_table,
        src._batch_id AS source_batch_id,
        src._record_hash AS source_record_hash
    FROM {db_name}.index_basic_raw src
    LEFT JOIN calendar_map ON calendar_map.calendar_date = toDate(src._ingest_time)
    WHERE src.ts_code IS NOT NULL

    UNION ALL

    SELECT
        concat('future:', src.ts_code) AS instrument_id,
        'future' AS instrument_type,
        src.exchange AS exchange,
        src.ts_code AS source_code,
        src.symbol AS symbol,
        src.name AS instrument_name,
        CAST(NULL, 'Nullable(String)') AS full_name,
        CAST(NULL, 'Nullable(String)') AS english_name,
        CAST(NULL, 'Nullable(String)') AS market,
        CAST(NULL, 'Nullable(String)') AS category,
        CAST(NULL, 'Nullable(String)') AS publisher,
        CAST(NULL, 'Nullable(String)') AS currency,
        CAST(NULL, 'Nullable(String)') AS list_status,
        src.list_date AS list_date,
        src.delist_date AS delist_date,
        CAST(NULL, 'Nullable(String)') AS area,
        CAST(NULL, 'Nullable(String)') AS industry,
        CAST(NULL, 'Nullable(String)') AS is_hs,
        src.fut_code AS underlying_code,
        src.multiplier AS contract_multiplier,
        src.trade_unit AS trade_unit,
        src.quote_unit AS quote_unit,
        coalesce(src.list_date, toDate(src._ingest_time)) AS event_date,
        coalesce(src.list_date, calendar_map.next_trade_date, toDate(src._ingest_time)) AS available_trade_date,
        src._ingest_time AS sys_from,
        src._source AS source,
        'fut_basic_raw' AS source_table,
        src._batch_id AS source_batch_id,
        src._record_hash AS source_record_hash
    FROM {db_name}.fut_basic_raw src
    LEFT JOIN calendar_map ON calendar_map.calendar_date = toDate(src._ingest_time)
    WHERE src.ts_code IS NOT NULL

    UNION ALL

    SELECT
        concat('fund:', src.ts_code) AS instrument_id,
        'fund' AS instrument_type,
        arrayElement(splitByChar('.', assumeNotNull(src.ts_code)), 2) AS exchange,
        src.ts_code AS source_code,
        CAST(NULL, 'Nullable(String)') AS symbol,
        src.extname AS instrument_name,
        src.cname AS full_name,
        CAST(NULL, 'Nullable(String)') AS english_name,
        src.etf_type AS market,
        CAST(NULL, 'Nullable(String)') AS category,
        CAST(NULL, 'Nullable(String)') AS publisher,
        'CNY' AS currency,
        src.list_status AS list_status,
        src.list_date AS list_date,
        CAST(NULL, 'Nullable(Date)') AS delist_date,
        CAST(NULL, 'Nullable(String)') AS area,
        CAST(NULL, 'Nullable(String)') AS industry,
        CAST(NULL, 'Nullable(String)') AS is_hs,
        src.index_code AS underlying_code,
        CAST(NULL, 'Nullable(Float64)') AS contract_multiplier,
        CAST(NULL, 'Nullable(String)') AS trade_unit,
        CAST(NULL, 'Nullable(String)') AS quote_unit,
        coalesce(src.list_date, toDate(src._ingest_time)) AS event_date,
        coalesce(src.list_date, calendar_map.next_trade_date, toDate(src._ingest_time)) AS available_trade_date,
        src._ingest_time AS sys_from,
        src._source AS source,
        'etf_basic_raw' AS source_table,
        src._batch_id AS source_batch_id,
        src._record_hash AS source_record_hash
    FROM {db_name}.etf_basic_raw src
    LEFT JOIN calendar_map ON calendar_map.calendar_date = toDate(src._ingest_time)
    WHERE src.ts_code IS NOT NULL
),
versioned AS (
    SELECT
        src.*,
        leadInFrame(src.sys_from, 1, {FAR_FUTURE_TS_SQL}) OVER (
            PARTITION BY src.instrument_id
            ORDER BY src.sys_from, src.source_batch_id, src.source_record_hash
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS sys_to
    FROM (
        SELECT
            src.*,
            lagInFrame(src.source_record_hash) OVER (
                PARTITION BY src.instrument_id
                ORDER BY src.sys_from, src.source_batch_id, src.source_record_hash
                ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
            ) AS prev_record_hash
        FROM security_union src
    ) src
    WHERE src.prev_record_hash IS NULL OR src.prev_record_hash != src.source_record_hash
)
SELECT
    instrument_id,
    instrument_type,
    exchange,
    source_code,
    symbol,
    instrument_name,
    full_name,
    english_name,
    market,
    category,
    publisher,
    currency,
    list_status,
    list_date,
    delist_date,
    area,
    industry,
    is_hs,
    underlying_code,
    contract_multiplier,
    trade_unit,
    quote_unit,
    event_date,
    available_trade_date,
    sys_from,
    sys_to,
    source,
    source_table,
    source_batch_id,
    source_record_hash
FROM versioned
"""

    def _on_or_after_calendar_map_sql(self) -> str:
        # 与_calendar_map_sql不同:这里算 >= 生效日的当日或之后最近交易日(on_or_after),
        # 而_calendar_map_sql算的是严格大于的next_trade_date。语义不可混用。
        # 关键:effective_date枚举全历史日期(而非仅trade_cal内的日期),否则早于
        # 日历起始日(1990-12-19)的in_date会join不到、平移落空。这里对每个in_date
        # 直接算 >= 它的最早交易日;若无(极晚的未来日)则回退in_date本身。
        db_name = self.settings.database.db_name
        return f"""
on_or_after_map AS (
    SELECT
        d.effective_date AS effective_date,
        o.cal_date AS on_or_after_trade_date
    FROM (
        SELECT DISTINCT 1 AS _jk, in_date AS effective_date
        FROM {db_name}.{{source_table}}
        WHERE in_date IS NOT NULL
    ) d
    ASOF LEFT JOIN (
        SELECT 1 AS _jk, event_date AS cal_date
        FROM {db_name}.{DWD_CALENDAR_TABLE}
        WHERE exchange = 'SSE' AND sys_to = {FAR_FUTURE_TS_SQL} AND is_open = 1
    ) o
        ON o._jk = d._jk AND o.cal_date >= d.effective_date
)"""

    def _render_business_interval_sync_sql(self, spec: dict[str, Any], target_table_name: str) -> str:
        db_name = self.settings.database.db_name
        source_table = spec["source"]["table_name"]
        business_key = spec.get("business_key") or ["ts_code", "l3_code", "in_date"]
        business_key_partition = ", ".join([_quote_column(column) for column in business_key])

        available_offset = spec.get("available_offset", "on_or_after")
        if available_offset not in ("on_or_after", "next"):
            raise ValueError(f"{spec['name']} unsupported available_offset: {available_offset}")

        if available_offset == "on_or_after":
            calendar_map_sql = self._on_or_after_calendar_map_sql().replace("{source_table}", source_table)
            calendar_join = "LEFT JOIN on_or_after_map ON on_or_after_map.effective_date = d.in_date"
            available_expr = "coalesce(on_or_after_map.on_or_after_trade_date, d.in_date)"
        else:
            calendar_map_sql = self._calendar_map_sql()
            calendar_join = "LEFT JOIN calendar_map ON calendar_map.calendar_date = d.in_date"
            available_expr = "coalesce(calendar_map.next_trade_date, d.in_date)"

        return f"""
INSERT INTO {db_name}.{target_table_name}
WITH
{calendar_map_sql},
dedup AS (
    SELECT *
    FROM (
        SELECT
            src.*,
            row_number() OVER (
                PARTITION BY {business_key_partition}
                ORDER BY src._ingest_time DESC, src._batch_id DESC, src._record_hash DESC
            ) AS _rn
        FROM {db_name}.{source_table} src
        WHERE src.ts_code IS NOT NULL
          AND src.l3_code IS NOT NULL
          AND src.in_date IS NOT NULL
    ) src
    WHERE src._rn = 1
)
SELECT
    d.ts_code,
    d.name,
    d.l1_code,
    d.l1_name,
    d.l2_code,
    d.l2_name,
    d.l3_code,
    d.l3_name,
    d.in_date,
    d.in_date AS event_date,
    {available_expr} AS available_date,
    if(d.is_new = 'Y', {FAR_FUTURE_DATE_SQL}, d.out_date) AS end_date,
    if(d.is_new = 'Y', 1, 0) AS is_current,
    d._source AS source,
    '{source_table}' AS source_table,
    d._batch_id AS source_batch_id,
    d._record_hash AS source_record_hash
FROM dedup d
{calendar_join}
"""

    def render_sync_sql(self, table_name: str, target_table_name: str | None = None) -> str:
        spec = self.load_spec(table_name)
        target_table_name = target_table_name or spec["name"]
        builder = spec.get("builder", "raw_versioned")
        if builder == "security_master":
            return self._render_security_master_sync_sql(spec, target_table_name)
        if builder == "business_interval":
            return self._render_business_interval_sync_sql(spec, target_table_name)
        return self._render_generic_sync_sql(spec, target_table_name)

    def render_quarantine_sql(self, table_name: str, target_table_name: str | None = None) -> str:
        spec = self.load_spec(table_name)
        return self._render_generic_sync_sql(
            spec, target_table_name or f"{table_name}_quarantine", quarantine=True
        )

    def get_required_source_tables(self, spec: dict[str, Any]) -> list[str]:
        builder = spec.get("builder", "raw_versioned")
        if builder == "security_master":
            return ["stock_basic_raw", "index_basic_raw", "fut_basic_raw", "etf_basic_raw", DWD_CALENDAR_TABLE]
        if builder == "business_interval":
            return sorted({spec["source"]["table_name"], DWD_CALENDAR_TABLE})

        required_tables = [spec["source"]["table_name"]]
        if spec.get("calendar_date_expr"):
            required_tables.append(
                spec.get("calendar_source_table", DWD_CALENDAR_TABLE)
            )
        return sorted(set(required_tables))

    def ensure_source_tables(self, spec: dict[str, Any]) -> None:
        db_name = self.settings.database.db_name
        required_tables = self.get_required_source_tables(spec)
        source_table_list = ", ".join([f"'{table_name}'" for table_name in required_tables])
        existing_tables = self.get_db_engine().query_df(
            f"""
            SELECT name
            FROM system.tables
            WHERE database = '{db_name}'
              AND name IN ({source_table_list})
            """
        )["name"].tolist()

        missing_tables = sorted(set(required_tables) - set(existing_tables))
        if missing_tables:
            calendar_hint = (
                f" Build {DWD_CALENDAR_TABLE} before syncing {spec['name']}."
                if DWD_CALENDAR_TABLE in missing_tables else ""
            )
            raise ValueError(
                f"Missing source tables for {spec['name']}: {', '.join(missing_tables)}. "
                f"Run the corresponding ODS ingestion first.{calendar_hint}"
            )

    def create_table(self, table_name: str) -> None:
        spec = self.load_spec(table_name)
        self.get_db_engine().create_table(spec["name"], self.build_schema(spec))

    def _clickhouse_table_exists(self, table_name: str) -> bool:
        db_name = self.settings.database.db_name
        result = self.get_db_engine().query_df(
            f"""
            SELECT count() AS table_count
            FROM system.tables
            WHERE database = '{db_name}'
              AND name = '{table_name}'
            """
        )
        return int(result["table_count"].iloc[0]) > 0

    def _replace_clickhouse_table_from_tmp(self, target_table: str, tmp_table: str) -> None:
        db_name = self.settings.database.db_name
        db_engine = self.get_db_engine()
        qualified_target = f"{db_name}.{target_table}"
        qualified_tmp = f"{db_name}.{tmp_table}"

        if not self._clickhouse_table_exists(target_table):
            db_engine.query(f"RENAME TABLE {qualified_tmp} TO {qualified_target}")
            return

        try:
            db_engine.query(f"EXCHANGE TABLES {qualified_target} AND {qualified_tmp}")
        except Exception:
            db_engine.query(f"DROP TABLE IF EXISTS {qualified_target}")
            db_engine.query(f"RENAME TABLE {qualified_tmp} TO {qualified_target}")
        else:
            db_engine.query(f"DROP TABLE IF EXISTS {qualified_tmp}")

    @staticmethod
    def _calendar_coverage_sql(table: str, target: date | None) -> str:
        target_checks = ""
        if target is not None:
            target_checks = f"""
               AND countIf(event_date = '{target}') = 1
               AND countIf(event_date > '{target}' AND is_open = 1) > 0"""
        return f"""
            SELECT count() AS days
            FROM {table}
            WHERE exchange = 'SSE' AND sys_to = {FAR_FUTURE_TS_SQL}
            HAVING countIf(is_open = 1) > 0
               AND count() = uniqExact(event_date)
               AND count() = dateDiff('day', min(event_date), max(event_date)) + 1
               AND countIf(isNull(is_open)) = 0
               AND countIf(is_open NOT IN (0, 1)) = 0{target_checks}
        """

    def sync_table(
        self,
        table_name: str,
        validation_mode: ValidationMode | None = None,
        skip_validation: bool = False,
        *,
        require_event_date: date | None = None,
        require_event_rows_over: int | None = None,
    ) -> ValidationRun:
        event_row_requirement = None
        if require_event_rows_over is not None:
            if require_event_date is None:
                raise ValueError("require_event_rows_over requires require_event_date")
            if type(require_event_rows_over) is not int or require_event_rows_over < 0:
                raise ValueError("require_event_rows_over must be a nonnegative integer")
            event_row_requirement = (require_event_date, require_event_rows_over)
        spec = self.load_spec(table_name)
        target_table = spec["name"]
        tmp_table = f"{target_table}_tmp"
        schema = self.build_schema(spec)
        if event_row_requirement is not None and not all(
            _schema_has_column(schema, column) for column in ("event_date", "sys_to")
        ):
            raise ValueError(f"{target_table} requires event_date and sys_to for event row validation")
        self.ensure_source_tables(spec)
        tmp_schema = deepcopy(schema)
        tmp_schema["comment"] = f"{schema['comment']} TMP"

        db_name = self.settings.database.db_name
        db_engine = self.get_db_engine()
        db_engine.query(f"DROP TABLE IF EXISTS {db_name}.{tmp_table}")
        db_engine.create_table(tmp_table, tmp_schema)
        source_tmp = None
        build_specs = [spec]
        if spec.get("sync_shards"):
            source_tmp = f"{target_table}_source_tmp"
            db_engine.query(f"DROP TABLE IF EXISTS {db_name}.{source_tmp}")
            db_engine.create_table(source_tmp, self.build_sharded_source_schema(spec))
            # One materialization freezes the input used by all shards and by
            # both clean/quarantine outputs. Every fund's full history stays in
            # one shard, so no version chain is split at a time boundary.
            db_engine.query(self.render_sharded_source_sql(spec, source_tmp))
            build_specs = [self.sharded_source_spec(spec, source_tmp, i) for i in range(int(spec["sync_shards"]))]
        for build_spec in build_specs:
            if source_tmp is None:
                db_engine.query(self.render_sync_sql(table_name, target_table_name=tmp_table))
            else:
                db_engine.query(self._render_generic_sync_sql(build_spec, tmp_table))

        quarantine_table = None
        quarantine_tmp = None
        if spec.get("quarantine_same_time_conflicts"):
            quarantine_table = f"{target_table}_quarantine"
            quarantine_tmp = f"{quarantine_table}_tmp"
            db_engine.query(f"DROP TABLE IF EXISTS {db_name}.{quarantine_tmp}")
            db_engine.create_table(quarantine_tmp, self.build_quarantine_schema(spec))
            for build_spec in build_specs:
                db_engine.query(self._render_generic_sync_sql(build_spec, quarantine_tmp, quarantine=True))

        if target_table == DWD_CALENDAR_TABLE:
            coverage = db_engine.query_df(self._calendar_coverage_sql(f"{db_name}.{tmp_table}", require_event_date))
            if coverage.empty:
                period = f" for {require_event_date}" if require_event_date is not None else ""
                raise RuntimeError(f"Invalid SSE calendar coverage{period}; publication aborted")
        elif require_event_date is not None and event_row_requirement is None and db_engine.query_df(
            f"SELECT 1 FROM {db_name}.{tmp_table} WHERE event_date = '{require_event_date}' LIMIT 1"
        ).empty:
            raise RuntimeError(f"{target_table} has no data for {require_event_date}; publication aborted")

        validation_run = QualityManager(settings=self.settings, db_engine=db_engine).validate_publish(
            layer="dwd",
            table_name=target_table,
            target_table_name=tmp_table,
            stage="pre_dwd_publish",
            mode=validation_mode,
            skip_validation=skip_validation,
            event_row_requirement=event_row_requirement,
            enforce_event_row_requirement=spec.get("enforce_event_row_requirement", False),
        )

        if self.settings.database.db_type == "clickhouse":
            if quarantine_table is not None:
                # Publish the retained evidence first; validation above must
                # succeed before either member of the pair can be replaced.
                self._replace_clickhouse_table_from_tmp(quarantine_table, quarantine_tmp)
            self._replace_clickhouse_table_from_tmp(target_table, tmp_table)
            if source_tmp is not None:
                db_engine.query(f"DROP TABLE IF EXISTS {db_name}.{source_tmp}")
            return validation_run

        if quarantine_table is not None:
            db_engine.create_table(quarantine_table, self.build_quarantine_schema(spec))
            db_engine.query(f"TRUNCATE TABLE {db_name}.{quarantine_table}")
            db_engine.query(f"INSERT INTO {db_name}.{quarantine_table} SELECT * FROM {db_name}.{quarantine_tmp}")
            db_engine.query(f"DROP TABLE IF EXISTS {db_name}.{quarantine_tmp}")

        db_engine.create_table(target_table, schema)
        db_engine.query(f"TRUNCATE TABLE {db_name}.{target_table}")
        db_engine.query(f"INSERT INTO {db_name}.{target_table} SELECT * FROM {db_name}.{tmp_table}")
        db_engine.query(f"DROP TABLE IF EXISTS {db_name}.{tmp_table}")
        if source_tmp is not None:
            db_engine.query(f"DROP TABLE IF EXISTS {db_name}.{source_tmp}")
        return validation_run

    def sync_all(
        self,
        validation_mode: ValidationMode | None = None,
        skip_validation: bool = False,
    ) -> None:
        for table_name in sorted(self.list_tables(), key=lambda name: name != DWD_CALENDAR_TABLE):
            self.sync_table(table_name, validation_mode=validation_mode, skip_validation=skip_validation)
