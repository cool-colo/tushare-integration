"""Returned-key upserts into complete monthly partitions, never append to ODS."""
from contextlib import suppress
import uuid

import pandas as pd

from ricequant_integration.consensus_sources import CONSENSUS_SOURCES, INDICATOR, COMP
from ricequant_integration.consensus_response import TARGET_PRESENT, FORECAST_PRESENT, FORECAST_FIELDS
from ricequant_integration.consensus_transform import restore_unreturned_comp_groups
from ricequant_integration.schema import TABLE_SCHEMAS
from ricequant_integration.storage import quote_string
from ricequant_integration.transform import METADATA


class ConsensusStorage:
    def __init__(self, storage):
        self.storage, self.client, self.db = storage, storage.client, storage.db
        self._prepared_stages = set()

    def check_schema(self, dataset):
        contract = CONSENSUS_SOURCES[dataset]
        schema = TABLE_SCHEMAS[contract.table]
        row = self.client.query("SELECT engine, partition_key, sorting_key FROM system.tables WHERE "
            f"database={quote_string(self.storage.database)} AND name={quote_string(contract.table)}").result_rows
        # Normalize sorting wrappers only, not the partition expression's closing parenthesis.
        if not row or row[0][0] != "MergeTree" or row[0][1].replace(" ", "").replace("`", "") != schema.partition_by:
            raise ValueError("consensus table partition differs; migrate explicitly before ingestion")
        sorting = row[0][2].replace(" ", "").replace("`", "")
        if sorting not in {",".join(contract.keys), "("+",".join(contract.keys)+")", "tuple("+",".join(contract.keys)+")"}:
            raise ValueError("consensus sorting key differs; migrate explicitly")
        columns = self.client.query("SELECT name,type FROM system.columns WHERE "
            f"database={quote_string(self.storage.database)} AND table={quote_string(contract.table)} ORDER BY position").result_rows
        expected = [(c.name,c.sql_type) for c in contract.columns] + [
            ("_source","LowCardinality(String)"), ("_api_name","LowCardinality(String)"),
            ("_batch_id","String"), ("_ingest_time","DateTime64(6, 'Asia/Shanghai')"), ("_record_hash","FixedString(32)")]
        if [(n,t.replace(" ","")) for n,t in columns] != [(n,t.replace(" ","")) for n,t in expected]:
            raise ValueError("consensus columns differ; migrate explicitly")

    def replace_batch(self, spec, stage, ids, frame):
        if set(frame.order_book_id) - set(ids) or frame.duplicated(list(spec.primary_key)).any():
            raise ValueError("consensus batch contains unexpected or duplicate keys")
        if spec.name == COMP and stage not in self._prepared_stages:
            self.prepare_stage(spec, stage)
        scope = ",".join(quote_string(i) for i in ids)
        self.client.command(f"ALTER TABLE {self.db}.`{stage}` DELETE WHERE order_book_id IN ({scope}) SETTINGS mutations_sync=2")
        self.storage.insert_frame(stage, frame)

    def prepare_stage(self, spec, stage):
        if spec.name == COMP:
            # Upgrade only the reopened stage. Legacy accepted rows retain
            # their old semantics; no checkpoint/signature or ODS DDL changes.
            self.client.command(f"ALTER TABLE {self.db}.`{stage}` ADD COLUMN IF NOT EXISTS "
                                f"`{TARGET_PRESENT}` UInt8 DEFAULT 1")
            self.client.command(f"ALTER TABLE {self.db}.`{stage}` ADD COLUMN IF NOT EXISTS "
                                f"`{FORECAST_PRESENT}` UInt8 DEFAULT 1")
            self._prepared_stages.add(stage)

    def stage_frame(self, stage):
        return self.client.query_df(f"SELECT * FROM {self.db}.`{stage}`")

    def merge_stage_keys(self,spec,stage,ids,frame):
        """End-day supplements preserve every earlier downloaded stage row."""
        if set(frame.order_book_id)-set(ids) or frame.duplicated(list(spec.primary_key)).any():
            raise ValueError("consensus stage supplement has unexpected or duplicate keys")
        if frame.empty:
            return
        incoming = "_rq_consensus_supplement_"+uuid.uuid4().hex
        combined = "_rq_consensus_stage_merge_"+uuid.uuid4().hex
        keys = ",".join(f"`{k}`" for k in spec.primary_key)
        self.client.command(f"CREATE TABLE {self.db}.`{incoming}` AS {self.db}.`{stage}`")
        try:
            self.storage.insert_frame(incoming,frame)
            self.client.command(f"CREATE TABLE {self.db}.`{combined}` AS {self.db}.`{stage}`")
            self.client.command(f"INSERT INTO {self.db}.`{combined}` SELECT old.* FROM {self.db}.`{stage}` old "
                f"LEFT ANTI JOIN (SELECT {keys} FROM {self.db}.`{incoming}`) new USING ({keys})")
            self.client.command(f"INSERT INTO {self.db}.`{combined}` SELECT * FROM {self.db}.`{incoming}`")
            self.storage._validate_non_null(combined,spec.primary_key)
            self.storage._validate_unique(combined,spec.primary_key)
            self.client.command(f"EXCHANGE TABLES {self.db}.`{stage}` AND {self.db}.`{combined}`")
        finally:
            for name in (incoming,combined):
                with suppress(Exception):
                    self.client.command(f"DROP TABLE IF EXISTS {self.db}.`{name}`")

    def publish(self, spec, stage, *, preserve_newer_source=False, allow_equal_source=False):
        if allow_equal_source and (not preserve_newer_source or spec.name != INDICATOR):
            raise ValueError("equal source-time corrections only apply to guarded report publication")
        contract = CONSENSUS_SOURCES[spec.name]
        self.prepare_stage(spec, stage)
        self.storage._validate_non_null(stage, spec.primary_key)
        self.storage._validate_unique(stage, spec.primary_key)
        if spec.name == COMP:
            non_null_forecast = " OR ".join(f"isNotNull(`{f}`)" for f in FORECAST_FIELDS)
            invalid = self.client.query(
                f"SELECT count() FROM {self.db}.`{stage}` WHERE `{TARGET_PRESENT}` NOT IN (0,1) "
                f"OR `{FORECAST_PRESENT}` NOT IN (0,1) "
                f"OR (`{TARGET_PRESENT}`=0 AND (report_range!=3 OR isNotNull(con_targ_price))) "
                f"OR (`{FORECAST_PRESENT}`=0 AND (report_range!=3 OR {non_null_forecast})) "
                f"OR (`{TARGET_PRESENT}`=0 AND `{FORECAST_PRESENT}`=0)").first_row[0]
            if invalid:
                raise ValueError("consensus stage has invalid group presence")
        months = sorted(int(r[0]) for r in self.client.query(
            f"SELECT DISTINCT {contract.partition} FROM {self.db}.`{stage}`").result_rows)
        results = []
        for month in months:
            temporary = "_rq_consensus_publish_" + uuid.uuid4().hex
            candidates = "_rq_consensus_candidates_" + uuid.uuid4().hex if preserve_newer_source else None
            where = f"{contract.partition}={month}"
            keys = ",".join(f"`{k}`" for k in spec.primary_key)
            self.client.command(f"CREATE TABLE {self.db}.`{temporary}` AS {self.db}.`{spec.table}`")
            try:
                incoming = stage
                if candidates:
                    self.client.command(f"CREATE TABLE {self.db}.`{candidates}` AS {self.db}.`{spec.table}`")
                    # Report ordering is the same as same-response selection:
                    # rice_create_tm first, create_tm only on a primary tie.
                    # Normal refresh accepts equal complete time tuples;
                    # repair is strict. Missing tie-break times cannot prove
                    # an update is newer, so keep the existing record.
                    newer = "src.rice_create_tm > old.rice_create_tm"
                    if spec.name == INDICATOR:
                        comparison = ">=" if allow_equal_source else ">"
                        newer += (" OR (src.rice_create_tm = old.rice_create_tm "
                                  "AND isNotNull(src.create_tm) AND isNotNull(old.create_tm) "
                                  f"AND src.create_tm {comparison} old.create_tm)")
                    self.client.command(f"INSERT INTO {self.db}.`{candidates}` SELECT src.* FROM "
                        f"(SELECT * FROM {self.db}.`{stage}` WHERE {where}) src LEFT JOIN "
                        f"(SELECT {keys},rice_create_tm,create_tm,toUInt8(1) AS present FROM {self.db}.`{spec.table}` WHERE {where}) old "
                        f"USING ({keys}) WHERE ifNull(old.present,0)=0 OR "
                        "(isNotNull(src.rice_create_tm) AND (isNull(old.rice_create_tm) "
                        f"OR {newer}))")
                    incoming = candidates
                self.client.command(f"INSERT INTO {self.db}.`{temporary}` SELECT old.* FROM "
                    f"(SELECT * FROM {self.db}.`{spec.table}` WHERE {where}) old LEFT ANTI JOIN "
                    f"(SELECT {keys} FROM {self.db}.`{incoming}` WHERE {where}) incoming USING ({keys})")
                if spec.name == COMP:
                    columns = ",".join(f"`{c}`" for c in [*[c.name for c in contract.columns], *METADATA])
                    partial = f"(`{TARGET_PRESENT}`=0 OR `{FORECAST_PRESENT}`=0)"
                    self.client.command(f"INSERT INTO {self.db}.`{temporary}` SELECT {columns} "
                                        f"FROM {self.db}.`{incoming}` WHERE {where} "
                                        f"AND `{TARGET_PRESENT}`=1 AND `{FORECAST_PRESENT}`=1")
                    absent = self.client.query_df(f"SELECT * FROM {self.db}.`{incoming}` "
                                                  f"WHERE {where} AND {partial}")
                    if len(absent):
                        values = ["con_targ_price", *FORECAST_FIELDS, "report_year_t"]
                        value_columns = ",".join(f"`{c}`" for c in values)
                        previous = self.client.query_df(
                            f"SELECT {keys},{value_columns} FROM {self.db}.`{spec.table}` WHERE {where} "
                            f"AND ({keys}) IN (SELECT {keys} FROM {self.db}.`{incoming}` "
                            f"WHERE {where} AND {partial})")
                        if len(previous) == 0:
                            previous = pd.DataFrame(columns=[*spec.primary_key, *values])
                        self.storage.insert_frame(temporary, restore_unreturned_comp_groups(absent, previous))
                else:
                    self.client.command(f"INSERT INTO {self.db}.`{temporary}` SELECT * FROM {self.db}.`{incoming}` WHERE {where}")
                result = self.storage.publish_partition_stage(spec, temporary, str(month))
                results.append({"month": month, "rows": result.row_count, "hash": result.content_hash})
            finally:
                if candidates:
                    with suppress(Exception):
                        self.client.command(f"DROP TABLE IF EXISTS {self.db}.`{candidates}`")
                with suppress(Exception):
                    self.client.command(f"DROP TABLE IF EXISTS {self.db}.`{temporary}`")
        return results
