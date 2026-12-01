"""Preview or compact one Tushare raw table, keeping the endpoints of each unchanged observation run."""

import argparse
import os
from pathlib import Path
import re
from uuid import uuid4

import clickhouse_connect
import yaml


def identifier(name):
    if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', name):
        raise ValueError(f'Unsupported ClickHouse identifier {name!r}')
    return f'`{name}`'


SCHEMA_ROOT = Path(__file__).resolve().parents[1] / 'tushare_integration' / 'schema'
SNAPSHOT_HISTORY = {'stock_basic_raw', 'index_basic_raw', 'fut_basic_raw', 'etf_basic_raw'}
QUERY_SETTINGS = {'max_bytes_before_external_sort': 512 * 1024**2,
                  'max_bytes_before_external_group_by': 512 * 1024**2,
                  'max_memory_usage': 4 * 1024**3, 'max_threads': 2, 'max_block_size': 2048}


def history_key(table, sorting_key, columns):
    key = {column.strip() for column in sorting_key.split(',')}
    if table in SNAPSHOT_HISTORY:
        raise ValueError('Each timestamp is used by the security master history.')
    # A coarser partition is conservative: adjacent equal rows remain adjacent
    # in every finer partition used by the current table or a DWD consumer.
    for path in sorted((SCHEMA_ROOT / 'dwd').glob('*.yaml')):
        spec = yaml.safe_load(path.read_text())
        source = spec.get('source') or {}
        if source.get('table_name') != table:
            continue
        if spec.get('builder') not in ('raw_versioned', 'business_interval'):
            raise ValueError(f'Unsupported history builder for {path.stem}.')
        dwd_key = spec.get('business_key')
        if not dwd_key:
            source_path = SCHEMA_ROOT / f"{source['schema_name']}.yaml"
            dwd_key = yaml.safe_load(source_path.read_text()).get('primary_key', [])
        key.intersection_update(dwd_key)
    if not key or not key.issubset(columns):
        raise ValueError('No common, simple history key could be verified.')
    return ', '.join(map(identifier, sorted(key)))


def compact(client, database, table, apply, buckets=None, preview_bucket=None):
    if not table.endswith('_raw'):
        raise ValueError('Specify a single *_raw table.')
    db, name = map(identifier, (database, table))
    source = f'{db}.{name}'
    params = {'db': database, 'table': table}

    def metadata(sql):
        return client.query(sql, parameters=params).result_rows

    tables = metadata("""
        SELECT t.engine, d.engine, t.sorting_key, t.create_table_query,
               length(t.dependencies_table), t.uuid
        FROM system.tables AS t INNER JOIN system.databases AS d ON t.database = d.name
        WHERE t.database = {db:String} AND t.name = {table:String}
    """)
    if not tables:
        raise ValueError(f'Table {source} not found.')
    engine, db_engine, sort_key, ddl, dependents, source_uuid = tables[0]
    if (engine != 'MergeTree' or sort_key != '_ingest_time, _batch_id, _record_hash'
            or re.search(r'\bTTL\b', ddl)):
        raise ValueError('Expected a standard Tushare raw MergeTree without TTL.')
    if apply and (db_engine != 'Atomic' or dependents):
        raise ValueError('Apply requires an Atomic database and no dependent materialized views.')

    schema = metadata("""
        SELECT name, type, default_kind FROM system.columns
        WHERE database = {db:String} AND table = {table:String} ORDER BY position
    """)
    types = {column: kind for column, kind, _ in schema}
    required = {column: 'String' for column in (
        '_source', '_api_name', '_raw_json', '_batch_id', '_record_hash'
    )}
    if (any(types.get(column) != kind for column, kind in required.items())
            or not types.get('_ingest_time', '').startswith('DateTime')
            or set(types) & {'_dedup_remove', '_dedup_payload'}
            or any(default not in ('', 'DEFAULT') for _, _, default in schema)):
        raise ValueError('Unsupported raw table columns.')

    names = ', '.join(identifier(column) for column in types)

    def exact(column):
        quoted = identifier(column)
        kind = types[column].removeprefix('Nullable(').removesuffix(')')
        if kind in ('Float32', 'Float64'):
            return f'reinterpretAsUInt{kind[5:]}({quoted})'
        return quoted

    latest = client.query("""
        SELECT sorting_key FROM system.tables
        WHERE database = {db:String} AND name = {latest:String}
          AND engine = 'ReplacingMergeTree'
    """, parameters={'db': database, 'latest': table.removesuffix('_raw')}).result_rows
    if not latest:
        raise ValueError('No matching Tushare latest table with a business key.')
    key = history_key(table, latest[0][0], types)
    def comparable(column):
        value = exact(column)
        if types[column].startswith('Nullable('):
            # Encode NULL explicitly so tuple equality works on ClickHouse 25.8.
            return f'tuple(isNull({value}), ifNull({value}, defaultValueOfArgumentType(assumeNotNull({value}))))'
        return value

    identity = ', '.join(comparable(column) for column in types
                         if column not in ('_ingest_time', '_batch_id'))
    eligible = (
        "_source = 'tushare' AND _api_name != '' AND _batch_id != '' "
        "AND _record_hash != '' AND _raw_json != '' AND _ingest_time > toDateTime(0)"
    )
    # Keep boundaries around ineligible rows and timestamp ties.
    def classify(predicate):
        return f"""
            SELECT {names}, coalesce(
                ({eligible})
                AND lagInFrame(_ingest_time) OVER history < _ingest_time
                AND leadInFrame(_ingest_time) OVER history > _ingest_time
                AND lagInFrame(_dedup_payload) OVER history = _dedup_payload
                AND leadInFrame(_dedup_payload) OVER history = _dedup_payload,
                0
            ) AS _dedup_remove
            FROM (
                SELECT {names}, tuple({identity}, ({eligible})) AS _dedup_payload
                FROM {source} PREWHERE {predicate}
            )
            WINDOW history AS (
                PARTITION BY {key} ORDER BY _ingest_time, _batch_id, _record_hash
                ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING
            )
        """

    def parts(table_name=table):
        return client.query("""
            SELECT name, rows, bytes_on_disk FROM system.parts
            WHERE database = {db:String} AND table = {table:String} AND active ORDER BY name
        """, parameters={'db': database, 'table': table_name}).result_rows

    before = parts()
    source_rows = sum(rows for _, rows, _ in before)
    buckets = buckets or max(1, (source_rows + 999_999) // 1_000_000)
    if preview_bucket is not None and (apply or not 0 <= preview_bucket < buckets):
        raise ValueError('--preview-bucket requires preview mode and a valid zero-based bucket.')
    bucket_ids = range(buckets) if preview_bucket is None else (preview_bucket,)
    bucket_expression = f'cityHash64(tuple({key})) % {buckets}'
    print(f'{source} business_key_buckets={buckets:,}', flush=True)

    def classify_bucket(bucket):
        predicate = f'{bucket_expression} = {bucket}'
        return predicate, classify(predicate)

    if not apply:
        scanned = remove = 0
        for bucket in bucket_ids:
            _, classified = classify_bucket(bucket)
            rows, removed = client.query(
                f'SELECT count(), countIf(_dedup_remove) FROM ({classified})',
                settings=QUERY_SETTINGS,
            ).result_rows[0]
            scanned += rows
            remove += removed
            print(f'{source} bucket={bucket} scanned_rows={rows:,} removable_rows={removed:,}', flush=True)
        print(f'{source} total_scanned_rows={scanned:,} total_removable_rows={remove:,}', flush=True)
        return
    if not source_rows:
        return

    suffix = uuid4().hex[:12]
    backup = f'{db}.{identifier(f"{table}__before_dedup_{suffix}")}'
    print(f'Staging table (original after exchange) {backup}', flush=True)
    client.command(f'CREATE TABLE {backup} AS {source}')

    def table_uuid(table_name):
        return client.query(
            'SELECT uuid FROM system.tables WHERE database = {db:String} AND name = {table:String}',
            parameters={'db': database, 'table': table_name},
        ).result_rows[0][0]

    backup_name = f'{table}__before_dedup_{suffix}'
    stage_uuid = table_uuid(backup_name)
    projection = ', '.join(comparable(column) for column in types)
    expected = 0
    for bucket in bucket_ids:
        predicate, classified = classify_bucket(bucket)
        kept = f"SELECT {names} FROM ({classified}) WHERE NOT _dedup_remove"
        client.command(f'INSERT INTO {backup} ({names}) {kept}', settings=QUERY_SETTINGS)
        differences, count = client.query(f"""
            SELECT countIf(delta != 0), sum(staged_count) FROM (
                SELECT sum(_check_delta) AS delta, countIf(_check_delta = -1) AS staged_count FROM (
                    SELECT tuple({projection}) AS _check_payload, toInt64(1) AS _check_delta
                    FROM ({kept})
                    UNION ALL
                    SELECT tuple({projection}), toInt64(-1)
                    FROM {backup} PREWHERE {predicate}
                )
                GROUP BY _check_payload
            )
        """, settings=QUERY_SETTINGS).result_rows[0]
        if differences:
            raise RuntimeError(f'Bucket {bucket} validation failed. Original retained. Inspect {backup}.')
        expected += count
        print(f'{source} bucket={bucket} verified_kept_rows={count:,}', flush=True)

    actual = client.query(f'SELECT count() FROM {backup}').result_rows[0][0]
    if (actual != expected or actual > source_rows or parts() != before or metadata("""
        SELECT create_table_query, uuid FROM system.tables
        WHERE database = {db:String} AND name = {table:String}
    """) != [(ddl, source_uuid)]):
        raise RuntimeError(f'Validation failed. Original retained. Inspect staging table {backup}.')

    if actual == source_rows:
        client.command(f'DROP TABLE {backup} SYNC')
        print(f'{source} removable_rows=0', flush=True)
        return

    # Run with writers and schema changes paused through DROP.
    client.command(f'EXCHANGE TABLES {source} AND {backup}')
    if table_uuid(table) != stage_uuid or table_uuid(backup_name) != source_uuid:
        raise RuntimeError(f'Exchange could not be confirmed. Inspect {source} and {backup}.')
    if parts(backup_name) != before:
        raise RuntimeError(
            f'Published {source}, but original parts changed. Old table retained at {backup}.'
        )
    print(f'Published {actual:,} rows. Dropping original table {backup}.', flush=True)
    client.command(f'DROP TABLE {backup} SYNC')
    print(f'Dropped original table {backup}.', flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('table', help='Exact *_raw table name')
    parser.add_argument('--config', type=Path,
                        default=Path(__file__).resolve().parents[1] / 'config.yaml')
    parser.add_argument('--database', help='Override config.yaml database.db_name')
    parser.add_argument('--buckets', type=int, help='Number of business-key buckets')
    parser.add_argument('--preview-bucket', type=int, help='Preview a single zero-based bucket')
    parser.add_argument('--apply', action='store_true',
                        help='Confirm writes and DDL are paused and in-flight writes drained through '
                             'exchange and permanent deletion of the original table. '
                             'Requires space for a second copy.')
    args = parser.parse_args()
    if args.buckets is not None and args.buckets < 1:
        parser.error('--buckets must be positive')
    settings = yaml.safe_load(args.config.read_text())['database']
    database = args.database or settings['db_name']
    client = clickhouse_connect.get_client(
        host=settings['host'], port=int(settings['port']), username=settings['user'],
        password=os.environ.get('CLICKHOUSE_PASSWORD', settings.get('password', '')),
        database=database, send_receive_timeout=3600,
    )
    try:
        compact(client, database, args.table, args.apply, args.buckets, args.preview_bucket)
    finally:
        client.close()


if __name__ == '__main__':
    main()
