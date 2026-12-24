from unittest.mock import Mock, patch

import pytest

from tests.test_trade_calendar import calendar_row, execute
from tests.test_v2_array_dwd import ddl, insert
from tushare_integration.dwd import DWDManager, FAR_FUTURE_TS_SQL
from tushare_integration.quality import QualityManager
from tushare_integration.spiders.stock.market import PledgeDetailSpider, PledgeStatSpider
from tushare_integration.storage import build_raw_schema


@pytest.fixture
def manager():
    dwd = DWDManager()
    dwd.settings.database.db_name = 'default'
    return dwd


@pytest.mark.parametrize('kind', ['incremental', 'full'])
def test_crawl_scope(kind):
    code = '002727.SZ'
    assert PledgeDetailSpider(job_update_type=kind).get_ts_code_params(code) == {
        'ts_code': code, 'start_date': '20150101',
    }
    assert PledgeStatSpider(job_update_type=kind).get_ts_code_params(code) == {'ts_code': code}


def build(manager, table, rows, sharded=True):
    spec = manager.load_spec(table)
    raw = spec['source']['table_name']
    schema = build_raw_schema(manager.load_source_schema(spec['source']['schema_name']))
    statements = [calendar_row(18, 1), calendar_row(19, 0), calendar_row(20, 0),
                  calendar_row(21, 1), calendar_row(22, 1), ddl(raw, schema), *rows,
                  ddl(table, manager.build_schema(spec))]
    quarantine = spec.get('quarantine_same_time_conflicts')
    quarantine_table = table + '_quarantine'
    if quarantine:
        statements.append(ddl(quarantine_table, manager.build_quarantine_schema(spec)))
    if not sharded:
        statements.append(manager.render_sync_sql(table) + ';')
        if quarantine:
            statements.append(manager.render_quarantine_sql(table) + ';')
        return statements
    spec['sync_shards'] = 2
    statements.extend([ddl('stage', manager.build_sharded_source_schema(spec)),
                       manager.render_sharded_source_sql(spec, 'stage') + ';'])
    for shard in range(2):
        part = manager.sharded_source_spec(spec, 'stage', shard)
        statements.append(manager._render_generic_sync_sql(part, table) + ';')
        if quarantine:
            statements.append(manager._render_generic_sync_sql(part, quarantine_table, quarantine=True) + ';')
    return statements


def observation(raw, day, digest, **values):
    return insert(raw, ts_code='002727.SZ', _source='tushare', _batch_id=str(day),
                  _ingest_time=f'2026-12-{day} 21:00:00', _record_hash=digest, **values)


@pytest.mark.parametrize('sharded', [False, True])
def test_announcement_content_versions(manager, sharded):
    table = 'dwd_stock_pledge_detail'
    spec = manager.load_spec(table)
    columns = {column['name'] for column in manager.build_schema(spec)['columns']}
    assert not columns.intersection(spec['source_column_excludes'])

    def detail(day, digest, amount=309, ann='2026-12-18', **values):
        return observation('pledge_detail_raw', day, digest, ann_date=ann,
                           pledge_amount=amount, **values)

    rows = [detail(18, 'z', is_buyback='0'), detail(18, 'a', is_buyback='1'),
            detail(18, 'a', is_buyback='1'), detail(18, 'invalid', ann=None),
            detail(19, 'c', p_total_ratio=8.1, holding_amount=10, pledged_amount=8, h_total_ratio=2),
            detail(20, 'other', ann='2026-12-19'),
            detail(21, 'd', 150, is_release='1', release_date='2026-12-20'),
            detail(21, 'e', 150, is_release='0'), detail(22, 'f'),
            detail(23, 'g', holder_name=''), detail(24, 'h', amount=0, holder_name='')]
    statements = build(manager, table, rows, sharded)
    rules = QualityManager(settings=manager.settings)._dwd_business_rules(table, table)
    statements.extend([rule.issue_count_sql + ';' for rule in rules])
    statements.append(f"""SELECT source_record_hash, toDayOfMonth(sys_from),
        if(sys_to = {FAR_FUTURE_TS_SQL}, 0, toDayOfMonth(sys_to)),
        toDayOfMonth(available_trade_date), isNull(holder_name), pledge_amount
        FROM {table} WHERE source_table='pledge_detail_raw' ORDER BY source_record_hash;""")
    assert execute(manager, statements) == [
        '1', 'a\t18\t21\t21\t1\t309', 'd\t21\t22\t21\t1\t150',
        'e\t21\t22\t21\t1\t150', 'f\t22\t23\t21\t1\t309',
        'g\t23\t24\t21\t0\t309', 'h\t24\t0\t21\t0\t0', 'other\t20\t0\t21\t1\t309',
    ]


def test_stat_second_open_day_and_version_recovery(manager):
    table = 'dwd_stock_pledge_stat'
    rows = [observation('pledge_stat_raw', day, digest, end_date='2026-12-18', pledge_count=count)
            for day, digest, count in [(18, 'a', 2), (19, 'a', 2), (20, 'b', 3), (21, 'a', 2)]]
    statements = build(manager, table, rows)
    statements.append(f'SELECT pledge_count, toDayOfMonth(sys_from), available_trade_date FROM {table} ORDER BY sys_from;')
    assert execute(manager, statements) == ['2\t18\t2026-12-22', '3\t20\t2026-12-22', '2\t21\t2026-12-22']


@pytest.mark.parametrize('sharded', [False, True])
def test_stat_quarantines_same_time_conflicts_without_selecting_a_value(manager, sharded):
    table = 'dwd_stock_pledge_stat'
    rows = [
        observation('pledge_stat_raw', day, digest, end_date='2026-12-18', pledge_count=count)
        for day, digest, count in [(18, 'a', 2), (19, 'b', 3), (19, 'c', 4), (20, 'd', 5)]
    ]
    duplicate = observation('pledge_stat_raw', 19, 'clean', end_date='2026-12-19', pledge_count=7)
    statements = build(manager, table, rows + [duplicate, duplicate], sharded)
    statements.extend([
        f"SELECT end_date, pledge_count, sys_to = {FAR_FUTURE_TS_SQL} FROM {table};",
        f"""SELECT pledge_count, toDayOfMonth(sys_from), source_batch_id, source_record_hash,
                   source_table, isNull(available_trade_date), isNull(sys_to), quarantine_reason
            FROM {table}_quarantine ORDER BY pledge_count;""",
    ])
    assert execute(manager, statements) == [
        '2026-12-19\t7\t1',
        '2\t18\t18\ta\tpledge_stat_raw\t1\t1\tambiguous_same_time_versions',
        '3\t19\t19\tb\tpledge_stat_raw\t1\t1\tambiguous_same_time_versions',
        '4\t19\t19\tc\tpledge_stat_raw\t1\t1\tambiguous_same_time_versions',
        '5\t20\t20\td\tpledge_stat_raw\t1\t1\tambiguous_same_time_versions',
    ]


@pytest.mark.parametrize('sharded', [False, True])
def test_stat_rejects_missing_period(manager, sharded):
    rows = [observation('pledge_stat_raw', 18, 'a', end_date=None)]
    with pytest.raises(AssertionError, match='Missing business key in raw history'):
        execute(manager, build(manager, 'dwd_stock_pledge_stat', rows, sharded))


def test_ambiguous_snapshot_time_rejected(manager):
    rows = [observation('pledge_detail_raw', day, 'a', ann_date='2026-12-18', pledge_amount=100)
            for day in (18, 19)]
    rows.append(insert('pledge_detail_raw', ts_code='002727.SZ', ann_date='2026-12-18',
                       pledge_amount=200, _batch_id='other', _ingest_time='2026-12-19 21:00:00'))
    with pytest.raises(AssertionError, match='Conflicting pledge snapshots'):
        execute(manager, build(manager, 'dwd_stock_pledge_detail', rows))


@pytest.mark.parametrize('api, dates', [('pledge_stat', {'end_date': '2026-12-21'}),
                                        ('pledge_detail', {'ann_date': '2026-12-22'})])
def test_pledge_requires_following_calendar(manager, api, dates):
    rows = [observation(api + '_raw', 22, 'a', **dates)]
    with pytest.raises(AssertionError, match='SSE trading day'):
        execute(manager, build(manager, 'dwd_stock_' + api, rows))


@pytest.mark.parametrize('table', ['dwd_stock_pledge_detail', 'dwd_stock_pledge_stat'])
def test_invalid_candidate_not_published(manager, table):
    manager.db_engine = Mock()
    with (
        patch.object(manager, 'ensure_source_tables'),
        patch.object(manager, '_replace_clickhouse_table_from_tmp') as publish,
        patch.object(QualityManager, 'validate_publish', side_effect=RuntimeError('invalid candidate')),
    ):
        with pytest.raises(RuntimeError, match='invalid candidate'):
            manager.sync_table(table)
    publish.assert_not_called()
