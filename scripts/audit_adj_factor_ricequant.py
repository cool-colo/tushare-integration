"""Read-only adjustment-factor audit, including a fixed-reference before/after comparison."""

import argparse
import bisect
from collections import Counter, defaultdict
import csv
import datetime as dt
import hashlib
import json
import math
import os
from pathlib import Path
import re
import struct
import sys
from zoneinfo import ZoneInfo

import requests


PROJECT = Path(__file__).resolve().parents[1]
BASELINE_DEFAULT = Path.home() / '.local/state/tushare-integration/audits/adj-factor-ricequant-20261126'
CATEGORIES = ('exact_equal', 'equal_at_4dp', 'difference_lt_01pct',
              'difference_ge_01pct', 'difference_ge_1pct')
TOLERANCE = 0.000050001


def code_for(order_book_id):
    match = re.fullmatch(r'(\d{6})\.(XSHG|XSHE)', order_book_id)
    if not match:
        raise ValueError(f'Unsupported stock identifier: {order_book_id}')
    return match[1] + ('.SH' if match[2] == 'XSHG' else '.SZ')


def category(factor, reference):
    if factor is None or not math.isfinite(factor) or factor <= 0:
        return 'invalid_tushare_factor'
    if reference is None or not math.isfinite(reference) or reference <= 0:
        return 'invalid_ricequant_factor'
    if factor == reference:
        return 'exact_equal'
    if abs(factor - reference) <= TOLERANCE:
        return 'equal_at_4dp'
    delta = abs(factor / reference - 1)
    return 'difference_ge_1pct' if delta >= .01 else 'difference_ge_01pct' if delta >= .001 else 'difference_lt_01pct'


def normalize_reference(events, coverage_rows):
    grouped = defaultdict(list)
    for row in events:
        grouped[code_for(row['order_book_id'])].append(row)
    ranges = defaultdict(list)
    for row in coverage_rows:
        ranges[code_for(row['order_book_id'])].append((row['range_start'], row['range_end']))
    coverage, normalized = {}, {}
    for code, rows in grouped.items():
        rows.sort(key=lambda row: row['ex_date'])
        previous = None
        for row in rows:
            factor, cumulative = row['ex_factor'], row['ex_cum_factor']
            if any(value is None or not math.isfinite(value) or value <= 0 for value in (factor, cumulative)):
                raise ValueError(f'Invalid RiceQuant factor: {code} {row["ex_date"]}')
            expected = factor * (previous['ex_cum_factor'] if previous else 1.)
            if not math.isclose(cumulative, expected, rel_tol=1e-9, abs_tol=1e-10):
                raise ValueError(f'Inconsistent RiceQuant cumulative product: {code} {row["ex_date"]}')
            if previous and previous['ex_date'] >= row['ex_date']:
                raise ValueError(f'Duplicate RiceQuant event: {code} {row["ex_date"]}')
            if row['ex_end_date'] is not None and row['ex_end_date'] < row['ex_date']:
                raise ValueError(f'Invalid RiceQuant interval: {code}')
            previous = row
        intervals = sorted(set(ranges.get(code, [])))
        if not intervals:
            continue
        if any(lower > upper for lower, upper in intervals):
            raise ValueError(f'Invalid RiceQuant coverage: {code}')
        start, end = intervals[0]
        for lower, upper in intervals[1:]:
            if lower > upper or dt.date.fromisoformat(lower) > dt.date.fromisoformat(end) + dt.timedelta(days=1):
                raise ValueError(f'RiceQuant coverage gap: {code} {end} .. {lower}')
            end = max(end, upper)
        if start > end:
            raise ValueError(f'Invalid RiceQuant coverage: {code}')
        coverage[code] = {'ts_code': code, 'start_date': start, 'end_date': end}
        # Initial cumulative 1 is the RiceQuant SDK's own rule, checked above against its first event.
        initial_date = min(start, rows[0]['ex_date'])
        initial_date = (dt.date.fromisoformat(initial_date) - dt.timedelta(days=1)).isoformat()
        boundaries = {initial_date, *(row['ex_date'] for row in rows)}
        boundaries.update((dt.date.fromisoformat(row['ex_end_date']) + dt.timedelta(days=1)).isoformat()
                          for row in rows if row['ex_end_date'] is not None)
        boundaries = sorted(boundaries)
        normalized[code] = []
        for index, day in enumerate(boundaries):
            active = [row for row in rows if row['ex_date'] <= day
                      and (row['ex_end_date'] is None or row['ex_end_date'] >= day)]
            initial = day < rows[0]['ex_date']
            quality = 'valid' if initial or len(active) == 1 else 'overlap' if active else 'gap'
            value = active[0] if len(active) == 1 else None
            normalized[code].append({'ts_code': code, 'ex_date': day,
                'event_date': start if initial else value['ex_date'] if value else day,
                'ex_end_date': (dt.date.fromisoformat(boundaries[index+1]) - dt.timedelta(days=1)).isoformat()
                              if index+1 < len(boundaries) else None,
                'factor': 1. if initial else value['ex_cum_factor'] if value else None,
                'baseline': int(initial), 'quality': quality})
    return coverage, normalized


def load_baseline(directory):
    manifest = json.loads((directory / 'manifest.json').read_text())
    if not manifest.get('input_stable'):
        raise ValueError('Baseline was not validated as a stable input snapshot')
    expected_hash = manifest.get('files', {}).get('comparison_intervals.csv')
    path = directory / 'comparison_intervals.csv'
    if expected_hash and hashlib.sha256(path.read_bytes()).hexdigest() != expected_hash:
        raise ValueError('Baseline interval file hash differs from its manifest')
    cutoff = next(row['max_ingest'] for row in manifest['input_fingerprints'] if row['source'] == 'tushare')
    source_events = json.loads((directory / 'ricequant_events.json').read_text())['data']
    source_coverage = json.loads((directory / 'coverage_ranges.json').read_text())['data']
    coverage, events = normalize_reference(source_events, source_coverage)
    grouped = defaultdict(list)
    with path.open() as handle:
        for row in csv.DictReader(handle):
            code = row['ts_code']
            factor, reference = float(row['tushare_factor']), float(row['ricequant_factor'])
            if category(factor, reference) != row['category'] or int(row['rows']) <= 0:
                raise ValueError(f'Invalid baseline interval: {code} {row["first_date"]}')
            dates = [event['ex_date'] for event in events[code]]
            for day in (row['first_date'], row['last_date']):
                event = events[code][bisect.bisect_right(dates, day) - 1]
                if reference != event['factor'] or row['ricequant_event_date'] != event['event_date']:
                    raise ValueError(f'Baseline does not match its saved RiceQuant reference: {code} {day}')
            grouped[code].append({'ts_code': code, 'segment': int(row['segment']),
                                  'first_date': row['first_date'], 'last_date': row['last_date'],
                                  'expected_rows': int(row['rows']), 'ts_factor': factor, 'rq_factor': reference,
                                  'event_date': row['ricequant_event_date'],
                                  'first_batch': row['first_tushare_batch'], 'last_batch': row['last_tushare_batch']})
    for code, rows in grouped.items():
        rows.sort(key=lambda row: row['first_date'])
        for index, row in enumerate(rows):
            if row['first_date'] > row['last_date'] or (index and rows[index-1]['last_date'] >= row['first_date']):
                raise ValueError(f'Overlapping baseline intervals: {code}')
    return {'directory': str(directory), 'cutoff': cutoff, 'intervals': grouped,
            'end_date': max(row['last_date'] for rows in grouped.values() for row in rows)}


STRUCTURES = {
    'rq_coverage': 'ts_code String,start_date Date32,end_date Date32',
    'rq_events': 'ts_code String,ex_date Date32,event_date Date32,ex_end_date Nullable(Date32),factor Nullable(Float64),baseline UInt8,quality String',
    'baseline_intervals': ('ts_code String,segment UInt64,first_date Date32,last_date Date32,expected_rows UInt64,'
                           'ts_factor Float64,rq_factor Float64,event_date Date32,first_batch String,last_batch String'),
}


def row_binary(name, rows):
    """Preserve IEEE-754 values exactly; JSONEachRow may round a Float64 by one ULP."""
    columns = [column.strip().split(' ', 1) for column in STRUCTURES[name].split(',')]
    payload = bytearray()

    def encode(value, kind):
        if kind.startswith('Nullable('):
            payload.append(int(value is None))
            if value is not None:
                encode(value, kind[9:-1])
        elif kind == 'String':
            data = value.encode()
            length = len(data)
            while length >= 128:
                payload.append((length & 127) | 128)
                length >>= 7
            payload.append(length)
            payload.extend(data)
        elif kind == 'Date32':
            days = (dt.date.fromisoformat(value) - dt.date(1970, 1, 1)).days
            payload.extend(struct.pack('<i', days))
        else:
            payload.extend(struct.pack({'Float64': '<d', 'UInt64': '<Q', 'UInt8': '<B'}[kind], value))

    for row in rows:
        for column, kind in columns:
            encode(row[column], kind)
    return bytes(payload)


class AuditDB:
    def __init__(self, settings, output):
        self.db, self.output = settings.database, output

    def query(self, label, sql, external=None):
        (self.output / (label + '.sql')).write_text(sql)
        params = {'database': self.db.db_name, 'readonly': 1, 'session_timezone': 'UTC',
                  'max_execution_time': 180, 'max_threads': 2, 'max_memory_usage': 2500000000,
                  'precise_float_parsing': 1,
                  'max_bytes_before_external_sort': 128000000,
                  'max_bytes_before_external_group_by': 128000000, 'join_use_nulls': 1}
        kwargs = {}
        if external is not None:
            params['query'] = sql + '\nFORMAT JSON'
            files = {}
            for name, rows in external.items():
                params[name + '_format'] = 'RowBinary'
                params[name + '_structure'] = STRUCTURES[name]
                files[name] = (name + '.bin', row_binary(name, rows), 'application/octet-stream')
            kwargs['files'] = files
        else:
            kwargs['data'] = (sql + '\nFORMAT JSON').encode()
        response = requests.post(f'http://{self.db.host}:{self.db.port}/', params=params,
                                 auth=(self.db.user, self.db.password), timeout=195, **kwargs)
        if not response.ok:
            raise RuntimeError(response.text[:1800])
        result = response.json()
        if result.get('exception'):
            raise RuntimeError(result['exception'])
        (self.output / (label + '.json')).write_bytes(response.content)
        return result['data']


def sql_category(factor, reference, gap='0'):
    return f"""multiIf({factor} IS NULL OR NOT isFinite({factor}) OR {factor}<=0,'invalid_tushare_factor',
      {reference} IS NULL OR NOT isFinite({reference}) OR {reference}<=0,'invalid_ricequant_factor',
      {gap},'ricequant_interval_gap',{factor}={reference},'exact_equal',
      abs({factor}-{reference})<={TOLERANCE},'equal_at_4dp',
      abs({factor}/{reference}-1)>=0.01,'difference_ge_1pct',
      abs({factor}/{reference}-1)>=0.001,'difference_ge_01pct','difference_lt_01pct')"""


def old_cte(codes, baseline):
    eligible = [code for code in codes if code in baseline['intervals']] if baseline else []
    predicate = 'ts_code IN (' + ','.join("'" + code + "'" for code in eligible) + ')' if eligible else '0'
    cutoff = baseline['cutoff'] if baseline else '1970-01-01 00:00:00.000'
    end = baseline['end_date'] if baseline else '1970-01-01'
    return f"""old_aggregate AS (
      SELECT assumeNotNull(ts_code) AS ts_code,assumeNotNull(trade_date) AS trade_date,
       argMax(tuple(adj_factor,_batch_id,_ingest_time),_ingest_time) AS observation
      FROM adj_factor_raw WHERE {predicate} AND trade_date<='{end}'
        AND _ingest_time<=toDateTime64('{cutoff}',3,'UTC') GROUP BY ts_code,trade_date
    ), old_rows AS (
      SELECT ts_code,trade_date,observation.1 AS old_factor,observation.2 AS old_batch,
        observation.3 AS old_ingest,toUInt8(1) AS old_present FROM old_aggregate
    )"""


def baseline_sql(codes, baseline, start, end):
    quoted = ','.join("'" + code + "'" for code in codes)
    cat = sql_category('b.ts_factor', 'b.rq_factor')
    return f"""WITH {old_cte(codes, baseline)}
    SELECT b.ts_code AS ts_code,b.segment AS segment,count() AS observed_rows,any(b.expected_rows) AS expected_rows,
      countIf(o.old_factor IS NULL OR o.old_factor!=b.ts_factor) AS mismatched_values,
      min(o.trade_date) AS first_date,max(o.trade_date) AS last_date,
      argMin(o.old_batch,o.trade_date) AS first_batch,argMax(o.old_batch,o.trade_date) AS last_batch,
      countIf(o.trade_date>='{start}' AND o.trade_date<='{end}') AS scoped_rows,
      countIf(o.trade_date>='{start}' AND o.trade_date<='{end}' AND a.ts_code IS NULL) AS missing_current_keys,
      any({cat}) AS category
    FROM old_rows AS o
    LEFT JOIN (SELECT ts_code,trade_date FROM adj_factor FINAL WHERE ts_code IN ({quoted})) AS a
      ON o.ts_code=a.ts_code AND o.trade_date=a.trade_date
    ASOF LEFT JOIN baseline_intervals AS b ON o.ts_code=b.ts_code AND o.trade_date>=b.first_date
    WHERE b.segment IS NOT NULL AND o.trade_date<=b.last_date
    GROUP BY b.ts_code,b.segment ORDER BY ts_code,segment"""


def current_sql(codes, baseline, start, end):
    quoted = ','.join("'" + code + "'" for code in codes)
    current_cat = ("if(rq_quality='overlap','ambiguous_ricequant_interval',"
                   "if(rq_quality='gap','ricequant_interval_gap'," + sql_category('factor', 'rq_factor') + '))')
    old_cat = sql_category('old_factor', 'frozen_rq_factor')
    fixed_cat = sql_category('factor', 'frozen_rq_factor')
    return f"""WITH {old_cte(codes, baseline)}, joined AS (
      SELECT a.ts_code AS ts_code,a.trade_date AS trade_date,a.adj_factor AS factor,
        a._batch_id AS batch,a._ingest_time AS ingest,r.factor AS rq_factor,r.event_date AS rq_event_date,
        r.ex_end_date AS rq_end,r.baseline AS rq_baseline,r.quality AS rq_quality,o.old_factor AS old_factor,
        b.rq_factor AS frozen_rq_factor,b.event_date AS frozen_event_date,b.segment AS old_segment,
        if(o.old_present=1 AND b.segment IS NOT NULL AND a.trade_date<=b.last_date,1,0) AS old_available
      FROM (SELECT * FROM adj_factor FINAL WHERE ts_code IN ({quoted}) AND trade_date<='{end}') AS a
      INNER JOIN rq_coverage AS c ON a.ts_code=c.ts_code
      LEFT JOIN old_rows AS o ON a.ts_code=o.ts_code AND a.trade_date=o.trade_date
      ASOF LEFT JOIN rq_events AS r ON a.ts_code=r.ts_code AND a.trade_date>=r.ex_date
      ASOF LEFT JOIN baseline_intervals AS b ON a.ts_code=b.ts_code AND a.trade_date>=b.first_date
      WHERE a.trade_date>=c.start_date AND a.trade_date<=c.end_date
    ), classified AS (
      SELECT *,{current_cat} AS category,
        if(old_available=1,{old_cat},'unavailable') AS before_category,
        if(old_available=1,{fixed_cat},'unavailable') AS fixed_after_category,
        tuple(ifNull(factor,-1.),ifNull(rq_factor,-1.),ifNull(rq_event_date,toDate32('1970-01-01')),
          old_available,ifNull(old_factor,-1.),ifNull(old_segment,0),category) AS signature
      FROM joined
    ), neighbors AS (
      SELECT *,lagInFrame(factor,1,0.) OVER w AS previous_factor,
        lagInFrame(rq_event_date,1,toDate32('1970-01-01')) OVER w AS previous_event_date,
        lagInFrame(trade_date,1,toDate32('1970-01-01')) OVER w AS previous_trade_date,
        row_number() OVER w AS row_number,
        lagInFrame(signature,1) OVER w AS previous_signature
      FROM classified WINDOW w AS (PARTITION BY ts_code ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
    ), marked AS (
      SELECT *,if(row_number=1 OR signature!=previous_signature,1,0) AS boundary,
        (previous_factor>0 AND isFinite(previous_factor) AND factor>0 AND isFinite(factor)
          AND category IN {str(CATEGORIES)} AND factor!=previous_factor
          AND rq_event_date=previous_event_date) AS no_event_change
      FROM neighbors
    ), segmented AS (
      SELECT *,sum(boundary) OVER (PARTITION BY ts_code ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS segment
      FROM marked
    ) SELECT ts_code,segment,min(trade_date) AS first_date,max(trade_date) AS last_date,count() AS rows,
      any(factor) AS tushare_factor,any(rq_factor) AS ricequant_factor,any(rq_event_date) AS ricequant_event_date,
      any(category) AS category,any(old_available) AS old_available,any(old_factor) AS before_tushare_factor,
      any(frozen_rq_factor) AS frozen_ricequant_factor,any(frozen_event_date) AS frozen_ricequant_event_date,
      any(before_category) AS before_category,any(fixed_after_category) AS fixed_after_category,
      argMin(batch,trade_date) AS first_batch,argMax(batch,trade_date) AS last_batch,
      min(ingest) AS first_ingest,max(ingest) AS last_ingest,
      countIf(no_event_change) AS non_event_changes,
      countIf(no_event_change AND abs(factor/previous_factor-1)>=0.01) AS non_event_changes_ge_1pct,
      argMin(previous_trade_date,trade_date) AS previous_trade_date,
      argMin(previous_factor,trade_date) AS previous_tushare_factor
    FROM segmented WHERE trade_date>='{start}' GROUP BY ts_code,segment ORDER BY ts_code,first_date"""


def validate_baseline_rows(rows, expected):
    by_key = {(row['ts_code'], row['segment']): row for row in rows}
    for reference in expected:
        actual = by_key.get((reference['ts_code'], reference['segment']))
        if (actual is None or actual['observed_rows'] != reference['expected_rows'] or actual['mismatched_values']
                or actual['first_date'] != reference['first_date'] or actual['last_date'] != reference['last_date']
                or actual['first_batch'] != reference['first_batch'] or actual['last_batch'] != reference['last_batch']):
            raise ValueError(f'Cannot reconstruct the saved baseline from raw: {reference["ts_code"]} segment {reference["segment"]}')
    if len(rows) != len(expected):
        raise ValueError('Raw reconstruction produced unexpected baseline intervals')


def write_csv(path, rows):
    if not rows:
        path.write_text('')
        return
    with path.open('w', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def summarize(intervals):
    if not intervals:
        raise ValueError('No comparable observations in the requested range')
    counts, stocks, before, after = Counter(), defaultdict(Counter), Counter(), Counter()
    transitions = Counter()
    non_event = []
    weighted = before_error = after_error = 0.
    valid_common = 0
    reference_changed = 0
    before_large_stocks, after_large_stocks = set(), set()
    for row in intervals:
        code, count = row['ts_code'], row['rows']
        counts[row['category']] += count
        stocks[code][row['category']] += count
        factor, reference = row['tushare_factor'], row['ricequant_factor']
        if row['category'] in CATEGORIES:
            weighted += abs(factor / reference - 1) * count
        if row['old_available']:
            before[row['before_category']] += count
            after[row['fixed_after_category']] += count
            transitions[(row['before_category'], row['fixed_after_category'])] += count
            if row['before_category']=='difference_ge_1pct':
                before_large_stocks.add(code)
            if row['fixed_after_category']=='difference_ge_1pct':
                after_large_stocks.add(code)
            old, frozen = row['before_tushare_factor'], row['frozen_ricequant_factor']
            if row['before_category'] in CATEGORIES and row['fixed_after_category'] in CATEGORIES:
                before_error += abs(old / frozen - 1) * count
                after_error += abs(factor / frozen - 1) * count
                valid_common += count
            if reference != frozen or row['ricequant_event_date'] != row['frozen_ricequant_event_date']:
                reference_changed += count
        if row['non_event_changes_ge_1pct']:
            non_event.append({'ts_code': code, 'previous_trade_date': row['previous_trade_date'],
                              'trade_date': row['first_date'], 'previous_tushare_factor': row['previous_tushare_factor'],
                              'tushare_factor': factor, 'ricequant_factor': reference,
                              'ricequant_event_date': row['ricequant_event_date'],
                              'local_relative_change': factor / row['previous_tushare_factor'] - 1,
                              'source_batch': row['first_batch'],
                              'baseline_business_key_available': bool(row['old_available'])})
    common = sum(before.values())
    return {'compared_rows': sum(counts.values()), 'compared_stocks': len(stocks), 'categories': dict(counts),
            'stocks_with_difference_ge_1pct': sum(value['difference_ge_1pct'] > 0 for value in stocks.values()),
            'mean_absolute_relative_difference': weighted / sum(counts[key] for key in CATEGORIES) if sum(counts[key] for key in CATEGORIES) else None,
            'non_event_changes': sum(row['non_event_changes'] for row in intervals),
            'non_event_changes_ge_1pct': len(non_event),
            'fixed_reference_comparison': {'common_rows': common, 'before_categories': dict(before),
                'after_categories': dict(after), 'valid_common_rows': valid_common,
                'before_mean_absolute_relative_difference': before_error / valid_common if valid_common else None,
                'after_mean_absolute_relative_difference': after_error / valid_common if valid_common else None,
                'current_ricequant_reference_changed_rows': reference_changed,
                'before_stocks_ge_1pct': len(before_large_stocks), 'after_stocks_ge_1pct': len(after_large_stocks),
                'stocks_no_longer_ge_1pct': sorted(before_large_stocks-after_large_stocks),
                'stocks_newly_ge_1pct': sorted(after_large_stocks-before_large_stocks),
                'transitions': [{'before': key[0], 'after': key[1], 'rows': count} for key, count in sorted(transitions.items())]},
            'stocks': stocks, 'non_event_candidates': non_event}


def compare_non_event_candidates(baseline, codes, start, end, candidates, paired):
    if (not baseline or not paired.get('common_rows') or paired.get('missing_current_keys')
            or paired.get('not_in_current_comparison') or paired['current_ricequant_reference_changed_rows']):
        return {'comparable': False, 'reason': 'Missing baseline, changed reference or changed sample'}, [], []
    cutoff = min(end, baseline['end_date'])
    old = {}
    for code in codes:
        previous = None
        for row in baseline['intervals'].get(code, []):
            if (previous and start <= row['first_date'] <= cutoff
                    and row['event_date'] == previous['event_date']
                    and abs(row['ts_factor']/previous['ts_factor']-1) >= .01):
                old[(code,row['first_date'])] = {'ts_code': code, 'trade_date': row['first_date'],
                    'previous_trade_date': previous['last_date'], 'previous_tushare_factor': previous['ts_factor'],
                    'tushare_factor': row['ts_factor'], 'ricequant_event_date': row['event_date']}
            previous = row
    new = {(row['ts_code'],row['trade_date']): row for row in candidates
           if row['trade_date']<=cutoff and row['ts_code'] in baseline['intervals']
           and row.get('baseline_business_key_available')}
    removed = [old[key] for key in sorted(old.keys()-new.keys())]
    added = [new[key] for key in sorted(new.keys()-old.keys())]
    return {'comparable': True, 'before_count': len(old), 'after_count': len(new),
            'removed_count': len(removed), 'added_count': len(added)}, removed, added


def fingerprint(db, label, baseline):
    sql = """SELECT 'tushare' AS source,count() AS rows,
       toString(sum(cityHash64(tuple(ts_code,trade_date,adj_factor,_batch_id,_ingest_time)))) AS checksum
       FROM adj_factor FINAL
       UNION ALL SELECT 'ricequant_events',count(),
       toString(sum(cityHash64(tuple(order_book_id,ex_date,ex_end_date,ex_factor,ex_cum_factor,_batch_id,_ingest_time))))
       FROM ricequant_stock_ex_factor
       UNION ALL SELECT 'ricequant_coverage',count(),
       toString(sum(cityHash64(tuple(slice_key,range_start,range_end,status,event_time))))
       FROM ricequant_coverage_event WHERE dataset='stock_ex_factor'"""
    if baseline:
        sql += f""" UNION ALL SELECT 'baseline_raw',count(),
          toString(sum(cityHash64(tuple(ts_code,trade_date,adj_factor,_batch_id,_ingest_time)))) FROM adj_factor_raw
          WHERE _ingest_time<=toDateTime64('{baseline['cutoff']}',3,'UTC')"""
    return sorted(db.query(label, sql), key=lambda row: row['source'])


def run(args, settings):
    output = args.output_dir.resolve()
    output.mkdir(parents=True, exist_ok=True)
    if (output / 'summary.json').exists():
        raise ValueError('Output already contains a completed audit; choose another --output-dir')
    db = AuditDB(settings, output)
    baseline_path = args.baseline_dir or (BASELINE_DEFAULT if BASELINE_DEFAULT.exists() else None)
    baseline = load_baseline(baseline_path) if baseline_path else None
    before_fingerprint = fingerprint(db, 'fingerprint_before', baseline)
    events = db.query('ricequant_events', 'SELECT * FROM ricequant_stock_ex_factor ORDER BY order_book_id,ex_date')
    ranges = db.query('ricequant_coverage', """SELECT splitByChar(':',slice_key)[1] AS order_book_id,range_start,range_end
      FROM ricequant_coverage_event WHERE dataset='stock_ex_factor' AND status='complete'
      ORDER BY order_book_id,range_start,range_end""")
    coverage, normalized = normalize_reference(events, ranges)
    available = db.query('tushare_stock_inventory', """SELECT ts_code,count() AS rows,min(trade_date) AS first_date,
      max(trade_date) AS last_date FROM adj_factor FINAL GROUP BY ts_code ORDER BY ts_code""")
    local_ids = {row['ts_code'] for row in available}
    codes = sorted(set(coverage) & local_ids)
    if not codes:
        raise ValueError('No stocks have both Tushare observations and completed RiceQuant coverage')
    if args.ts_code:
        requested = set(args.ts_code)
        if requested - set(codes):
            raise ValueError(f'Securities lack comparable RiceQuant coverage: {sorted(requested-set(codes))}')
        codes = sorted(requested)
    today = dt.datetime.now(ZoneInfo('Asia/Shanghai')).date().isoformat()
    end = args.end_date or min(max(row['last_date'] for row in available), today)
    if args.start_date > end:
        raise ValueError('start-date is after the available end date')
    print(f'Comparing {len(codes)} stocks, {args.start_date} .. {end}; baseline: {baseline_path}', flush=True)
    intervals, baseline_checks = [], []
    for offset in range(0, len(codes), args.stock_batch_size):
        chunk = codes[offset:offset + args.stock_batch_size]
        previous = [row for code in chunk for row in (baseline['intervals'].get(code, []) if baseline else [])]
        external = {'rq_coverage': [coverage[code] for code in chunk],
                    'rq_events': [row for code in chunk for row in normalized[code]],
                    'baseline_intervals': previous}
        index = offset // args.stock_batch_size
        if previous:
            checks = db.query(f'baseline_{index:03d}', baseline_sql(chunk, baseline, args.start_date, min(end, baseline['end_date'])), external)
            validate_baseline_rows(checks, previous)
            baseline_checks.extend(checks)
        rows = db.query(f'intervals_{index:03d}', current_sql(chunk, baseline, args.start_date, end), external)
        intervals.extend(rows)
        print(f'Checked {min(offset+len(chunk),len(codes))}/{len(codes)} stocks; {sum(row["rows"] for row in intervals):,} dates', flush=True)
    after_fingerprint = fingerprint(db, 'fingerprint_after', baseline)
    if before_fingerprint != after_fingerprint:
        raise ValueError('Inputs changed during audit; rerun after collection finishes')
    result = summarize(intervals)
    stock_counters = result.pop('stocks')
    candidates = result.pop('non_event_candidates')
    if baseline:
        old_count = sum(row['scoped_rows'] for row in baseline_checks)
        missing_keys = sum(row['missing_current_keys'] for row in baseline_checks)
        result['fixed_reference_comparison'].update({'baseline_scoped_rows': old_count,
            'missing_current_keys': missing_keys, 'not_in_current_comparison': old_count-result['fixed_reference_comparison']['common_rows'],
            'baseline_cutoff_utc': baseline['cutoff'], 'baseline_end_date': min(end,baseline['end_date'])})
    candidate_comparison, removed, added = compare_non_event_candidates(
        baseline, codes, args.start_date, end, candidates, result['fixed_reference_comparison'])
    result['non_event_candidate_comparison'] = candidate_comparison
    write_csv(output / 'comparison_intervals.csv', intervals)
    write_csv(output / 'differences_ge_1pct.csv', [row for row in intervals if row['category']=='difference_ge_1pct'])
    write_csv(output / 'non_event_changes_ge_1pct.csv', candidates)
    write_csv(output / 'removed_non_event_changes_ge_1pct.csv', removed)
    write_csv(output / 'added_non_event_changes_ge_1pct.csv', added)
    reference_issues = [{'ts_code': row['ts_code'], 'first_date': row['first_date'],
                         'last_date': row['last_date'], 'quality': 'overlap' if row['category']=='ambiguous_ricequant_interval' else 'gap',
                         'affected_observations': row['rows']} for row in intervals
                        if row['category'] in ('ambiguous_ricequant_interval','ricequant_interval_gap')]
    write_csv(output / 'ricequant_reference_issues.csv', reference_issues)
    stock_rows = [{'ts_code': code, 'compared_rows': sum(counts.values()),
                   **{key: counts[key] for key in CATEGORIES}} for code, counts in sorted(stock_counters.items())]
    write_csv(output / 'stock_summary.csv', stock_rows)
    result.update({'start_date': args.start_date, 'end_date': end, 'baseline_directory': str(baseline_path) if baseline_path else None,
                   'completed_at_utc': dt.datetime.now(dt.timezone.utc).isoformat(),
                   'rq_only_stocks': sorted(set(coverage)-local_ids), 'input_stable': True,
                   'database_writes': False, 'input_fingerprints': before_fingerprint,
                   'ricequant_reference_issues': reference_issues})
    (output / 'summary.json').write_text(json.dumps(result, ensure_ascii=False, indent=2))
    render_report(output, result)
    print(json.dumps({key: result[key] for key in ('compared_rows','compared_stocks','categories','non_event_changes_ge_1pct','fixed_reference_comparison')}, ensure_ascii=False, indent=2), flush=True)
    print(f'Report: {output / "report.md"}', flush=True)


def render_report(output, result):
    paired = result['fixed_reference_comparison']
    lines = ['# Tushare 补采后与米筐复权因子核对', '',
      f"当前范围：{result['start_date']} 至 {result['end_date']}，{result['compared_stocks']:,} 只股票，{result['compared_rows']:,} 个股票/日期。",
      '只比较米筐事件表中实际存在的股票及已完成、连续的采集覆盖。米筐累计因子从 ex_date 当日起生效，初始 1 来自同源 SDK 的规则；不做源间替换。数据库只读，未重建 DWD。', '',
      '## 当前米筐参照下的差异', '', '| 类别 | 日期数 |', '| --- | ---: |']
    lines.extend(f'| {key} | {value:,} |' for key, value in result['categories'].items())
    lines.extend(['', f"仍有 ≥1% 跨源差异的股票：{result['stocks_with_difference_ge_1pct']:,}。米筐没有对应新生效事件的本地 ≥1% 变化：{result['non_event_changes_ge_1pct']:,}。这些是候选，不能直接视为错误；还需核对生命周期、公司行动与基准。",
                  '', '## 固定参照的补采前后比较', ''])
    if paired['common_rows']:
        lines.extend([f"固定补采前保存的米筐参照，只比较相同股票/日期，共 {paired['common_rows']:,} 个业务键；旧 Tushare 观测从 raw 按原审计截止时间重建，并逐区间验证数量、数值、首末业务日期及批次。",
            '', '| 类别 | 补采前 | 补采后 |', '| --- | ---: | ---: |'])
        lines.extend(f"| {key} | {paired['before_categories'].get(key,0):,} | {paired['after_categories'].get(key,0):,} |" for key in CATEGORIES)
        means = (f"平均绝对相对差：{paired['before_mean_absolute_relative_difference']*100:.6f}% → {paired['after_mean_absolute_relative_difference']*100:.6f}%。"
                 if paired['valid_common_rows'] else '共同业务键中没有双方都有效的因子，不能计算平均差距。')
        lines.extend(['', means,
          f"旧范围的业务键数 {paired['baseline_scoped_rows']:,}；当前缺少的旧键 {paired['missing_current_keys']:,}；未进入当前可比范围的旧键 {paired['not_in_current_comparison']:,}。未将缺失或新增业务键算成差异改善。",
          f"共同业务键中，当前米筐参照与旧参照不同的有 {paired['current_ricequant_reference_changed_rows']:,} 个；上表始终固定旧参照，不把米筐更新计入 Tushare 补采效果。"])
    else:
        lines.append('所选范围没有可验证的共同旧业务键，本次只报告当前跨源差异，不能量化补采前后改善。')
    comparison = result.get('non_event_candidate_comparison', {})
    if comparison.get('comparable'):
        lines.extend(['', f"相同日期范围且米筐参照未变的 ≥1% 无事件候选变化：{comparison['before_count']} → {comparison['after_count']}。原候选消失 {comparison['removed_count']} 个，新增 {comparison['added_count']} 个；新增边界需要复查，不能只看净减少。"])
    lines.extend(['', '累计因子的绝对倍率差不一定影响区间收益，变化日期和跨版本边界同样需要检查。四位小数一致使用绝对差 ≤0.000050001；≥1% 的结果优先复核。报告比较的是当前保存的观测，不证明历史时点已知性或任一来源全历史绝对正确。',
        '', '## 可复核输出', '',
        '- comparison_intervals.csv：所有可比日期压缩为恒定值区间，保留双方因子、事件日、旧参照与采集批次。rows 是实际已有日期数量，不是自然日数量。',
        '- differences_ge_1pct.csv、stock_summary.csv：当前大幅差异及逐股票汇总。',
        '- non_event_changes_ge_1pct.csv：无对应新米筐事件的大幅本地变化。',
        '- removed_non_event_changes_ge_1pct.csv、added_non_event_changes_ge_1pct.csv：在参照和样本均可比时，消失和新增的候选变化。',
        '- ricequant_reference_issues.csv：米筐有效期重叠或缺口；这些日期不择取某个事件作为有效参照。',
        '- baseline_*.json/sql、intervals_*.json/sql：分股票查询与原始结果；fingerprint_before/after：输入稳定性。',
        '- summary.json：同业务键、固定旧参照的前后分类和转移计数。',
        '', f"米筐有覆盖但本地没有同代码记录的股票：{', '.join(result['rq_only_stocks']) or '无'}；没有自动关联更名代码。"])
    (output / 'report.md').write_text('\n'.join(lines)+'\n')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--start-date', default='2015-01-01')
    parser.add_argument('--end-date')
    parser.add_argument('--ts-code', action='append', help='Optional repeated stock code, e.g. 001331.SZ')
    parser.add_argument('--stock-batch-size', type=int, default=150)
    parser.add_argument('--baseline-dir', type=Path, help='Saved audit with manifest, intervals and RiceQuant inputs')
    parser.add_argument('--output-dir', type=Path, default=Path.home() / '.local/state/tushare-integration/audits'
                        / ('adj-factor-post-replay-' + dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')))
    args = parser.parse_args()
    try:
        for value in (args.start_date, args.end_date):
            if value is not None and dt.date.fromisoformat(value).isoformat() != value:
                parser.error('Dates must use YYYY-MM-DD')
    except ValueError:
        parser.error('Dates must use YYYY-MM-DD')
    if args.end_date and (args.start_date>args.end_date or args.end_date>dt.datetime.now(ZoneInfo('Asia/Shanghai')).date().isoformat()):
        parser.error('Require start-date <= end-date <= today in Asia/Shanghai')
    if not 1 <= args.stock_batch_size <= 500:
        parser.error('stock-batch-size must be 1..500')
    os.chdir(PROJECT)
    sys.path.insert(0, str(PROJECT))
    import yaml
    from tushare_integration.settings import TushareIntegrationSettings
    settings = TushareIntegrationSettings.model_validate(yaml.safe_load((PROJECT / 'config.yaml').read_text()))
    if settings.database.db_type != 'clickhouse':
        parser.error('This audit requires ClickHouse')
    try:
        run(args, settings)
    except (ValueError, RuntimeError) as error:
        parser.exit(1, f'{error}\n')


if __name__ == '__main__':
    main()
