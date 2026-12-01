import bisect
import importlib.util
from pathlib import Path
import struct

import pytest


SCRIPT = Path(__file__).resolve().parents[1] / 'scripts/audit_adj_factor_ricequant.py'
spec = importlib.util.spec_from_file_location('adj_factor_audit', SCRIPT)
audit = importlib.util.module_from_spec(spec)
spec.loader.exec_module(audit)


def event(day, end, factor, cumulative):
    return {'order_book_id': '001331.XSHE', 'ex_date': day, 'ex_end_date': end,
            'ex_factor': factor, 'ex_cum_factor': cumulative}


def ranges():
    return [{'order_book_id': '001331.XSHE', 'range_start': '2015-01-01', 'range_end': '2026-11-27'}]


def at(rows, day):
    return rows[bisect.bisect_right([row['ex_date'] for row in rows], day)-1]


def test_event_is_effective_on_ex_date_and_baseline_is_same_source_one():
    _, normalized = audit.normalize_reference([
        event('2025-06-05', '2026-06-25', 2., 2.), event('2026-06-26', None, 1.5, 3.)], ranges())
    rows = normalized['001331.SZ']
    assert at(rows, '2025-06-04')['factor'] == 1.
    assert at(rows, '2026-06-25')['factor'] == 2.
    assert at(rows, '2026-06-26')['factor'] == 3.
    assert at(rows, '2026-06-29')['event_date'] == '2026-06-26'


def test_overlapping_events_are_ambiguous_without_choosing_the_later_factor():
    _, normalized = audit.normalize_reference([
        event('2025-06-05', None, 2., 2.), event('2026-06-26', '2026-06-29', 1.5, 3.)], ranges())
    rows = normalized['001331.SZ']
    assert at(rows, '2026-06-25')['factor'] == 2.
    assert at(rows, '2026-06-26')['quality'] == 'overlap'
    assert at(rows, '2026-06-26')['factor'] is None
    assert at(rows, '2026-06-29')['factor'] is None
    assert at(rows, '2026-06-30')['quality'] == 'valid'
    assert at(rows, '2026-06-30')['factor'] == 2.


def test_event_and_collection_gaps_are_not_filled():
    _, normalized = audit.normalize_reference([
        event('2025-06-05', '2026-06-24', 2., 2.), event('2026-06-26', None, 1.5, 3.)], ranges())
    assert at(normalized['001331.SZ'], '2026-06-25')['quality'] == 'gap'
    assert at(normalized['001331.SZ'], '2026-06-25')['factor'] is None
    coverage = ranges() + [{'order_book_id': '001331.XSHE', 'range_start': '2026-11-29', 'range_end': '2026-12-01'}]
    with pytest.raises(ValueError, match='coverage gap'):
        audit.normalize_reference([event('2025-06-05', None, 2., 2.)], coverage)


def test_duplicate_events_and_broken_cumulative_product_are_rejected():
    with pytest.raises(ValueError, match='Duplicate'):
        audit.normalize_reference([event('2025-06-05', None, 2., 2.),
                                   event('2025-06-05', None, 1., 2.)], ranges())
    with pytest.raises(ValueError, match='cumulative product'):
        audit.normalize_reference([event('2025-06-05', None, 2., 3.)], ranges())


def test_external_binary_input_preserves_float_bits_and_nullable_reference():
    row = {'ts_code': '001331.SZ', 'ex_date': '2026-06-26', 'event_date': '2026-06-26',
           'ex_end_date': None, 'factor': 1.691, 'baseline': 0, 'quality': 'valid'}
    data = audit.row_binary('rq_events', [row])
    # Length-prefixed stock, two Date32 fields, NULL end flag, then non-NULL Float64 flag.
    offset = 1 + len(row['ts_code']) + 4 + 4
    assert data[offset:offset+2] == b'\x01\x00'
    assert data[offset+2:offset+10] == struct.pack('<d', 1.691)
    row['factor'] = None
    data = audit.row_binary('rq_events', [row])
    assert data[offset:offset+2] == b'\x01\x01'


def test_missing_or_changed_raw_baseline_prevents_before_after_conclusions():
    expected = {'ts_code': '001331.SZ', 'segment': 1, 'expected_rows': 2,
                'first_date': '2026-06-26', 'last_date': '2026-06-29',
                'first_batch': 'old', 'last_batch': 'old'}
    observed = expected | {'observed_rows': 2, 'mismatched_values': 0}
    audit.validate_baseline_rows([observed], [expected])
    for corruption in ({'observed_rows': 1}, {'mismatched_values': 1}, {'last_batch': 'changed'}):
        with pytest.raises(ValueError, match='Cannot reconstruct'):
            audit.validate_baseline_rows([observed | corruption], [expected])


def interval(**changes):
    return {'ts_code': '001331.SZ', 'rows': 2, 'category': 'exact_equal',
            'tushare_factor': 2., 'ricequant_factor': 2., 'ricequant_event_date': '2026-06-26',
            'old_available': 1, 'before_tushare_factor': 1., 'frozen_ricequant_factor': 1.,
            'frozen_ricequant_event_date': '2025-06-05', 'before_category': 'exact_equal',
            'fixed_after_category': 'difference_ge_1pct', 'non_event_changes': 0,
            'non_event_changes_ge_1pct': 0} | changes


def test_fixed_reference_and_common_keys_do_not_count_source_or_sample_changes_as_improvement():
    rows = [interval(), interval(rows=100, old_available=0)]
    summary = audit.summarize(rows)
    assert summary['compared_rows'] == 102
    paired = summary['fixed_reference_comparison']
    assert paired['common_rows'] == 2
    assert paired['before_categories'] == {'exact_equal': 2}
    assert paired['after_categories'] == {'difference_ge_1pct': 2}
    assert paired['before_mean_absolute_relative_difference'] == 0
    assert paired['after_mean_absolute_relative_difference'] == 1
    assert paired['current_ricequant_reference_changed_rows'] == 2


def test_invalid_current_factor_is_reported_without_corrupting_paired_mean():
    summary = audit.summarize([interval(category='invalid_tushare_factor', tushare_factor=None,
                                       fixed_after_category='invalid_tushare_factor')])
    assert summary['categories']['invalid_tushare_factor'] == 2
    assert summary['mean_absolute_relative_difference'] is None
    assert summary['fixed_reference_comparison']['valid_common_rows'] == 0


def test_empty_scope_cannot_be_reported_as_a_successful_comparison():
    with pytest.raises(ValueError, match='No comparable observations'):
        audit.summarize([])


def test_candidate_comparison_rejects_changed_reference_and_keeps_new_boundaries():
    baseline = {'end_date': '2026-11-25', 'intervals': {'001331.SZ': [
        {'first_date': '2026-06-25', 'last_date': '2026-06-29', 'event_date': '2026-06-26', 'ts_factor': 2.},
        {'first_date': '2026-06-30', 'last_date': '2026-11-25', 'event_date': '2026-06-26', 'ts_factor': 3.}]}}
    paired = {'common_rows': 100, 'current_ricequant_reference_changed_rows': 0}
    new = [{'ts_code': '001331.SZ', 'trade_date': '2015-01-05', 'baseline_business_key_available': True},
           {'ts_code': '001331.SZ', 'trade_date': '2015-01-06', 'baseline_business_key_available': False}]
    result, removed, added = audit.compare_non_event_candidates(baseline, ['001331.SZ'], '2015-01-01', '2026-11-27', new, paired)
    assert result == {'comparable': True, 'before_count': 1, 'after_count': 1, 'removed_count': 1, 'added_count': 1}
    assert removed[0]['trade_date'] == '2026-06-30'
    assert added[0]['trade_date'] == '2015-01-05'
    result, _, _ = audit.compare_non_event_candidates(baseline, ['001331.SZ'], '2015-01-01', '2026-11-27', new,
        paired | {'current_ricequant_reference_changed_rows': 1})
    assert result['comparable'] is False


@pytest.mark.parametrize('factor,reference,label', [(1., 1., 'exact_equal'),
    (1.00004, 1., 'equal_at_4dp'), (1.0001, 1., 'difference_lt_01pct'),
    (1.002, 1., 'difference_ge_01pct'), (1.02, 1., 'difference_ge_1pct'),
    (0., 1., 'invalid_tushare_factor'), (1., None, 'invalid_ricequant_factor')])
def test_precision_and_relative_difference_categories(factor, reference, label):
    assert audit.category(factor, reference) == label
