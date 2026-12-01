import importlib.util
import json
from pathlib import Path

import pytest


SCRIPT = Path(__file__).resolve().parents[1] / 'scripts/replay_adj_factor_range.py'
spec = importlib.util.spec_from_file_location('adj_factor_range_replay', SCRIPT)
replay = importlib.util.module_from_spec(spec)
spec.loader.exec_module(replay)


def plan():
    return {'version': 1, 'spider': replay.SPIDER, 'start_date': '2026-06-25',
            'end_date': '2026-06-30', 'target': {'host': 'db.test', 'db_name': 'default'},
            'trade_dates': ['2026-06-25', '2026-06-26', '2026-06-29', '2026-06-30']}


def result(days):
    return {'spider': replay.SPIDER, 'api_name': 'adj_factor', 'raw_table': 'adj_factor_raw',
            'latest_table': 'adj_factor', 'batch_id': days[0], 'completed_dates': len(days),
            'rows_received': 5000 * len(days),
            'requests': [{'trade_date': day.replace('-', ''), 'limit': 1000, 'offset': 0} for day in days]}


def test_failed_batch_stays_pending_and_resume_skips_only_confirmed_dates(tmp_path):
    state_file = tmp_path / 'progress.json'
    calls = []

    def failing(days, log_dir, frequency):
        calls.append(days)
        if len(calls) == 2:
            # A child can have partially written this batch, but the parent must not mark it complete.
            raise ValueError('partially written')
        return result(days)

    with pytest.raises(ValueError, match='partially written'):
        replay.execute(plan(), state_file, 2, 400, runner=failing)
    state = json.loads(state_file.read_text())
    assert state['completed_dates'] == ['2026-06-25', '2026-06-26']

    resumed = []

    def successful(days, log_dir, frequency):
        resumed.extend(days)
        return result(days)

    replay.execute(plan(), state_file, 2, 400, runner=successful)
    assert resumed == ['2026-06-29', '2026-06-30']
    assert json.loads(state_file.read_text())['completed_dates'] == plan()['trade_dates']
    replay.execute(plan(), state_file, 2, 400,
                   runner=lambda *args: pytest.fail('Completed range must not be replayed'))


@pytest.mark.parametrize('corruption', ['count', 'date', 'security', 'rows', 'table'])
def test_exit_zero_with_bad_completion_does_not_advance_checkpoint(tmp_path, corruption):
    state_file = tmp_path / 'progress.json'

    def bad_result(days, *_):
        payload = result(days)
        if corruption == 'count':
            payload['completed_dates'] -= 1
        elif corruption == 'date':
            payload['requests'][0]['trade_date'] = '20260101'
        elif corruption == 'security':
            payload['requests'][0]['ts_code'] = '001331.SZ'
        elif corruption == 'rows':
            payload['rows_received'] = 0
        elif corruption == 'table':
            payload['latest_table'] = 'daily'
        return payload

    with pytest.raises(ValueError):
        replay.execute(plan(), state_file, 2, 400, runner=bad_result)
    assert json.loads(state_file.read_text())['completed_dates'] == []


def test_checkpoint_cannot_skip_dates_without_completion_evidence(tmp_path):
    path = tmp_path / 'progress.json'
    path.write_text(json.dumps({'plan': plan(), 'completed_dates': ['2026-06-25'], 'batches': []}))
    with pytest.raises(ValueError, match='validated completion records'):
        replay.load_state(path, plan())
    path.write_text(json.dumps({'plan': plan(), 'completed_dates': [], 'batches': []}))
    other = plan()
    other['target'] = {'host': 'other-db.test', 'db_name': 'default'}
    with pytest.raises(ValueError, match='target'):
        replay.load_state(path, other)


def test_same_checkpoint_cannot_run_concurrently(tmp_path):
    path = tmp_path / 'progress.json'
    with replay.checkpoint_lock(path):
        with pytest.raises(ValueError, match='Another replay'):
            with replay.checkpoint_lock(path):
                pytest.fail('Lock must reject another writer')


def test_dry_run_reads_calendar_but_creates_no_checkpoint_or_crawl(tmp_path, monkeypatch):
    path = tmp_path / 'progress.json'
    monkeypatch.setattr(replay, 'read_plan', lambda *_: plan())
    monkeypatch.setattr(replay, 'execute', lambda *_: pytest.fail('Dry run must not execute a replay'))
    replay.main(['--start-date', '2026-06-25', '--end-date', '2026-06-30',
                 '--state-file', str(path), '--dry-run'])
    assert not path.exists()
    assert not path.with_suffix('.json.lock').exists()


def test_child_uses_full_market_replay_and_local_frequency_override(tmp_path, monkeypatch):
    import subprocess

    calls = []
    days = plan()['trade_dates'][:2]

    def child(command, **kwargs):
        calls.append((command, kwargs['env']))
        return subprocess.CompletedProcess(command, 0, json.dumps(result(days)))

    monkeypatch.setattr(replay.subprocess, 'run', child)
    monkeypatch.setenv('TUSHARE_MAX_CONCURRENT_REQUESTS', '600')
    assert replay.run_batch(days, tmp_path, 400) == result(days)
    command, environment = calls[0]
    assert '--ts-code' not in command
    assert command[-4:] == ['--trade-date', '2026-06-25', '--trade-date', '2026-06-26']
    assert environment['TUSHARE_MAX_CONCURRENT_REQUESTS'] == '400'
    assert replay.os.environ['TUSHARE_MAX_CONCURRENT_REQUESTS'] == '600'
