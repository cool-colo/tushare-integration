"""Replay full-market adj_factor dates in resumable batches using the existing CLI."""

import argparse
from contextlib import contextmanager
import datetime
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from zoneinfo import ZoneInfo


PROJECT = Path(__file__).resolve().parents[1]
SPIDER = 'stock/quotes/adj_factor'


def parse_day(value):
    try:
        day = datetime.date.fromisoformat(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError('Use YYYY-MM-DD') from error
    if day.isoformat() != value:
        raise argparse.ArgumentTypeError('Use YYYY-MM-DD')
    return day


def read_plan(start, end):
    # Settings and DB templates expect the repository to be the working directory.
    import yaml
    from tushare_integration.db_engine import DatabaseEngineFactory
    from tushare_integration.settings import TushareIntegrationSettings

    settings = TushareIntegrationSettings.model_validate(yaml.safe_load((PROJECT / 'config.yaml').read_text()))
    conn = DatabaseEngineFactory.create(settings)
    db = settings.database
    identifier = '`' + db.db_name.replace('`', '``') + '`'
    try:
        dates = conn.query_df(
            f"SELECT DISTINCT cal_date FROM {identifier}.trade_cal "
            f"WHERE exchange='SSE' AND is_open=1 AND cal_date>='{start}' AND cal_date<='{end}' "
            'ORDER BY cal_date'
        )['cal_date']
    finally:
        if hasattr(conn, 'client'):
            conn.client.close()
        elif hasattr(conn, 'conn'):
            conn.conn.close()
    days = [value.date().isoformat() if isinstance(value, datetime.datetime) else value.isoformat()
            for value in dates]
    if not days or len(days) != len(set(days)) or days != sorted(days):
        raise ValueError('Trade calendar is empty, duplicated or unordered')
    if any(not start <= parse_day(day) <= end for day in days):
        raise ValueError('Trade calendar returned a date outside the requested range')
    target = {key: getattr(db, key) for key in ('db_type', 'host', 'port', 'db_name')}
    target['tushare_url'] = settings.tushare_url
    return {'version': 1, 'spider': SPIDER, 'start_date': start.isoformat(),
            'end_date': end.isoformat(), 'target': target, 'trade_dates': days}


def load_state(path, plan):
    if not path.exists():
        return {'plan': plan, 'completed_dates': [], 'batches': []}
    state = json.loads(path.read_text())
    if state.get('plan') != plan:
        raise ValueError('Checkpoint target, date range or calendar differs; use a new --state-file')
    completed = state.get('completed_dates', [])
    if not isinstance(completed, list) or len(completed) != len(set(completed)):
        raise ValueError('Invalid checkpoint completed_dates')
    if not set(completed) <= set(plan['trade_dates']):
        raise ValueError('Checkpoint contains dates outside the plan')
    batches = state.get('batches')
    if not isinstance(batches, list):
        raise ValueError('Invalid checkpoint batches')
    recorded = []
    for batch in batches:
        validate_result(batch['result'], batch['dates'])
        recorded.extend(batch['dates'])
    if len(recorded) != len(set(recorded)) or set(recorded) != set(completed):
        raise ValueError('Checkpoint dates do not match validated completion records')
    return state


def save_state(path, state):
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', dir=path.parent, delete=False) as handle:
            temporary = Path(handle.name)
            json.dump(state, handle, ensure_ascii=False, indent=2)
            handle.flush()
            os.fsync(handle.fileno())
        temporary.replace(path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


@contextmanager
def checkpoint_lock(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.with_suffix(path.suffix + '.lock').open('a') as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise ValueError('Another replay is using this checkpoint') from error
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def validate_result(result, days):
    if result.get('spider') != SPIDER or result.get('api_name') != 'adj_factor':
        raise ValueError('Replay returned an unexpected interface')
    if result.get('raw_table') != 'adj_factor_raw' or result.get('latest_table') != 'adj_factor':
        raise ValueError('Replay returned unexpected destination tables')
    if result.get('completed_dates') != len(days) or not days:
        raise ValueError('Replay did not complete all dates; batch remains pending')
    rows = result.get('rows_received')
    if type(rows) is not int or rows < len(days) or not result.get('batch_id'):
        raise ValueError('Replay returned invalid row counts or batch lineage')
    requests = result.get('requests', [])
    if any('ts_code' in request for request in requests):
        raise ValueError('Replay unexpectedly limited the securities')
    if [request.get('trade_date') for request in requests] != [day.replace('-', '') for day in days]:
        raise ValueError('Replay returned unexpected requested dates')


def run_batch(days, log_dir, requests_per_minute):
    log_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    prefix = log_dir / f'{days[0]}_{days[-1]}_{stamp}'
    command = [sys.executable, str(PROJECT / 'main.py'), 'run', 'replay', SPIDER]
    for day in days:
        command.extend(['--trade-date', day])
    # This only changes the child replay's frequency; config.yaml and scheduled tasks are untouched.
    environment = os.environ | {'TUSHARE_MAX_CONCURRENT_REQUESTS': str(requests_per_minute)}
    log_path = prefix.with_suffix('.log')
    print(f"Replaying {days[0]} .. {days[-1]} ({len(days)} dates); log: {log_path}", flush=True)
    with log_path.open('w') as log:
        result = subprocess.run(command, cwd=PROJECT, env=environment, stdout=subprocess.PIPE,
                                stderr=log, text=True)
    prefix.with_suffix('.json').write_text(result.stdout)
    if result.returncode:
        raise ValueError(f'Replay exited {result.returncode}; batch remains pending. See {log_path}')
    try:
        payload = json.loads(result.stdout)
    except json.JSONDecodeError as error:
        raise ValueError(f'Replay returned no valid completion JSON; see {prefix.with_suffix(".json")}') from error
    validate_result(payload, days)
    return payload


def execute(plan, state_path, batch_size, requests_per_minute, runner=run_batch):
    with checkpoint_lock(state_path):
        state = load_state(state_path, plan)
        save_state(state_path, state)
        completed = set(state['completed_dates'])
        pending = [day for day in plan['trade_dates'] if day not in completed]
        for offset in range(0, len(pending), batch_size):
            days = pending[offset:offset + batch_size]
            result = runner(days, state_path.parent / (state_path.stem + '_logs'), requests_per_minute)
            validate_result(result, days)
            state['batches'].append({'dates': days, 'result': result,
                                    'confirmed_at_utc': datetime.datetime.now(datetime.timezone.utc).isoformat()})
            completed.update(days)
            state['completed_dates'] = sorted(completed)
            save_state(state_path, state)
            print(f"Completed {len(completed)}/{len(plan['trade_dates'])} dates; batch {result['batch_id']}", flush=True)
        print(f'Range replay complete; checkpoint: {state_path}', flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--start-date', type=parse_day, default=parse_day('2015-01-01'))
    parser.add_argument('--end-date', type=parse_day, required=True, help='Fixed YYYY-MM-DD end date for this run')
    parser.add_argument('--batch-size', type=int, default=20, help='Trading dates per replay process (1..100)')
    parser.add_argument('--requests-per-minute', type=int, default=400, help='Replay-only request frequency (1..450)')
    parser.add_argument('--state-file', type=Path, help='Checkpoint; rerun the same command to resume')
    parser.add_argument('--dry-run', action='store_true', help='Read the trade calendar and show the plan; no API calls or writes')
    args = parser.parse_args(argv)
    today = datetime.datetime.now(ZoneInfo('Asia/Shanghai')).date()
    if args.start_date > args.end_date or args.end_date > today:
        parser.error('Require start-date <= end-date <= today in Asia/Shanghai')
    if not 1 <= args.batch_size <= 100 or not 1 <= args.requests_per_minute <= 450:
        parser.error('Require batch-size 1..100 and requests-per-minute 1..450')
    os.chdir(PROJECT)
    sys.path.insert(0, str(PROJECT))
    try:
        plan = read_plan(args.start_date, args.end_date)
        signature = hashlib.sha256(json.dumps(plan['target'], sort_keys=True).encode()).hexdigest()[:12]
        default_path = (Path.home() / '.local/state/tushare-integration/adj-factor-replay'
                        / f'{args.start_date}_{args.end_date}_{signature}.json')
        state_path = (args.state_file or default_path).expanduser().resolve()
        state = load_state(state_path, plan)
        pending = len(plan['trade_dates']) - len(state['completed_dates'])
        print(json.dumps({'spider': SPIDER, 'first_trade_date': plan['trade_dates'][0],
                          'last_trade_date': plan['trade_dates'][-1], 'total_dates': len(plan['trade_dates']),
                          'completed_dates': len(state['completed_dates']), 'pending_dates': pending,
                          'pending_batches': (pending + args.batch_size - 1) // args.batch_size,
                          'batch_size': args.batch_size, 'requests_per_minute': args.requests_per_minute,
                          'state_file': str(state_path), 'dry_run': args.dry_run}, ensure_ascii=False, indent=2), flush=True)
        if not args.dry_run:
            execute(plan, state_path, args.batch_size, args.requests_per_minute)
    except (ValueError, OSError, KeyError) as error:
        parser.exit(1, f'{error}\n')


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        raise SystemExit(130)
