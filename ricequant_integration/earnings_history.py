import logging
from bisect import bisect_left
from datetime import date
from hashlib import sha256

import pandas as pd

from ricequant_integration.earnings_ingestion import earnings_response, earnings_stocks, normalize_earnings
from ricequant_integration.quota import QuotaPaused

LOGGER = logging.getLogger(__name__)
HISTORY = "earnings_history"
FORECAST = "stock_performance_forecast"


def _universe(instruments, days):
    stocks = earnings_stocks(instruments, days[0])
    if not {"listed_date", "de_listed_date"} <= set(stocks) or stocks.order_book_id.duplicated().any():
        raise ValueError("invalid historical earnings universe")
    bounds = {}
    covered = {"XSHG": 0, "XSHE": 0, "BJSE": bisect_left(days, date(2021, 11, 15))}
    intervals = []
    for stock in stocks.itertuples():
        listed = date.fromisoformat(str(stock.listed_date))
        delisted = date.max if stock.de_listed_date == "0000-00-00" else date.fromisoformat(str(stock.de_listed_date))
        first, stop = bisect_left(days, listed), bisect_left(days, delisted)
        if first < stop:
            intervals.append((first, stop, stock.order_book_id))
    for first, stop, code in sorted(intervals):
        market = code.split(".")[-1]
        if first <= covered[market]:
            covered[market] = max(covered[market], stop)
        bounds[code] = (days[first], days[stop - 1])
    for market in ("XSHG", "XSHE"):
        if covered[market] < len(days):
            raise ValueError(f"incomplete earnings universe for {days[covered[market]]}: missing {market}")
    if covered["BJSE"] < len(days):
        LOGGER.warning("historical earnings universe missing BJSE coverage for %s..%s", days[0], days[-1])
    return dict(sorted(bounds.items()))


def _forecast_requests(runner, days, bounds, cursor):
    periods = {}
    for year in sorted({day.year for day in days}):
        for period in (date(year - 1, 12, 31), date(year, 3, 31), date(year, 6, 30),
                       date(year, 9, 30), date(year, 12, 31)):
            periods.setdefault(period, set()).update(
                code for code, (first, last) in bounds.items() if first.year <= year <= last.year
            )
    wanted = set(days)
    step = 0
    for period, codes in sorted(periods.items()):
        for batch in runner._batches(sorted(codes), runner.settings.earnings_batch_size):
            step += 1
            if step <= cursor.get("step", 0):
                continue
            raw, quota = runner._fetch(FORECAST, f"{period}:{batch[0]}-{batch[-1]}",
                                       lambda ids=batch, end=period: runner.client.earnings_forecast(ids, end))
            frame = earnings_response(FORECAST, raw, batch, period=period)
            if not frame.empty:
                frame = frame.loc[[day in wanted and bounds[code][0] <= day <= bounds[code][1]
                                   for code, day in zip(frame.order_book_id, frame.info_date, strict=True)]]
            yield frame, quota, {"step": step}


def _express_requests(runner, dataset, days, bounds, cursor):
    pending = {}
    if "pending" in cursor:
        pending = {date.fromisoformat(day): list(codes) for day, codes in cursor["pending"].items()}
    else:
        for code, (_, last) in bounds.items():
            pending.setdefault(last, []).append(code)
    wanted = set(days)
    while pending:
        cutoff = max(pending)
        codes = pending.pop(cutoff)
        size = runner.settings.earnings_batch_size
        batch = codes[:size]
        if len(codes) > size:
            pending[cutoff] = codes[size:]
        raw, quota = runner._fetch(dataset, f"{cutoff}:{batch[0]}-{batch[-1]}",
                                   lambda ids=batch, day=cutoff: runner.client.earnings(dataset, ids, day))
        frame = earnings_response(dataset, raw, batch, cutoff=cutoff)
        if not frame.empty:
            latest = frame.groupby("order_book_id").info_date.max()
            for code, announced in latest.items():
                previous = bisect_left(days, announced) - 1
                if previous >= 0 and days[previous] >= bounds[code][0]:
                    pending.setdefault(days[previous], []).append(code)
            frame = frame.loc[frame.info_date.eq(frame.order_book_id.map(latest)) & frame.info_date.isin(wanted)
                              & frame.info_date.ge(frame.order_book_id.map(lambda code: bounds[code][0]))]
        yield frame, quota, {"pending": {str(day): list(ids) for day, ids in pending.items()}}


def sync_history(runner, spec, mode, lower, target):
    completed = runner.state.completed_slice_ranges(spec.name) if mode == "bootstrap" else {}
    days = [day for day in pd.date_range(lower, target).date if completed.get(str(day)) != (day, day)]
    if not days:
        return
    instruments, quota = runner._fetch("instruments", HISTORY, lambda: runner.client.earnings_instruments(None))
    bounds = _universe(instruments, days)
    scope = (mode, days, bounds, runner.settings.earnings_batch_size)
    identity = sha256(repr(scope).encode()).hexdigest()
    latest = runner.state.latest(spec.name, HISTORY)
    stage, existed = runner.storage.prepare_partition_stage(spec, HISTORY)
    resume = (existed and latest and latest.status in {"partial", "quota_paused"}
              and latest.cursor.get("scope") == identity and runner.storage.stage_count(stage) == latest.row_count)
    if existed and not resume:
        runner.storage.discard_partition_stage(spec, HISTORY)
        stage, _ = runner.storage.prepare_partition_stage(spec, HISTORY)
    rows = latest.row_count if resume else 0
    cursor = latest.cursor if resume else {}

    def checkpoint(status):
        runner.state.coverage_event(spec, HISTORY, status, cursor={**cursor, "scope": identity},
                                    row_count=rows, quota_bytes_used=quota)

    checkpoint("partial")
    requests = (_forecast_requests(runner, days, bounds, cursor) if spec.name == FORECAST
                else _express_requests(runner, spec.name, days, bounds, cursor))
    try:
        for frame, consumed, next_cursor in requests:
            frame = normalize_earnings(spec.name, frame, runner.run_id)
            if not frame.empty:
                for _, block in frame.groupby(pd.factorize(frame.info_date)[0] // 100):
                    runner.storage.insert_frame(stage, block)
            rows += len(frame)
            quota = consumed
            cursor = next_cursor
            checkpoint("partial")
    except QuotaPaused:
        quota = 0
        checkpoint("quota_paused")
        raise
    try:
        results = runner.storage.publish_earnings_history(spec, stage, days, rows)
    except ValueError:
        quota = 0
        checkpoint("failed")
        raise
    runner.state.coverage_events(spec, [
        dict(slice_key=str(day), status="complete", range_start=str(day), range_end=str(day),
             partition_value=str(day), row_count=result.row_count, content_hash=result.content_hash)
        for day, result in results.items()
    ] + [dict(slice_key=HISTORY, status="complete", row_count=rows)])
    runner.storage.discard_partition_stage(spec, HISTORY)
