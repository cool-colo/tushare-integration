import logging
from datetime import date, timedelta
from hashlib import sha256

import numpy as np
import pandas as pd

from ricequant_integration.earnings_sources import EARNINGS_FIELDS
from ricequant_integration.quota import QuotaPaused
from ricequant_integration.specs import DATASET_SPECS
from ricequant_integration.transform import _shanghai_datetime, add_metadata

LOGGER = logging.getLogger(__name__)


def earnings_response(dataset, raw, identifiers, *, cutoff=None, period=None):
    if raw is None:
        return pd.DataFrame()
    if not isinstance(raw, pd.DataFrame) or not raw.columns.is_unique:
        raise ValueError(f"invalid {dataset} response")
    frame = raw.reset_index(drop=raw.index.names == [None])
    if len(identifiers) == 1 and "order_book_id" not in frame and dataset == "stock_performance_forecast":
        frame["order_book_id"] = identifiers[0]
    fields = EARNINGS_FIELDS[dataset]
    columns = ["order_book_id", "info_date", "end_date", "rice_create_tm", *fields]
    if "rice_create_tm" not in frame:
        frame["rice_create_tm"] = None
    if set(frame) != set(columns) or not frame.order_book_id.isin(identifiers).all():
        raise ValueError(f"unexpected {dataset} fields or securities")
    for column in ("info_date", "end_date"):
        dates = pd.to_datetime(frame[column].astype("string"), format="mixed", errors="coerce")
        if dates.isna().any() or dates.le("1970-01-01").any() or dates.ne(dates.dt.normalize()).any():
            raise ValueError(f"invalid {dataset} {column}")
        frame[column] = dates.dt.date
    if cutoff is not None and frame.info_date.gt(cutoff).any():
        raise ValueError(f"future {dataset} info_date")
    if period is not None and frame.end_date.ne(period).any():
        raise ValueError(f"unexpected {dataset} end_date for {period}")
    return frame[columns]


def earnings_frame(dataset, raw, identifiers, day, batch_id):
    frame = earnings_response(dataset, raw, identifiers, cutoff=day)
    if not frame.empty:
        frame = frame.loc[frame.info_date.eq(day)]
    return normalize_earnings(dataset, frame, batch_id)


def normalize_earnings(dataset, frame, batch_id):
    if frame.empty:
        return frame
    frame = frame.copy()
    created = _shanghai_datetime(frame.rice_create_tm)
    if (frame.rice_create_tm.notna() & created.isna()).any():
        raise ValueError("invalid rice_create_tm")
    frame["rice_create_tm"] = created.dt.floor("ms")
    for field in EARNINGS_FIELDS[dataset]:
        if field in {"forecast_type", "forecast_description"}:
            if not frame[field].dropna().map(lambda value: isinstance(value, str)).all():
                raise ValueError(f"invalid {field}")
            if field == "forecast_description" and frame[field].fillna("").str.strip().eq("").any():
                raise ValueError("missing forecast_description")
        else:
            values = pd.to_numeric(frame[field], errors="raise").astype(float)
            if np.isinf(values).any() or (values.isna() & frame[field].notna()).any():
                raise ValueError(f"invalid {field}")
            frame[field] = values
    frame = frame.drop_duplicates()
    if frame.duplicated(list(DATASET_SPECS[dataset].primary_key)).any():
        raise ValueError(f"conflicting {dataset} records")
    return add_metadata(frame.astype(object).where(frame.notna(), None), dataset.removeprefix("stock_"), batch_id)


def earnings_start(runner, dataset, mode, start, target):
    earliest = date.fromisoformat(runner.settings.financial_start_date)
    if (start or earliest) < earliest or (start or earliest) > target:
        raise ValueError(f"invalid earnings range: {earliest} through {target}")
    if mode != "incremental" or start is not None:
        return start or earliest
    progress = runner.state.latest(dataset, "daily_progress")
    if not progress:
        return target
    cursor = progress.cursor
    if target < date.fromisoformat(cursor["active_target"]):
        raise ValueError("earlier earnings target requires explicit --start")
    if cursor.get("next_day"):
        return date.fromisoformat(cursor["next_day"])
    last = date.fromisoformat(cursor["active_target"])
    return max(earliest, min(last + timedelta(days=1), target - timedelta(days=DATASET_SPECS[dataset].mutable_days - 1)))


def sync_earnings(runner, dataset, mode, lower, target, daily):
    spec = DATASET_SPECS[dataset]
    if mode in {"bootstrap", "backfill"}:
        from ricequant_integration.earnings_history import sync_history

        return sync_history(runner, spec, mode, lower, target)
    day = lower
    while day <= target:
        if daily:
            runner.state.coverage_event(spec, "daily_progress", "checkpoint",
                                        cursor={"active_target": str(target), "next_day": str(day)})
        latest = runner.state.latest(dataset, str(day))
        _sync_day(runner, spec, day, latest)
        day += timedelta(days=1)
    if daily:
        runner.state.coverage_event(spec, "daily_progress", "checkpoint", cursor={"active_target": str(target)})


def earnings_stocks(instruments, day):
    if not isinstance(instruments, pd.DataFrame) or "order_book_id" not in instruments:
        raise ValueError(f"invalid earnings universe for {day}")
    if "type" in instruments:
        instruments = instruments.loc[instruments.type == "CS"]
    codes = instruments.order_book_id
    return instruments.loc[codes.str.endswith((".XSHG", ".XSHE", ".BJSE")) & ~codes.str.startswith(("200", "900"))]


def _sync_day(runner, spec, day, latest):
    key = str(day)
    instruments, quota = runner._fetch("instruments", key, lambda: runner.client.earnings_instruments(day))
    universe = sorted(set(earnings_stocks(instruments, day).order_book_id))
    markets = {code.rsplit(".", 1)[-1] for code in universe}
    missing = {"XSHG", "XSHE"} - markets
    if missing:
        raise ValueError(f"incomplete earnings universe for {day}: missing {', '.join(sorted(missing))}")
    if day >= date(2021, 11, 15) and "BJSE" not in markets:
        LOGGER.warning("%s earnings universe missing BJSE for %s; continuing with XSHG and XSHE", spec.name, day)
    identity = {"universe_size": len(universe), "universe_hash": sha256("\n".join(universe).encode()).hexdigest()}
    stage, existed = runner.storage.prepare_daily_stage(spec, day)
    resume = (existed and latest and latest.status in {"partial", "quota_paused"}
              and all(latest.cursor.get(field) == value for field, value in identity.items())
              and latest.cursor.get("last_order_book_id") in ["", *universe[:-1]])
    if existed and not resume:
        runner.storage.discard_daily_stage(spec, day)
        stage, _ = runner.storage.prepare_daily_stage(spec, day)
    last_id = latest.cursor["last_order_book_id"] if resume else ""
    rows = latest.row_count if resume else 0

    def record(status, content_hash=""):
        runner.state.coverage_event(spec, key, status, range_start=key, range_end=key, partition_value=key,
                                    cursor={**identity, "last_order_book_id": last_id}, row_count=rows,
                                    quota_bytes_used=quota, content_hash=content_hash)

    record("partial")
    pending = [code for code in universe if code > last_id]
    for batch in runner._batches(pending, runner.settings.earnings_batch_size):
        try:
            raw, consumed = runner._fetch(spec.name, f"{key}:{batch[0]}-{batch[-1]}",
                                          lambda ids=batch: runner.client.earnings(spec.name, ids, day))
        except QuotaPaused:
            record("quota_paused")
            raise
        frame = earnings_frame(spec.name, raw, batch, day, runner.run_id)
        runner.storage.replace_daily_stage_batch(spec, stage, batch, frame)
        last_id = batch[-1]
        rows += len(frame)
        quota += consumed
        record("partial")
    result = runner.storage.publish_daily_stage(spec, stage, day, allow_empty=True, expected_rows=rows)
    record("complete", result.content_hash)
