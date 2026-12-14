"""Quarantine timestamp-invalid stocks without claiming complete day coverage."""
from datetime import date, datetime, timedelta
from copy import deepcopy
import hashlib
import logging
from time import monotonic
from zoneinfo import ZoneInfo

import pandas as pd

from ricequant_integration.data_gaps import CAPITAL_FLOW_DATASET, gap_key, gap_records
from ricequant_integration.quota import QuotaPaused
from ricequant_integration.specs import DATASET_SPECS
from ricequant_integration.storage import PublishResult
from ricequant_integration.transform import (
    CAPITAL_FLOW_COLUMNS, _normalise_index, _shanghai_datetime, stock_capital_flow_minute_frame,
)

LOGGER = logging.getLogger(__name__)


def split_timestamp_gaps(raw, day, identifiers, batch_id):
    """Quarantine the entire stock if any returned timestamp is invalid.

    Ordinary empty stocks remain empty, as before. An already-open gap is not
    resolved by an empty response; the collector handles that separately.
    Structural errors, unexpected stocks, numeric errors and duplicate keys
    still fail, rather than being silently classified as timestamp gaps.
    """
    if raw is None or len(raw) == 0:
        return stock_capital_flow_minute_frame(raw, day, batch_id), {}
    frame = _normalise_index(raw)
    missing = set(CAPITAL_FLOW_COLUMNS)-{"trading_date"}-set(frame)
    if missing:
        raise ValueError(f"RQData minute capital flow lacks columns: {sorted(missing)}")
    if frame.order_book_id.isna().any() or frame.order_book_id.eq("").any():
        raise ValueError("RQData minute capital flow has a missing order_book_id")
    unexpected = set(frame.order_book_id)-set(identifiers)
    if unexpected:
        raise ValueError(f"source returned instruments outside requested batch: {sorted(unexpected)[:5]}")
    parsed = _shanghai_datetime(frame.datetime)
    invalid = ~parsed.dt.date.eq(day)
    gaps = {}
    for identifier in sorted(set(frame.loc[invalid, "order_book_id"])):
        own = frame.order_book_id.eq(identifier)
        bad = own & invalid
        gaps[identifier] = {
            "reason": "invalid_timestamp" if parsed.loc[bad].isna().any() else "out_of_request_date",
            "returned_dates": sorted({str(value) for value in parsed.loc[own].dt.date.dropna()}),
            "invalid_rows": int(bad.sum()),
            "quarantined_rows": int(own.sum()),
            "source_datetime_samples": frame.loc[bad, "datetime"].head(3).map(str).tolist(),
        }
    valid = frame.loc[~frame.order_book_id.isin(gaps)].reset_index(drop=True)
    result = stock_capital_flow_minute_frame(valid, day, batch_id)
    if result.duplicated(list(DATASET_SPECS[CAPITAL_FLOW_DATASET].primary_key)).any():
        raise ValueError("duplicate primary key detected in minute capital flow source batch")
    return result, gaps


def sync_capital_flow(runner, mode, trading_dates, start, end):
    spec = DATASET_SPECS[CAPITAL_FLOW_DATASET]
    bounds = runner._date_bounds(mode, trading_dates, start, end, spec.name, "")
    if not bounds:
        return 0
    # Pending historical gaps must not disappear behind an incremental watermark.
    all_gaps = gap_records(runner.state, start=start, end=bounds[1], include_resolved=True)
    known = {(r["trading_date"], r["order_book_id"]): r for r in all_gaps}
    planned = {d for d in trading_dates if bounds[0] <= d <= bounds[1]}
    planned.update(date.fromisoformat(r["trading_date"]) for r in all_gaps if r["status"] == "gap_pending")
    for work in runner.state.coverage_records(spec.name, ""):
        if work["status"] in {"partial", "quota_paused", "published_with_gaps"}:
            try:
                day = date.fromisoformat(work["slice_key"])
            except ValueError:
                continue
            if (not start or day >= start) and day <= bounds[1]:
                planned.add(day)
    started = monotonic()
    LOGGER.info("dataset_started dataset=%s mode=%s range=%s..%s trading_days=%d batch_size=%d gap_policy=quarantine_stock",
                spec.name, mode, bounds[0], bounds[1], len(planned), runner.settings.stock_capital_flow_minute_batch_size)
    for position, day in enumerate(sorted(planned), 1):
        latest = runner.state.latest(spec.name, str(day))
        pending_gaps = {i for (d, i), r in known.items() if d == str(day) and r["status"] == "gap_pending"}
        if mode == "bootstrap" and latest and latest.status == "complete" and not pending_gaps:
            LOGGER.info("bar_day_skipped dataset=%s date=%s day=%d/%d reason=complete", spec.name, day, position, len(planned))
            continue
        day_started = monotonic()
        universe = runner._active_order_book_ids(runner._sync_instruments(day), day)
        universe_hash = hashlib.sha256("\n".join(universe).encode()).hexdigest()
        if pending_gaps-set(universe):
            raise ValueError("capital flow pending gaps fall outside the dated stock universe; verify the universe before resuming")
        stage, existed = runner.storage.prepare_daily_stage(spec, day)
        saved = deepcopy(latest.cursor) if latest else {}
        resume = existed and latest is not None and latest.status != "complete" and saved.get("universe_hash") == universe_hash
        repair = saved.get("published", False) and saved.get("scan_complete", False) and bool(pending_gaps)
        if resume and not saved.get("published", False):
            cursor = saved
            cursor.setdefault("phase", "full")
            cursor.setdefault("gap_ids", sorted(pending_gaps))
            cursor.setdefault("resolved_gaps", {})
            cursor.setdefault("fetch_complete", False)
            rows = latest.row_count
        else:
            if existed:
                runner.storage.discard_daily_stage(spec, day)
                stage, _ = runner.storage.prepare_daily_stage(spec, day)
            phase = "repair" if repair or (saved.get("phase") == "repair" and latest and latest.status != "complete") else "full"
            retry_ids = (sorted(pending_gaps if saved.get("published", False)
                                else pending_gaps | set(saved.get("retry_ids", ()))) if phase == "repair" else [])
            cursor = dict(phase=phase, universe_hash=universe_hash, universe_size=len(universe),
                          last_order_book_id="", gap_ids=sorted(pending_gaps), resolved_gaps={},
                          retry_ids=retry_ids, fetch_complete=False, scan_complete=phase == "repair", published=False)
            rows = 0
        cursor["universe_size"] = len(universe)
        cursor["published"] = False
        cursor.setdefault("last_order_book_id", "")
        cursor.setdefault("retry_ids", [])
        scope = universe if cursor["phase"] == "full" else cursor["retry_ids"]
        if set(scope)-set(universe):
            raise ValueError("capital flow saved retry scope is outside the dated universe")
        pending = [] if cursor["fetch_complete"] else [i for i in scope if i > cursor["last_order_book_id"]]
        batches = list(runner._batches(pending, runner.settings.stock_capital_flow_minute_batch_size))

        def checkpoint(status="partial", message=""):
            runner.state.coverage_event(spec, str(day), status, range_start=str(day), range_end=str(day),
                partition_value=str(day), cursor=deepcopy(cursor), row_count=rows, message=message)

        def gap_event(identifier, status, details):
            payload = {k: v for k, v in details.items() if k not in {"dataset", "status"}}
            runner.state.coverage_event(spec, gap_key(day, identifier), status, range_start=str(day), range_end=str(day),
                cursor=payload, message=payload.get("reason", ""))
            known[(str(day), identifier)] = dict(dataset=spec.name, status=status, **payload)

        checkpoint()
        LOGGER.info("bar_day_started dataset=%s date=%s day=%d/%d universe=%d resumed=%d pending=%d batches=%d phase=%s open_gaps=%d",
                    spec.name, day, position, len(planned), len(universe), len(scope)-len(pending), len(pending), len(batches), cursor["phase"], len(cursor["gap_ids"]))
        for batch_number, ids in enumerate(batches, 1):
            try:
                raw, consumed = runner._fetch(spec.name, f"{day}:{ids[0]}-{ids[-1]}",
                    lambda ids=ids: runner.client.stock_capital_flow_minute(ids, day))
            except QuotaPaused:
                checkpoint("quota_paused", "resume the saved day and stock scope on the next quota day")
                raise
            frame, bad = split_timestamp_gaps(raw, day, ids, runner.run_id)
            seen = set(frame.order_book_id)
            now = datetime.now(ZoneInfo("Asia/Shanghai")).isoformat()
            unresolved = set(cursor["gap_ids"])
            # A missing response cannot prove that a previously observed gap is fixed.
            for identifier in ids:
                previous = known.get((str(day), identifier), {})
                was_gap = identifier in unresolved or (cursor["phase"] == "repair" and identifier in scope)
                if identifier in bad or (was_gap and identifier not in seen):
                    details = dict(bad.get(identifier, dict(reason="empty_response_on_retry", returned_dates=[],
                                                           invalid_rows=0, quarantined_rows=0, source_datetime_samples=[])))
                    details.update(trading_date=str(day), order_book_id=identifier,
                        attempts=int(previous.get("attempts", 0))+1, first_detected_at=previous.get("first_detected_at", now),
                        last_attempt_at=now, last_run_id=runner.run_id)
                    bad[identifier] = details
                    unresolved.add(identifier)
                    cursor["resolved_gaps"].pop(identifier, None)
                elif was_gap and identifier in seen:
                    details = {k:v for k,v in previous.items() if k not in {"dataset","status"}}
                    details.update(trading_date=str(day), order_book_id=identifier, reason="valid_response_published",
                        attempts=int(previous.get("attempts",0))+1, first_detected_at=previous.get("first_detected_at",now),
                        last_attempt_at=now, last_run_id=runner.run_id, resolved_at=now,
                        returned_dates=[str(day)], invalid_rows=0, quarantined_rows=0, source_datetime_samples=[],
                        resolution_rows=int(frame.order_book_id.eq(identifier).sum()))
                    cursor["resolved_gaps"][identifier] = details
                    unresolved.discard(identifier)
            healthy = [i for i in ids if i not in bad]
            runner.storage.replace_daily_stage_batch(spec, stage, healthy, frame)
            for identifier, details in bad.items():
                gap_event(identifier, "gap_pending", details)
                LOGGER.warning("capital_flow_gap_pending dataset=%s date=%s stock=%s reason=%s invalid_rows=%d returned_dates=%s attempts=%d",
                               spec.name, day, identifier, details["reason"], details["invalid_rows"], details["returned_dates"], details["attempts"])
            cursor["gap_ids"] = sorted(unresolved)
            cursor["last_order_book_id"] = ids[-1]
            rows += len(frame)
            checkpoint()
            if batch_number == 1 or batch_number % 5 == 0 or batch_number == len(batches):
                LOGGER.info("bar_day_progress dataset=%s date=%s batch=%d/%d processed=%d/%d last=%s rows=%d quota_bytes=%d open_gaps=%d elapsed_seconds=%.1f",
                            spec.name, day, batch_number, len(batches), len(scope)-len(pending)+sum(len(b) for b in batches[:batch_number]),
                            len(scope), ids[-1], rows, consumed, len(unresolved), monotonic()-day_started)
        cursor["fetch_complete"] = True
        cursor["scan_complete"] = True
        checkpoint()
        if cursor["phase"] == "full" and not rows and not cursor["gap_ids"]:
            runner.storage.discard_daily_stage(spec, day)
            raise ValueError(f"RQData returned no minute capital flow for {day}")
        refreshed = [i for i in scope if i not in cursor["gap_ids"]]
        # A failed historical gap retry changes no ODS rows. Reuse its saved
        # publication counters instead of rescanning a million-row day.
        if cursor["phase"] == "repair" and not refreshed and latest:
            result = PublishResult(latest.row_count, latest.content_hash)
        else:
            result = runner.storage.publish_capital_flow_stage(spec, stage, day, refreshed)
        for identifier, details in cursor["resolved_gaps"].items():
            gap_event(identifier, "gap_resolved", details)
            LOGGER.info("capital_flow_gap_resolved dataset=%s date=%s stock=%s", spec.name, day, identifier)
        cursor["published"] = True
        status = "published_with_gaps" if cursor["gap_ids"] else "complete"
        runner.state.coverage_event(spec, str(day), status, range_start=str(day), range_end=str(day), partition_value=str(day),
            cursor=deepcopy(cursor), row_count=result.row_count, content_hash=result.content_hash,
            mutable_until=None if cursor["gap_ids"] else day+timedelta(days=spec.mutable_days),
            message=f"normal data published; {len(cursor['gap_ids'])} pending stock/date gaps" if cursor["gap_ids"] else "")
        runner.storage.discard_daily_stage(spec, day)
        LOGGER.log(logging.WARNING if cursor["gap_ids"] else logging.INFO,
                   "bar_day_%s dataset=%s date=%s day=%d/%d rows=%d open_gaps=%d elapsed_seconds=%.1f",
                   status, spec.name, day, position, len(planned), result.row_count, len(cursor["gap_ids"]), monotonic()-day_started)
    remaining = sum(r["status"] == "gap_pending" for (d,i),r in known.items() if date.fromisoformat(d) in planned)
    LOGGER.log(logging.WARNING if remaining else logging.INFO,
               "dataset_%s dataset=%s trading_days=%d open_gaps=%d elapsed_seconds=%.1f",
               "complete_with_gaps" if remaining else "complete", spec.name, len(planned), remaining, monotonic()-started)
    return remaining
