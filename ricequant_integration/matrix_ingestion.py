"""Monthly, resumable authoritative collection for independent source APIs."""
from __future__ import annotations

import hashlib
import json
import logging
from datetime import date, timedelta
from time import monotonic
import uuid

from ricequant_integration.matrix_sources import MATRIX_SOURCES
from ricequant_integration.planner import month_slices
from ricequant_integration.specs import DATASET_SPECS
from ricequant_integration.transform import matrix_source_frame


LOGGER = logging.getLogger(__name__)


def sync_matrix_source(runner, dataset: str, mode: str, start: date | None, end: date | None, *, request_id: str | None = None) -> None:
    """Bind every incomplete stage to immutable interval and universe manifests."""
    contract = MATRIX_SOURCES[dataset]
    spec = DATASET_SPECS[dataset]
    request_id = request_id or uuid.uuid4().hex
    contract_hash = hashlib.sha256(json.dumps({
        "api": contract.api_name, "date": contract.date_column,
        "columns": [(column.name, column.sql_type) for column in contract.columns],
        "keys": contract.keys, "identity_fields": contract.identity_fields,
    }, sort_keys=True).encode()).hexdigest()
    scope = runner.requested_order_book_ids
    scope_hash = hashlib.sha256("\n".join(scope).encode()).hexdigest()[:16]
    history = runner._dataset_history_start(dataset)
    upper = min(end or runner.today, runner.today)
    if start:
        lower = start
    elif mode in {"backfill", "bootstrap"}:
        lower = history
    else:
        # A two-stock diagnostic must not advance the all-market watermark.
        last = runner.state.latest_completed_end(dataset, f"{scope_hash}:")
        lower = max(history, (last or history) - timedelta(days=contract.rescan_days - 1))
    if lower > upper:
        raise ValueError(f"{dataset} start is after end")
    # Announcements may be on non-trading days. Calendar metadata includes the
    # next trading day, without feeding future dates to other market consumers.
    runner._sync_calendar(lower, runner.today + timedelta(days=14))
    completed = runner.state.completed_slice_ranges(dataset)
    started = monotonic()
    planned = list(month_slices(lower, upper))
    LOGGER.info("dataset_started dataset=%s mode=%s range=%s..%s months=%d scope=%s", dataset, mode, lower, upper, len(planned), "selected" if scope else "all_A_shares")
    universe_cache = None
    for position, desired in enumerate(planned, 1):
        slice_key = f"{scope_hash}:{desired.start:%Y-%m}"
        if slice_key in completed:
            bounds = completed[slice_key]
            proof = runner.state.latest(dataset, slice_key)
            same_contract = proof and proof.cursor.get("contract_hash") == contract_hash
            same_request = proof and proof.cursor.get("request_id") == request_id
            if same_contract and (
                (mode == "bootstrap" and bounds[0] <= desired.start and bounds[1] >= desired.end)
                or (same_request and bounds == (desired.start, desired.end))
            ):
                # A process can stop after completion is recorded but before
                # stage cleanup. This exact source/month/scope is committed.
                runner.storage.discard_partition_stage(spec, f"{desired.start:%Y%m}_{scope_hash}")
                continue
        while True:
            latest = runner.state.latest(dataset, slice_key)
            cursor = latest.cursor.copy() if latest and latest.status in {"partial", "quota_paused"} else None
            stage_suffix = f"{desired.start:%Y%m}_{scope_hash}"
            stage, existed = runner.storage.prepare_partition_stage(spec, stage_suffix)
            if cursor:
                if cursor.get("contract_hash") != contract_hash:
                    raise ValueError(f"{dataset} source contract changed; migrate its schema/stage before resuming")
                slice_lower = date.fromisoformat(cursor["range_start"])
                slice_upper = date.fromisoformat(cursor["range_end"])
                manifest = runner.state.latest(dataset, f"universe:{cursor['cycle_id']}")
                if not manifest or manifest.status != "manifest":
                    raise ValueError(f"{dataset} resume manifest is missing")
                universe = list(manifest.cursor["instruments"])
                if not existed:
                    cursor["last_order_book_id"] = ""
                    cursor["all_market_fetched"] = False
                LOGGER.info("source_month_resumed dataset=%s range=%s..%s last=%s stage_existed=%s", dataset, slice_lower, slice_upper, cursor["last_order_book_id"], existed)
            else:
                # A stage without a corresponding partial checkpoint cannot
                # justify skipping any instruments. Recreate ONLY this source stage.
                if existed:
                    runner.storage.discard_partition_stage(spec, stage_suffix)
                    stage, _ = runner.storage.prepare_partition_stage(spec, stage_suffix)
                slice_lower, slice_upper = desired.start, desired.end
                if universe_cache is None:
                    if scope:
                        universe_cache = list(scope)
                    else:
                        raw, _ = runner._fetch(dataset, "all_instruments:CS:including_delisted", runner.client.matrix_instruments)
                        if raw.empty or "order_book_id" not in raw:
                            raise ValueError(f"{dataset} A-share universe is missing")
                        universe_cache = sorted({str(v) for v in raw.order_book_id.dropna() if not str(v).startswith(("200", "900"))})
                    if not universe_cache or any(v.startswith(("200", "900")) for v in universe_cache):
                        raise ValueError(f"{dataset} requires a nonempty A-share scope")
                universe = universe_cache
                cycle_id = uuid.uuid4().hex
                runner.state.coverage_event(spec, f"universe:{cycle_id}", "manifest", cursor={"instruments": universe})
                cursor = {"cycle_id": cycle_id, "request_id": request_id, "contract_hash": contract_hash, "range_start": str(slice_lower), "range_end": str(slice_upper), "last_order_book_id": "", "all_market_fetched": False}
            runner.state.coverage_event(spec, slice_key, "partial", range_start=str(slice_lower), range_end=str(slice_upper), cursor=cursor)
            pending = [value for value in universe if value > cursor["last_order_book_id"]]
            batches = [universe] if contract.all_market else list(runner._batches(pending, runner.settings.matrix_batch_size))
            if contract.all_market and cursor["all_market_fetched"]:
                batches = []
            for batch_position, batch in enumerate(batches, 1):
                raw, consumed = runner._fetch(
                    dataset, f"{slice_lower}:{slice_upper}:{batch[0]}-{batch[-1]}",
                    lambda ids=batch: runner.client.matrix_data(dataset, ids, slice_lower, slice_upper),
                )
                frame = matrix_source_frame(dataset, raw, runner.run_id)
                if contract.all_market:
                    if scope:
                        frame = frame.loc[frame.order_book_id.isin(scope)].copy()
                    else:
                        frame = frame.loc[~frame.order_book_id.str.startswith(("200", "900"))].copy()
                unexpected = set(frame.order_book_id) - set(batch)
                if unexpected:
                    raise ValueError(f"{dataset} returned unexpected instruments: {sorted(unexpected)[:5]}")
                if not frame.empty and not frame[contract.date_column].between(slice_lower, slice_upper).all():
                    raise ValueError(f"{dataset} returned dates outside its authoritative interval")
                runner.storage.replace_partition_stage_batch(spec, stage, "order_book_id", batch, frame)
                cursor["last_order_book_id"] = batch[-1]
                cursor["all_market_fetched"] = contract.all_market
                runner.state.coverage_event(spec, slice_key, "partial", range_start=str(slice_lower), range_end=str(slice_upper), cursor=cursor.copy(), quota_bytes_used=consumed)
                LOGGER.info("source_month_progress dataset=%s month=%d/%d batch=%d/%d range=%s..%s rows=%d quota_bytes=%d elapsed_seconds=%.1f", dataset, position, len(planned), batch_position, len(batches), slice_lower, slice_upper, len(frame), consumed, monotonic() - started)
            result = runner.storage.publish_source_range_stage(
                spec, stage, f"{slice_lower:%Y%m}", contract.date_column,
                slice_lower, slice_upper, tuple(universe),
            )
            cursor["request_id"] = request_id
            runner.state.coverage_event(spec, slice_key, "complete", range_start=str(slice_lower), range_end=str(slice_upper), cursor=cursor, partition_value=f"{slice_lower:%Y%m}", row_count=result.row_count, content_hash=result.content_hash)
            runner.storage.discard_partition_stage(spec, stage_suffix)
            if (slice_lower, slice_upper) == (desired.start, desired.end):
                break
            # Finish saved bounds first, then independently refresh the extended
            # requested interval. Never stretch the old cursor to a new end.
        LOGGER.info("source_month_complete dataset=%s month=%d/%d range=%s..%s rows=%d", dataset, position, len(planned), desired.start, desired.end, result.row_count)
    LOGGER.info("dataset_complete dataset=%s range=%s..%s months=%d elapsed_seconds=%.1f", dataset, lower, upper, len(planned), monotonic() - started)


def sync_matrix_bundle(runner, datasets: list[str], mode: str, start: date | None, end: date | None) -> None:
    """Resume a multi-table historical job without spending quota on finished tables.

    A fully successful backfill invoked again is deliberately a fresh refresh.
    Only a partial bundle reuses its request ID and completed-month proofs.
    """
    if not datasets:
        return
    if mode == "incremental":
        for dataset in datasets:
            sync_matrix_source(runner, dataset, mode, start, end)
        return
    owner = DATASET_SPECS[datasets[0]]
    scope = runner.requested_order_book_ids
    signature = json.dumps([datasets, mode, str(start or "auto"), str(end or "auto"), scope])
    bundle_key = "bundle:" + hashlib.sha256(signature.encode()).hexdigest()
    contracts_hash = hashlib.sha256(json.dumps({
        name: {"api": MATRIX_SOURCES[name].api_name,
               "columns": [(c.name, c.sql_type) for c in MATRIX_SOURCES[name].columns],
               "keys": MATRIX_SOURCES[name].keys,
               "identity": MATRIX_SOURCES[name].identity_fields,
               "date": MATRIX_SOURCES[name].date_column,
               "history": MATRIX_SOURCES[name].history_basis}
        for name in datasets
    }, sort_keys=True).encode()).hexdigest()
    desired_end = min(end or runner.today, runner.today)
    latest = runner.state.latest(owner.name, bundle_key)
    if latest and latest.status == "partial":
        cursor = latest.cursor.copy()
        if cursor.get("contracts_hash") != contracts_hash:
            raise ValueError("matrix bundle contracts changed; migrate before resuming")
        LOGGER.info("source_bundle_resumed completed=%s data_through=%s phase=%s", ",".join(cursor["completed_datasets"]), cursor["data_through"], cursor["phase"])
    else:
        cursor = {
            "request_id": uuid.uuid4().hex, "contracts_hash": contracts_hash,
            "start_date": str(start or runner._dataset_history_start(datasets[0])),
            "data_through": str(desired_end), "completed_datasets": [], "phase": "history",
        }
    runner.state.coverage_event(owner, bundle_key, "partial", cursor=cursor)
    while True:
        data_through = date.fromisoformat(cursor["data_through"])
        for dataset in datasets:
            if dataset in cursor["completed_datasets"]:
                LOGGER.info("source_bundle_dataset_skipped dataset=%s reason=completed_in_this_request", dataset)
                continue
            phase_mode = mode if cursor["phase"] == "history" else "incremental"
            phase_start = date.fromisoformat(cursor["start_date"])
            if cursor["phase"] == "extension":
                scope_hash = hashlib.sha256("\n".join(scope).encode()).hexdigest()[:16]
                last = runner.state.latest_completed_end(dataset, f"{scope_hash}:")
                phase_start = max(phase_start, min(last or data_through, data_through)
                                  - timedelta(days=MATRIX_SOURCES[dataset].rescan_days - 1))
            sync_matrix_source(runner, dataset, phase_mode, phase_start, data_through, request_id=cursor["request_id"])
            cursor["completed_datasets"] = cursor["completed_datasets"] + [dataset]
            runner.state.coverage_event(owner, bundle_key, "partial", cursor=cursor.copy())
        if data_through < desired_end:
            # First finish the pinned old quota-day cutoff consistently across
            # all tables. Extend with each API's incremental window, not another
            # full 2015 backfill of already completed tables.
            cursor.update(request_id=uuid.uuid4().hex, data_through=str(desired_end),
                          phase="extension", completed_datasets=[])
            runner.state.coverage_event(owner, bundle_key, "partial", cursor=cursor.copy())
            continue
        break
    runner.state.coverage_event(owner, bundle_key, "complete", cursor=cursor,
                               range_start=cursor["start_date"], range_end=cursor["data_through"])
