"""Monthly, resumable, scope-safe current-value factor collection."""
from __future__ import annotations

from collections import defaultdict
from datetime import date, timedelta
import hashlib
import json
import logging
from time import monotonic
import uuid

import numpy as np
import pandas as pd

from ricequant_integration.factor_catalog import (
    FACTOR_COLUMNS, FACTOR_DATASET, FACTOR_KEYS, FACTOR_HISTORY_START, contract_hash,
)
from ricequant_integration.factor_storage import FactorStorage
from ricequant_integration.factor_response import RETURNED_KEY_POLICY
from ricequant_integration.planner import month_slices
from ricequant_integration.quota import QuotaPaused
from ricequant_integration.specs import DATASET_SPECS
from ricequant_integration.transform import _normalise_index, SHANGHAI_TZ

LOGGER = logging.getLogger(__name__)
STAT_NAMES = ("rows", "finite", "nulls", "zeros", "positive_infinity", "negative_infinity")


def empty_statistics():
    return dict.fromkeys(STAT_NAMES, 0)


def scope_hash(ids):
    return hashlib.sha256("\n".join(ids).encode()).hexdigest()[:16]


def factor_prefix(name, scope):
    return f"factor:{name}:{scope}:"


def factor_frame(raw, factors, ids, lower, upper, trading_dates, batch_id):
    if raw is None or (isinstance(raw, pd.DataFrame) and raw.empty):
        return pd.DataFrame(columns=FACTOR_COLUMNS)
    if not isinstance(raw, pd.DataFrame):
        raise ValueError("get_factor must return a DataFrame or an empty response")
    source = _normalise_index(raw)
    if "trading_date" not in source and "date" in source:
        source = source.rename(columns={"date": "trading_date"})
    native = {"factor_name", "factor_value"}.issubset(source.columns)
    required = ({"order_book_id", "trading_date", "factor_name", "factor_value"} if native
                else {"order_book_id", "trading_date", *factors})
    if source.columns.duplicated().any() or set(source) != required:
        raise ValueError(f"factor response has missing, unknown or repeated columns: {sorted(set(source) ^ required)}")
    source["trading_date"] = pd.to_datetime(source.trading_date, format="ISO8601", errors="raise").dt.date
    if (source[list(FACTOR_KEYS[1:])].isna().any().any()
            or not source.order_book_id.isin(ids).all()
            or not source.trading_date.between(lower, upper).all()
            or not source.trading_date.isin(trading_dates).all()):
        raise ValueError("factor response has missing identities or out-of-scope securities/dates")
    if native:
        if not source.factor_name.isin(factors).all():
            raise ValueError("factor response has unrequested or missing factor identities")
        source["factor_value"] = pd.to_numeric(source.factor_value, errors="raise").astype("float64")
        result = source.copy()
    else:
        # Injectable authoritative wide responses remain supported in tests.
        # The production adapter never uses the SDK's padded wide DataFrame.
        for name in factors:
            source[name] = pd.to_numeric(source[name], errors="raise").astype("float64")
        result = source.melt(id_vars=["trading_date", "order_book_id"], value_vars=list(factors),
                             var_name="factor_name", value_name="factor_value")
    # Exact duplicates may collapse, conflicting keys (including NULL vs value)
    # must never be resolved by arbitrary row order.
    def value_identity(value):
        return "NULL" if pd.isna(value) else float(value).hex()
    duplicate = result.duplicated(list(FACTOR_KEYS), keep=False)
    if duplicate.any():
        repeated = result.loc[duplicate].copy()
        repeated["_value_identity"] = repeated.factor_value.map(value_identity)
        if (repeated.groupby(list(FACTOR_KEYS))._value_identity.nunique() > 1).any():
            raise ValueError("conflicting factor rows share a business key")
        result = result.drop_duplicates(list(FACTOR_KEYS))
    infinite = np.isinf(result.factor_value)
    if infinite.any():
        counts = result.loc[infinite].groupby("factor_name").size().to_dict()
        LOGGER.warning("source_infinity_preserved dataset=%s fields=%s samples=%s", FACTOR_DATASET,
                       counts, result.loc[infinite].head(3).to_dict("records"))
    result["_batch_id"] = batch_id
    result["_ingest_time"] = pd.Timestamp.now(tz=SHANGHAI_TZ)
    return result[list(FACTOR_COLUMNS)].reset_index(drop=True)


def frame_statistics(frame):
    result = {}
    for name, values in frame.groupby("factor_name").factor_value:
        array = values.to_numpy(dtype="float64")
        result[name] = dict(zip(STAT_NAMES, map(int, (
            len(array), np.isfinite(array).sum(), np.isnan(array).sum(), (array == 0).sum(),
            np.isposinf(array).sum(), np.isneginf(array).sum(),
        ))))
    return result


def universe_records(raw, selected):
    if not isinstance(raw, pd.DataFrame) or raw.empty or "order_book_id" not in raw:
        raise ValueError("factor A-share catalog is missing")
    rows = []
    for source in raw.to_dict("records"):
        identifier = str(source["order_book_id"])
        if not identifier.endswith((".XSHG", ".XSHE")) or identifier.startswith(("200", "900")):
            continue
        if selected and identifier not in selected:
            continue
        record = {"order_book_id": identifier}
        for column in ("listed_date", "de_listed_date"):
            value = source.get(column)
            parsed = pd.to_datetime(value, errors="coerce")
            record[column] = None if pd.isna(parsed) else str(parsed.date())
        rows.append(record)
    indexed = {r["order_book_id"]: r for r in rows}
    if selected and set(selected) != set(indexed):
        raise ValueError(f"requested securities are not in the Shanghai/Shenzhen A-share catalog: {sorted(set(selected)-set(indexed))}")
    if not indexed:
        raise ValueError("factor A-share catalog has no eligible securities")
    return [indexed[k] for k in sorted(indexed)]


def eligible_ids(records, lower, upper):
    return [r["order_book_id"] for r in records
            if (r["listed_date"] is None or r["listed_date"] <= str(upper))
            and (r["de_listed_date"] is None or r["de_listed_date"] >= str(lower))]


def write_factor_events(runner, factors, scope, lower, upper, status, request_id, statistics):
    events = []
    for name in factors:
        stats = statistics.get(name, empty_statistics())
        events.append(dict(
            slice_key=f"{factor_prefix(name, scope)}{lower}:{upper}", status=status,
            range_start=str(lower), range_end=str(upper), partition_value=f"{lower:%Y%m}",
            row_count=stats["rows"], cursor=dict(
                factor_name=name, scope_hash=scope, request_id=request_id,
                contract_hash=contract_hash((name,)), statistics=stats,
                response_status="success_empty" if status == "complete" and not stats["rows"] else status,
            ), mutable_until=upper+timedelta(days=7),
        ))
    runner.state.coverage_events(DATASET_SPECS[FACTOR_DATASET], events)


def sync_factor_daily(runner, mode, start, end, factors):
    spec = DATASET_SPECS[FACTOR_DATASET]
    storage = FactorStorage(runner.storage)
    storage.check_schema()
    catalog, _ = runner._fetch(FACTOR_DATASET, "factor_catalog", runner.client.stock_factor_names)
    if set(factors) - set(catalog):
        raise ValueError(f"phase-one factors missing from the vendor catalog: {sorted(set(factors)-set(catalog))}")
    storage.sync_catalog(runner.settings.stock_factor_daily_enabled_factors)
    scope = scope_hash(runner.requested_order_book_ids)
    history = date.fromisoformat(runner.settings.stock_factor_daily_start_date)
    desired_end = min(end or runner.today, runner.today)
    signature = json.dumps([mode, factors, str(start or "auto"), str(end or "auto"), scope, contract_hash(factors)])
    cycle_key = "factor_cycle:" + hashlib.sha256(signature.encode()).hexdigest()
    latest = runner.state.latest(FACTOR_DATASET, cycle_key)
    if latest and (latest.status == "partial" or (mode == "bootstrap" and latest.status == "complete")):
        cursor = latest.cursor.copy()
        LOGGER.info("factor_cycle_resumed request=%s through=%s completed_months=%d", cursor["request_id"],
                    cursor["data_through"], len(cursor["completed_months"]))
    else:
        starts = {}
        for name in factors:
            last = runner.state.latest_completed_end(FACTOR_DATASET, factor_prefix(name, scope))
            starts[name] = str(start or (history if mode != "incremental" or last is None
                                        else max(history, last-timedelta(days=6))))
        cursor = dict(request_id=uuid.uuid4().hex, starts=starts, data_through=str(desired_end),
                      completed_months=[], phase="history", original_starts=starts.copy())
    runner.state.coverage_event(spec, cycle_key, "partial", cursor=cursor)
    earliest = min(date.fromisoformat(v) for v in cursor["starts"].values())
    calendar = set(runner._sync_calendar(earliest, desired_end)) if earliest <= desired_end else set()
    started = monotonic()
    LOGGER.info("dataset_started dataset=%s factors=%d range=%s..%s", FACTOR_DATASET, len(factors), earliest, desired_end)
    while True:
        request_id = cursor["request_id"]
        manifest_key = "factor_universe:" + request_id
        manifest = runner.state.latest(FACTOR_DATASET, manifest_key)
        if manifest:
            records = manifest.cursor["records"]
        else:
            raw, _ = runner._fetch(FACTOR_DATASET, "A_shares_including_delisted", runner.client.matrix_instruments)
            records = universe_records(raw, runner.requested_order_book_ids)
            runner.state.coverage_event(spec, manifest_key, "manifest", cursor={"records": records})
        cutoff = date.fromisoformat(cursor["data_through"])
        starts = {k: date.fromisoformat(v) for k, v in cursor["starts"].items()}
        planned = list(month_slices(min(starts.values()), cutoff))
        for position, month in enumerate(planned, 1):
            label = f"{month.start:%Y-%m}"
            suffix = f"factor_{request_id}_{month.start:%Y%m}"
            month_key = f"factor_month:{request_id}:{label}"
            proof = runner.state.latest(FACTOR_DATASET, month_key)
            if label in cursor["completed_months"] or (proof and proof.status == "complete"):
                runner.storage.discard_partition_stage(spec, suffix)
                if label not in cursor["completed_months"]:
                    cursor["completed_months"].append(label)
                continue
            group_map = defaultdict(list)
            for name in factors:
                if starts[name] <= month.end:
                    lower = max(month.start, starts[name])
                    group_map[(lower, month.end)].append(name)
            stage, existed = runner.storage.prepare_partition_stage(spec, suffix)
            if proof and proof.status in {"partial", "quota_paused", "downloaded"} and existed:
                month_cursor = proof.cursor.copy()
                if month_cursor.get("source_presence_policy") != RETURNED_KEY_POLICY:
                    raise ValueError("legacy factor stage lacks returned-key provenance; "
                                     "start a fresh backfill for this interval; existing stage and cursor are preserved")
            else:
                if existed:
                    runner.storage.discard_partition_stage(spec, suffix)
                    stage, _ = runner.storage.prepare_partition_stage(spec, suffix)
                groups = [dict(lower=str(lo), upper=str(hi), factors=names, last_id="")
                          for (lo, hi), names in sorted(group_map.items())]
                month_cursor = dict(groups=groups, statistics={}, source_presence_policy=RETURNED_KEY_POLICY)
            runner.state.coverage_event(spec, month_key, "partial", cursor=month_cursor)
            for group in month_cursor["groups"]:
                lower, upper = date.fromisoformat(group["lower"]), date.fromisoformat(group["upper"])
                names = group["factors"]
                ids = eligible_ids(records, lower, upper)
                pending = [v for v in ids if v > group["last_id"]]
                batches = list(runner._batches(pending, runner.settings.stock_factor_daily_batch_size))
                write_factor_events(runner, names, scope, lower, upper, "partial", request_id, month_cursor["statistics"])
                for batch_position, batch in enumerate(batches, 1):
                    try:
                        raw, consumed = runner._fetch(
                            FACTOR_DATASET, f"{lower}:{upper}:{batch[0]}-{batch[-1]}:{len(names)}factors",
                            lambda: runner.client.stock_factor_daily(batch, names, lower, upper),
                        )
                        frame = factor_frame(raw, names, batch, lower, upper, calendar, runner.run_id)
                        storage.replace_batch(spec, stage, batch, names, frame)
                    except QuotaPaused:
                        runner.state.coverage_event(spec, month_key, "quota_paused", cursor=month_cursor)
                        write_factor_events(runner, names, scope, lower, upper, "quota_paused", request_id,
                                            month_cursor["statistics"])
                        raise
                    except Exception:
                        write_factor_events(runner, names, scope, lower, upper, "failed", request_id,
                                            month_cursor["statistics"])
                        raise
                    for name, stats in frame_statistics(frame).items():
                        total = month_cursor["statistics"].setdefault(name, empty_statistics())
                        for metric in STAT_NAMES:
                            total[metric] += stats[metric]
                    group["last_id"] = batch[-1]
                    runner.state.coverage_event(spec, month_key, "partial", cursor=month_cursor)
                    write_factor_events(runner, names, scope, lower, upper, "partial", request_id, month_cursor["statistics"])
                    LOGGER.info("factor_month_progress month=%d/%d batch=%d/%d factors=%d rows=%d quota_bytes=%d elapsed_seconds=%.1f",
                                position, len(planned), batch_position, len(batches), len(names), len(frame), consumed, monotonic()-started)
            runner.state.coverage_event(spec, month_key, "downloaded", cursor=month_cursor)
            month_statistics = storage.statistics(stage)
            published = storage.publish_month(spec, stage, int(month.start.strftime("%Y%m")))
            for group in month_cursor["groups"]:
                write_factor_events(runner, group["factors"], scope, date.fromisoformat(group["lower"]),
                                    date.fromisoformat(group["upper"]), "complete", request_id, month_statistics)
            runner.state.coverage_event(spec, month_key, "complete", cursor=month_cursor)
            cursor["completed_months"].append(label)
            runner.state.coverage_event(spec, cycle_key, "partial", cursor=cursor)
            runner.storage.discard_partition_stage(spec, suffix)
            LOGGER.info("factor_month_complete month=%d/%d label=%s buckets=%d replaced=%d response_rows=%d elapsed_seconds=%.1f",
                        position, len(planned), label, len(published), sum(r["replaced"] for r in published),
                        sum(s["rows"] for s in month_statistics.values()), monotonic()-started)
        if cutoff >= desired_end:
            break
        # Finish saved bounds first, then extend using each factor's own window.
        cursor.update(request_id=uuid.uuid4().hex, completed_months=[], phase="extension", data_through=str(desired_end))
        cursor["starts"] = {name: str(max(date.fromisoformat(cursor["original_starts"][name]),
            (runner.state.latest_completed_end(FACTOR_DATASET, factor_prefix(name, scope)) or cutoff)-timedelta(days=6)))
            for name in factors}
        runner.state.coverage_event(spec, cycle_key, "partial", cursor=cursor)
    runner.state.coverage_event(spec, cycle_key, "complete", cursor=cursor)
    LOGGER.info("dataset_complete dataset=%s factors=%d elapsed_seconds=%.1f", FACTOR_DATASET, len(factors), monotonic()-started)
