"""Read-only factor/month/request-scope coverage; no visibility gating."""
from datetime import date, timedelta
import json

from ricequant_integration.factor_catalog import FACTOR_DATASET
from ricequant_integration.factor_ingestion import scope_hash, STAT_NAMES
from ricequant_integration.planner import month_slices
from ricequant_integration.storage import quote_string


def factor_coverage(storage, factors, lower: date, upper: date, instruments=()):
    scope = scope_hash(tuple(sorted(set(instruments))))
    rows = storage.client.query(
        "SELECT slice_key, argMax(status,tuple(event_time,event_id)) AS current_status, "
        "argMax(range_start,tuple(event_time,event_id)) AS current_start, "
        "argMax(range_end,tuple(event_time,event_id)) AS current_end, "
        "argMax(cursor_json,tuple(event_time,event_id)) AS current_cursor, "
        "max(event_time) AS last_event_time FROM "
        f"{storage.db}.ricequant_coverage_event WHERE dataset={quote_string(FACTOR_DATASET)} "
        f"AND slice_key LIKE 'factor:%:{scope}:%' GROUP BY slice_key"
    ).result_rows
    selected = []
    for key, status, start, end, cursor, observed in rows:
        record = json.loads(cursor)
        name = record.get("factor_name")
        if name not in factors or not start or not end:
            continue
        start, end = date.fromisoformat(start), date.fromisoformat(end)
        if end < lower or start > upper:
            continue
        selected.append(dict(
            factor_name=name, month=f"{start:%Y-%m}", scope_hash=scope,
            requested_start=str(start), requested_end=str(end), status=status,
            response_status=record.get("response_status", status),
            request_id=record.get("request_id"), last_event_time=str(observed),
            **{metric: int(record.get("statistics", {}).get(metric, 0)) for metric in STAT_NAMES},
        ))
    requested = list(selected)
    for month in month_slices(lower, upper):
        for name in factors:
            intervals = sorted((max(month.start,date.fromisoformat(r["requested_start"])),
                                min(month.end,date.fromisoformat(r["requested_end"])))
                               for r in requested if r["factor_name"]==name and r["month"]==f"{month.start:%Y-%m}")
            cursor = month.start
            gaps = []
            for start,end in intervals:
                if cursor < start:
                    gaps.append((cursor,start-timedelta(days=1)))
                cursor = max(cursor,end+timedelta(days=1))
            if cursor <= month.end:
                gaps.append((cursor,month.end))
            for start,end in gaps:
                selected.append(dict(factor_name=name, month=f"{month.start:%Y-%m}", scope_hash=scope,
                                     requested_start=str(start), requested_end=str(end),
                                     status="not_requested", response_status="not_requested",
                                     **dict.fromkeys(STAT_NAMES, 0)))
    return sorted(selected, key=lambda r: (r["factor_name"], r["month"], r["requested_start"]))
