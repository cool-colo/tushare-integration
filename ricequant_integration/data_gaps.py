"""Small durable stock/date gap records in the existing coverage event table."""
from datetime import date


CAPITAL_FLOW_DATASET = "stock_capital_flow_minute"
GAP_PREFIX = "gap:"


def gap_key(day, identifier):
    return f"{GAP_PREFIX}{day}:{identifier}"


def gap_records(state, dataset=CAPITAL_FLOW_DATASET, *, start=None, end=None,
                instruments=(), include_resolved=False, limit=None):
    records = []
    for event in state.coverage_records(dataset, GAP_PREFIX):
        if event["status"] not in {"gap_pending", "gap_resolved"}:
            continue
        if not include_resolved and event["status"] != "gap_pending":
            continue
        cursor = event["cursor"]
        day = date.fromisoformat(cursor["trading_date"])
        identifier = cursor["order_book_id"]
        if (start and day < start) or (end and day > end) or (instruments and identifier not in instruments):
            continue
        records.append(dict(dataset=dataset, status=event["status"], **cursor))
    records.sort(key=lambda r: (r["trading_date"], r["order_book_id"]))
    return records if limit is None else records[:limit]
