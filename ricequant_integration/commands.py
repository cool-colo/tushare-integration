from __future__ import annotations

import argparse
import fcntl
import json
import logging
import signal
from contextlib import contextmanager
from datetime import date, datetime, timedelta
from hashlib import sha256
from zoneinfo import ZoneInfo
from pathlib import Path
from types import FrameType
from typing import Any, Iterator

from ricequant_integration.client import RqDataClient
from ricequant_integration.quota import QuotaSnapshot
from ricequant_integration.runner import INDEX_WEIGHTS_EX_INDEXES, RiceQuantRunner
from ricequant_integration.settings import RiceQuantSettings
from ricequant_integration.storage import RiceQuantStorage
from ricequant_integration.factor_catalog import FACTOR_DATASET, select_factors, catalog_records
from ricequant_integration.factor_coverage import factor_coverage
from ricequant_integration.consensus_sources import CONSENSUS_SOURCES, INDICATOR
from ricequant_integration.consensus_coverage import consensus_coverage
from ricequant_integration.data_gaps import CAPITAL_FLOW_DATASET, gap_records
from ricequant_integration.matrix_sources import MATRIX_SOURCES
from ricequant_integration.state import StateStore
from ricequant_integration.specs import DATASET_SPECS
from ricequant_integration.earnings_sources import EARNINGS_FIELDS


SHUTDOWN_SIGNALS = (
    signal.SIGINT,
    signal.SIGTERM,
    signal.SIGHUP,
    signal.SIGQUIT,
)


def _shutdown_on_signal(signum: int, _frame: FrameType | None) -> None:
    """Turn process stop signals into normal stack unwinding.

    Ignoring follow-up stop signals protects the ClickHouse lock cleanup from
    an impatient second Ctrl+C. SIGKILL cannot be handled by any process.
    """

    for shutdown_signal in SHUTDOWN_SIGNALS:
        signal.signal(shutdown_signal, signal.SIG_IGN)
    raise SystemExit(128 + signum)


def install_shutdown_signal_handlers() -> None:
    for shutdown_signal in SHUTDOWN_SIGNALS:
        signal.signal(shutdown_signal, _shutdown_on_signal)


@contextmanager
def runner_lock(path: str) -> Iterator[None]:
    lock_path = Path(path)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError(
                f"another RiceQuant runner is active (lock: {path})"
            ) from exc
        yield


def _date(value: str | None) -> date | None:
    return date.fromisoformat(value) if value else None


def _target_row_count(storage: RiceQuantStorage, dataset: str, target: date) -> dict[str, Any]:
    receipt: dict[str, Any] = {"date": target.isoformat()}
    try:
        rows = storage.count_target_rows(DATASET_SPECS[dataset], target)
    except Exception as error:
        logging.warning("RiceQuant target row count unavailable for %s on %s (%s)", dataset, target, type(error).__name__)
        return receipt | {"status": "unavailable"}
    if rows is None:
        return receipt | {"status": "not_applicable"}
    return receipt | {"status": "counted", "rows": rows}


def _coverage_keys(dataset, target, settings):
    if dataset in {*EARNINGS_FIELDS, "stock_daily", "stock_open_auction", "stock_minute", CAPITAL_FLOW_DATASET, "tick", "stock_connect_holding_details"}:
        return (target.isoformat(),)
    if dataset in {"option_daily", "option_contract_property"}:
        return (target.strftime("%Y-%m"),)
    if dataset in {"index_daily", "index_components", "index_weights_ex"}:
        indexes = INDEX_WEIGHTS_EX_INDEXES if dataset == "index_weights_ex" else settings.indexes
        if indexes:
            return tuple(f"{index}:{target}" for index in indexes)
    if dataset in MATRIX_SOURCES:
        scope = sha256(b"").hexdigest()[:16]
        return (f"{scope}:{target:%Y-%m}",)
    raise ValueError(f"{dataset} has no supported date coverage contract")


def quota_payload(
    snapshot: QuotaSnapshot, min_reserve_bytes: int
) -> dict[str, Any]:
    """Return exact source counters plus convenient display units.

    RQData only exposes the current daily byte limit and bytes used.  Keep the
    exact counters in the output; derived GiB/percentage fields are for operator
    display and must not be used as a replacement for the source values.
    """

    gib = 1024**3
    if snapshot.unlimited:
        return {
            "quota_scope": "daily",
            "unlimited": True,
            "bytes_limit": snapshot.bytes_limit,
            "bytes_used": snapshot.bytes_used,
            "bytes_remaining": None,
            "used_percent": None,
            "limit_gib": None,
            "used_gib": round(snapshot.bytes_used / gib, 4),
            "remaining_gib": None,
            "framework_min_reserve_bytes": min_reserve_bytes,
            "bytes_available_before_min_reserve": None,
        }

    remaining = snapshot.bytes_remaining
    return {
        "quota_scope": "daily",
        "unlimited": False,
        "bytes_limit": snapshot.bytes_limit,
        "bytes_used": snapshot.bytes_used,
        "bytes_remaining": remaining,
        "used_percent": round(snapshot.bytes_used * 100 / snapshot.bytes_limit, 4),
        "limit_gib": round(snapshot.bytes_limit / gib, 4),
        "used_gib": round(snapshot.bytes_used / gib, 4),
        "remaining_gib": round(remaining / gib, 4),
        "framework_min_reserve_bytes": min_reserve_bytes,
        "bytes_available_before_min_reserve": max(
            0, remaining - min_reserve_bytes
        ),
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ricequant", description="Independent RQData ingestion runner"
    )
    parser.add_argument("--config", default="ricequant.yaml")
    parser.add_argument("--log-level", default="INFO")
    parser.set_defaults(
        require_data_through=None,
        require_covered_date=None,
        resume_dividend_refresh=False,
        resume_consensus_refresh=False,
        report_target_date=None,
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("init-db", help="create RiceQuant final and control tables")
    for name in ("bootstrap", "incremental", "backfill", "repair-consensus-boundaries"):
        command = subparsers.add_parser(name)
        command.add_argument("--dataset", action="append", dest="datasets")
        command.add_argument("--instrument", action="append", dest="instruments")
        command.add_argument("--factor", action="append", dest="factors")
        command.add_argument("--consensus-date-rule", choices=("rice_create_tm", "rpt_dt"))
        command.add_argument("--consensus-report-range", type=int, choices=(0, 3), action="append", dest="consensus_report_ranges")
        command.add_argument("--start")
        command.add_argument("--end")
        if name == "incremental":
            command.add_argument("--report-target-date", help="Report stored trading-date rows for the matching --end date.")
            command.add_argument("--resume-dividend-refresh", action="store_true",
                                 help="Resume the recurring dividend refresh with a fixed --end date.")
            command.add_argument("--resume-consensus-refresh", action="store_true",
                                 help="Finish the pending consensus refresh before advancing to --end.")
            date_proof = command.add_mutually_exclusive_group()
            date_proof.add_argument("--require-data-through")
            date_proof.add_argument("--require-covered-date")
    subparsers.add_parser("status", help="show the latest dataset coverage events")
    subparsers.add_parser("quota", help="show the current RQData daily byte quota")
    subparsers.add_parser("factor-catalog", help="show the local 71-name catalog without API access")
    gaps = subparsers.add_parser("gaps", help="read pending stock/date gaps without API calls")
    gaps.add_argument("--dataset", choices=[CAPITAL_FLOW_DATASET], default=CAPITAL_FLOW_DATASET)
    gaps.add_argument("--start")
    gaps.add_argument("--end")
    gaps.add_argument("--instrument", action="append", dest="instruments")
    gaps.add_argument("--include-resolved", action="store_true")
    gaps.add_argument("--limit", type=int, default=200)
    coverage = subparsers.add_parser("coverage", help="read factor coverage without API calls")
    coverage.add_argument("--dataset", choices=[FACTOR_DATASET, *CONSENSUS_SOURCES], default=FACTOR_DATASET)
    coverage.add_argument("--consensus-date-rule", choices=("rice_create_tm", "rpt_dt"))
    coverage.add_argument("--consensus-report-range", type=int, choices=(0,3), action="append", dest="consensus_report_ranges")
    coverage.add_argument("--factor", action="append", dest="factors")
    coverage.add_argument("--instrument", action="append", dest="instruments")
    coverage.add_argument("--start")
    coverage.add_argument("--end")
    return parser


def main(argv: list[str] | None = None) -> int:
    install_shutdown_signal_handlers()
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper()),
        format="%(asctime)s %(levelname)s %(message)s",
    )
    settings = RiceQuantSettings.load(
        args.config, require_token=args.command not in {"init-db", "status", "coverage", "factor-catalog", "gaps"}
    )
    if args.command == "gaps":
        lower, upper = _date(args.start), _date(args.end)
        if args.limit < 1 or (lower and upper and lower > upper):
            raise ValueError("gaps requires a positive limit and start <= end")
        storage = RiceQuantStorage(settings.database)
        try:
            records = gap_records(StateStore(storage,"read-only-gap-status"), args.dataset, start=lower, end=upper,
                instruments=args.instruments or (), include_resolved=args.include_resolved, limit=args.limit)
            print(json.dumps(records, ensure_ascii=False))
        finally:
            storage.client.close()
        return 0
    if args.command == "factor-catalog":
        print(json.dumps(catalog_records(settings.stock_factor_daily_enabled_factors), ensure_ascii=False))
        return 0
    if args.command == "coverage":
        if args.dataset in CONSENSUS_SOURCES:
            if args.consensus_date_rule is not None and args.dataset != INDICATOR:
                raise ValueError("--consensus-date-rule only applies to stock_consensus_indicator")
            if args.consensus_report_ranges is not None and args.dataset == INDICATOR:
                raise ValueError("--consensus-report-range only applies to stock_consensus_comp_indicators")
            if args.factors:
                raise ValueError("--factor only applies to stock_factor_daily")
            lower = _date(args.start) or date.fromisoformat(settings.consensus_start_date)
            upper = min(_date(args.end) or date.today(),datetime.now(ZoneInfo("Asia/Shanghai")).date()-timedelta(days=1))
            if lower > upper:
                raise ValueError("coverage start is after end")
            print(json.dumps(consensus_coverage(RiceQuantStorage(settings.database),args.dataset,lower,upper,
                args.instruments or (),args.consensus_date_rule or "rice_create_tm",args.consensus_report_ranges or settings.consensus_report_ranges),ensure_ascii=False))
            return 0
        factors = select_factors(args.factors or settings.stock_factor_daily_enabled_factors)
        lower = _date(args.start) or date.fromisoformat(settings.stock_factor_daily_start_date)
        upper = min(_date(args.end) or date.today(), RiceQuantRunner._completed_data_date(
            datetime.now(ZoneInfo("Asia/Shanghai")), settings.daily_data_ready_time))
        if lower > upper:
            raise ValueError("coverage start is after end")
        print(json.dumps(factor_coverage(RiceQuantStorage(settings.database), factors, lower, upper,
                                       args.instruments or ()), ensure_ascii=False))
        return 0
    if args.command == "quota":
        client = RqDataClient(settings.token)
        client.initialize()
        print(
            json.dumps(
                quota_payload(client.quota(), settings.quota_min_reserve_bytes),
                ensure_ascii=False,
            )
        )
        return 0
    if args.command == "init-db":
        RiceQuantStorage(settings.database).initialize()
        print("RiceQuant tables initialized")
        return 0
    if args.command == "status":
        storage = RiceQuantStorage(settings.database)
        frame = storage.client.query_df(
            f"""
            SELECT dataset, slice_key,
                   argMax(status, tuple(event_time, event_id)) AS latest_status,
                   argMax(range_end, tuple(event_time, event_id)) AS latest_range_end,
                   argMax(row_count, tuple(event_time, event_id)) AS latest_row_count,
                   max(event_time) AS latest_event_time
            FROM {storage.db}.`ricequant_coverage_event`
            GROUP BY dataset, slice_key
            ORDER BY dataset, latest_event_time DESC
            LIMIT 200
            """
        )
        frame = frame.rename(
            columns={
                "latest_status": "status",
                "latest_range_end": "range_end",
                "latest_row_count": "row_count",
                "latest_event_time": "event_time",
            }
        )
        print(frame.to_json(orient="records", date_format="iso", force_ascii=False))
        return 0

    if args.command == "backfill" and (not args.start or not args.end):
        raise SystemExit("backfill requires --start and --end")
    if args.command == "repair-consensus-boundaries":
        if not args.end:
            raise SystemExit("repair-consensus-boundaries requires --end")
        args.datasets = args.datasets or [INDICATOR]
    end = _date(args.end)
    report_target = _date(args.report_target_date)
    if report_target is not None and (
        report_target != end or len(args.datasets or ()) != 1 or args.instruments or args.factors
    ):
        raise ValueError("--report-target-date requires one full-scope dataset and the matching --end date")
    with runner_lock(settings.lock_file):
        runner = RiceQuantRunner(settings)
        required_coverage = _date(args.require_covered_date)
        required_date = required_coverage or _date(args.require_data_through)
        if required_date and runner.today < required_date:
            raise ValueError(f"Required {required_date} but RiceQuant data cutoff is {runner.today}")
        keys = ()
        if required_coverage:
            if len(args.datasets or ()) != 1 or args.instruments or args.factors or end != required_coverage:
                raise ValueError("Date coverage requires one full-scope dataset and the matching --end date")
            dataset = args.datasets[0]
            keys = _coverage_keys(dataset, required_coverage, settings)
        refresh_options = (
            {"resume_dividend_refresh": True}
            if args.resume_dividend_refresh else {}
        )
        if args.resume_consensus_refresh:
            refresh_options["resume_consensus_refresh"] = True
        summary = runner.run(
            mode=args.command,
            datasets=args.datasets,
            start=_date(args.start),
            end=end,
            instruments=args.instruments,
            factors=args.factors,
            consensus_date_rule=args.consensus_date_rule,
            consensus_report_ranges=args.consensus_report_ranges,
            **refresh_options,
        )
        if keys and summary.status in {"complete", "complete_with_gaps"}:
            completed = runner.state.completed_slice_ranges(dataset, slice_keys=keys)
            missing = [key for key in keys if key not in completed or not (
                completed[key][0] <= required_coverage <= completed[key][1]
            )]
            if missing:
                raise RuntimeError(f"{dataset} has no complete coverage for {required_coverage}: {', '.join(missing)}")
        result = vars(summary).copy()
        if report_target is not None and summary.status in {"complete", "complete_with_gaps"}:
            result["target_row_count"] = _target_row_count(runner.storage, args.datasets[0], report_target)
    print(json.dumps(result, ensure_ascii=False))
    if summary.status == "quota_paused" and set(args.datasets or ()).intersection({"stock_consensus_indicator", "stock_consensus_comp_indicators"}):
        # New consensus wrappers must never build DWD from a paused bundle.
        # Preserve the historical exit contract of all existing datasets.
        return 75
    # quota_paused is an expected, resumable state. Schedulers must not retry it
    # immediately and burn the remaining reserve.
    return 0
