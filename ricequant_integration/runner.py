from __future__ import annotations

import calendar
import hashlib
import logging
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from time import monotonic
from typing import Any, Callable, Iterable, TypeVar
from zoneinfo import ZoneInfo

import pandas as pd

from ricequant_integration.client import RqDataClient
from ricequant_integration.capital_flow_ingestion import sync_capital_flow
from ricequant_integration.consensus_sources import CONSENSUS_SOURCES, INDICATOR, COMP, select_report_ranges
from ricequant_integration.consensus_ingestion import sync_consensus_bundle
from ricequant_integration.consensus_boundary_repair import repair_completed_boundaries
from ricequant_integration.factor_catalog import FACTOR_DATASET, select_factors, FACTOR_HISTORY_START
from ricequant_integration.factor_ingestion import sync_factor_daily
from ricequant_integration.financial_fields import FINANCIAL_FIELDS_BY_DATASET
from ricequant_integration.matrix_sources import MATRIX_SOURCES
from ricequant_integration.matrix_ingestion import sync_matrix_bundle
from ricequant_integration.planner import (
    DateSlice,
    daily_slices,
    incremental_start,
    month_end_trading_dates,
    month_slices,
    quarter_end_on_or_after,
    quarter_end_on_or_before,
    quarter_label,
)
from ricequant_integration.progress import ProgressReporter
from ricequant_integration.quota import QuotaGuard, QuotaPaused
from ricequant_integration.earnings_ingestion import earnings_start, sync_earnings
from ricequant_integration.earnings_sources import EARNINGS_FIELDS
from ricequant_integration.settings import RiceQuantSettings
from ricequant_integration.specs import DATASET_SPECS, INDEX_WEIGHTS_EX_INDEXES
from ricequant_integration.state import StateStore
from ricequant_integration.storage import RiceQuantStorage, quote_string
from ricequant_integration.transform import (
    add_metadata,
    concept_catalog_frame,
    concept_member_frame,
    concept_snapshot_frame,
    conform,
    citics_industry_snapshot_frame,
    dividend_frame,
    ex_factor_frame,
    financial_statement_frame,
    fund_holding_frame,
    industry_mapping_frame,
    industry_member_frame,
    index_components_frame,
    index_daily_frame,
    index_weights_ex_frame,
    index_weights_frame,
    instruments_frame,
    option_contract_property_frame,
    option_daily_frame,
    option_instruments_frame,
    sector_snapshot_frame,
    shenwan_industry_snapshot_frame,
    split_frame,
    stock_open_auction_frame,
    stock_connect_holding_frame,
    stock_daily_frame,
    stock_minute_frame,
    tick_frame,
)


LOGGER = logging.getLogger(__name__)
T = TypeVar("T")


DEFAULT_ESTIMATES = {
    **{name: 4 * 1024 * 1024 for name in EARNINGS_FIELDS},
    FACTOR_DATASET: 16 * 1024 * 1024,
    "trading_calendar": 2 * 1024 * 1024,
    "instruments": 4 * 1024 * 1024,
    "option_instruments": 8 * 1024 * 1024,
    "option_contract_property": 16 * 1024 * 1024,
    "option_daily": 32 * 1024 * 1024,
    "index_daily": 2 * 1024 * 1024,
    "index_components": 8 * 1024 * 1024,
    "index_weights": 4 * 1024 * 1024,
    "index_weights_ex": 8 * 1024 * 1024,
    "stock_daily": 4 * 1024 * 1024,
    "stock_open_auction": 4 * 1024 * 1024,
    "stock_minute": 32 * 1024 * 1024,
    "stock_capital_flow_minute": 32 * 1024 * 1024,
    "stock_ex_factor": 8 * 1024 * 1024,
    "stock_split": 4 * 1024 * 1024,
    "stock_dividend_info": 4 * 1024 * 1024,
    "stock_connect_holding_details": 16 * 1024 * 1024,
    "fund_holdings": 16 * 1024 * 1024,
    "financial_income": 32 * 1024 * 1024,
    "financial_balance": 64 * 1024 * 1024,
    "financial_cashflow": 32 * 1024 * 1024,
    "financial_metric": 16 * 1024 * 1024,
    "concept_catalog": 2 * 1024 * 1024,
    "concept_members": 8 * 1024 * 1024,
    "concept_snapshot": 2 * 1024 * 1024,
    "industry_mapping": 2 * 1024 * 1024,
    "industry_members": 2 * 1024 * 1024,
    "industry_snapshot": 4 * 1024 * 1024,
    "sector_snapshot": 2 * 1024 * 1024,
    "tick": 16 * 1024 * 1024,
}

SECTOR_NAMES = {
    "ConsumerDiscretionary": "非必需消费品",
    "ConsumerStaples": "必需消费品",
    "Energy": "能源",
    "Financials": "金融",
    "HealthCare": "医疗保健",
    "Industrials": "工业",
    "InformationTechnology": "信息技术",
    "Materials": "原材料",
    "TelecommunicationServices": "电信服务",
    "Utilities": "公共服务",
}

DEFAULT_ESTIMATES.update({name: 8 * 1024 * 1024 for name in MATRIX_SOURCES})
DEFAULT_ESTIMATES.update({name: 16 * 1024 * 1024 for name in CONSENSUS_SOURCES})

FINANCIAL_DATASETS = tuple(FINANCIAL_FIELDS_BY_DATASET)


@dataclass(frozen=True)
class RunSummary:
    run_id: str
    status: str
    message: str


@dataclass(frozen=True)
class _DividendRefresh:
    start: date
    end: date
    key: str
    saved: dict[str, Any] | None

    @property
    def calendar_start(self) -> date:
        if self.saved:
            return min(self.start, date.fromisoformat(self.saved["range_start"]))
        return self.start


class RiceQuantRunner:
    def __init__(
        self,
        settings: RiceQuantSettings,
        *,
        client: RqDataClient | None = None,
        storage: RiceQuantStorage | None = None,
        today: date | None = None,
    ):
        self.settings = settings
        self.client = client or RqDataClient(settings.token)
        self.storage = storage or RiceQuantStorage(settings.database)
        self.today = today or self._completed_data_date(
            datetime.now(ZoneInfo("Asia/Shanghai")), settings.daily_data_ready_time
        )
        self.consensus_today = (today or datetime.now(ZoneInfo("Asia/Shanghai")).date()) - timedelta(days=1)
        self.run_id = f"rq-{datetime.now():%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"
        self.state = StateStore(self.storage, self.run_id)
        self.progress = ProgressReporter(LOGGER, self.run_id)
        self.guard = QuotaGuard(
            settings.quota_min_reserve_bytes, settings.quota_estimate_multiplier
        )
        self.requested_order_book_ids: tuple[str, ...] = ()

    @staticmethod
    def _completed_data_date(as_of: datetime, ready_time: str) -> date:
        hour, minute = (int(part) for part in ready_time.split(":", maxsplit=1))
        if (as_of.hour, as_of.minute) < (hour, minute):
            return as_of.date() - timedelta(days=1)
        return as_of.date()

    def initialize(self) -> None:
        LOGGER.info(
            "initializing run_id=%s database=%s@%s:%s",
            self.run_id,
            self.settings.database.database,
            self.settings.database.host,
            self.settings.database.port,
        )
        self.storage.initialize()
        self.client.initialize()

    def run(
        self,
        mode: str,
        datasets: Iterable[str] | None = None,
        start: date | None = None,
        end: date | None = None,
        instruments: Iterable[str] | None = None,
        factors: Iterable[str] | None = None,
        consensus_date_rule: str | None = None,
        consensus_report_ranges: Iterable[int] | None = None,
        *,
        resume_dividend_refresh: bool = False,
        resume_consensus_refresh: bool = False,
    ) -> RunSummary:
        self.requested_order_book_ids = tuple(
            sorted({str(value) for value in (instruments or ())})
        )
        selected = self._resolve_datasets(datasets)
        if resume_dividend_refresh and (
            mode != "incremental" or start is not None or end is None
            or set(selected) != {"trading_calendar", "instruments", "stock_dividend_info"}
        ):
            raise ValueError("--resume-dividend-refresh requires only incremental stock_dividend_info with --end")
        if resume_dividend_refresh and end > self.today:
            raise ValueError(f"Dividend refresh cutoff {end} exceeds ready date {self.today}")
        consensus_datasets = [dataset for dataset in CONSENSUS_SOURCES if dataset in selected]
        if resume_consensus_refresh:
            if (
                mode != "incremental" or start is not None or end is None or self.requested_order_book_ids
                or not consensus_datasets or set(selected) - {*consensus_datasets, "trading_calendar", "instruments"}
            ):
                raise ValueError("--resume-consensus-refresh requires only full-scope incremental consensus datasets with --end")
            if end > self.consensus_today:
                raise ValueError(f"Consensus refresh cutoff {end} exceeds ready date {self.consensus_today}")
        if mode == "repair-consensus-boundaries" and (set(selected)-{"trading_calendar"} != {INDICATOR} or consensus_date_rule not in (None,"rice_create_tm")):
            raise ValueError("boundary repair only supports stock_consensus_indicator rice_create_tm")
        if consensus_date_rule is not None and INDICATOR not in selected:
            raise ValueError("--consensus-date-rule only applies to stock_consensus_indicator")
        if consensus_report_ranges is not None:
            consensus_report_ranges = select_report_ranges(consensus_report_ranges)
            if COMP not in selected:
                raise ValueError("--consensus-report-range only applies to stock_consensus_comp_indicators")
        if mode == "incremental" and consensus_date_rule not in (None, "rice_create_tm"):
            raise ValueError("consensus incremental requires rice_create_tm")
        if set(selected).intersection(CONSENSUS_SOURCES) and (start or date.fromisoformat(self.settings.consensus_start_date)) > min(end or self.consensus_today,self.consensus_today):
            raise ValueError("consensus start is after ready end")
        if factors is not None and FACTOR_DATASET not in selected:
            raise ValueError("--factor only applies to --dataset stock_factor_daily")
        selected_factors = ()
        if FACTOR_DATASET in selected:
            if mode in {"bootstrap", "backfill"} and not factors:
                raise ValueError("historical stock_factor_daily requires explicit --factor selection")
            selected_factors = select_factors(factors if factors is not None else self.settings.stock_factor_daily_enabled_factors)
            history = date.fromisoformat(self.settings.stock_factor_daily_start_date)
            if history < date.fromisoformat(FACTOR_HISTORY_START) or (start and start < history):
                raise ValueError("stock_factor_daily start must not precede its 2015-01-05 history boundary")
            if start and start > min(end or self.today, self.today):
                raise ValueError("stock_factor_daily start is after the ready end date")
        if self.requested_order_book_ids and {
            *EARNINGS_FIELDS,
            "stock_daily",
            "stock_open_auction",
            "stock_minute",
            "stock_capital_flow_minute",
            "tick",
        }.intersection(selected):
            raise ValueError(
                "--instrument supports stock factors, splits, dividends and matrix sources; "
                "partial-universe bar partitions are not publishable as all-market data"
            )
        if "stock_open_auction" in selected:
            earliest = self._dataset_history_start("stock_open_auction")
            if (start or earliest) < earliest or (start or earliest) > min(end or self.today, self.today):
                raise ValueError(f"invalid open auction range: history starts {earliest}, ready through {self.today}")
        run_started = monotonic()
        self._pending_data_gaps = 0
        LOGGER.info(
            "run_started run_id=%s mode=%s datasets=%s requested_start=%s "
            "requested_end=%s data_through=%s",
            self.run_id,
            mode,
            ",".join(selected),
            start or "auto",
            end or "auto",
            self.today,
        )
        self.initialize()
        with self.storage.distributed_runner_lock(self.run_id):
            self.state.run_event(
                mode, "started", message=f"datasets={','.join(selected)}"
            )
            try:
                dividend_refresh = (
                    self._plan_stock_dividend_refresh(
                        mode, start, end, resume_auto_end=resume_dividend_refresh,
                    )
                    if "stock_dividend_info" in selected
                    else None
                )
                trading_dates: list[date] = []
                factor_only = FACTOR_DATASET in selected and set(selected) <= {"trading_calendar", "instruments", FACTOR_DATASET}
                consensus_only = bool(set(selected).intersection(CONSENSUS_SOURCES)) and set(selected) <= {"trading_calendar", *CONSENSUS_SOURCES}
                if "trading_calendar" in selected and not factor_only and not consensus_only:
                    calendar_end = min(end or self.today, self.today)
                    earnings = {name: earnings_start(self, name, mode, start, calendar_end)
                                for name in selected if name in EARNINGS_FIELDS}
                    regular = [name for name in selected if name != "stock_open_auction" and name not in earnings]
                    auction_start = None
                    if "stock_open_auction" in selected:
                        auction_start = self._auction_start(mode, start, calendar_end)
                    calendar_start = (
                        min(earnings.values()) if earnings and regular == ["trading_calendar"]
                        else auction_start if auction_start and set(regular) <= {"trading_calendar", "instruments"}
                        else self._calendar_start(mode, regular, start)
                    )
                    fetch_start = min(calendar_start, auction_start or calendar_start, *earnings.values())
                    calendar = self._sync_calendar(
                        min(fetch_start, dividend_refresh.calendar_start) if dividend_refresh else fetch_start,
                        self.today + timedelta(days=14) if dividend_refresh else
                        calendar_end + timedelta(days=14) if earnings else calendar_end,
                    )
                    trading_dates = [day for day in calendar if calendar_start <= day <= calendar_end]
                    if earnings:
                        with self.client.earnings_market():
                            for name, lower in earnings.items():
                                sync_earnings(self, name, mode, lower, calendar_end, mode == "incremental" and start is None)
                    if auction_start is not None:
                        auction_dates = sorted(day for day in calendar if auction_start <= day <= calendar_end)
                        self._sync_stock_bars("stock_open_auction", mode, auction_dates, start, end)
                        if mode == "incremental" and start is None and auction_dates:
                            self._save_auction_progress(auction_start, auction_dates[-1])
                instrument_consumers = {
                    FACTOR_DATASET,
                    "tick",
                    "stock_daily",
                    "stock_open_auction",
                    "stock_minute",
                    "stock_capital_flow_minute",
                    "stock_ex_factor",
                    "stock_split",
                    "stock_dividend_info",
                    "stock_connect_holding_details",
                    "industry_snapshot",
                    *FINANCIAL_DATASETS,
                    *MATRIX_SOURCES,
                }
                if (
                    "instruments" in selected
                    and not instrument_consumers.intersection(selected)
                    and trading_dates
                ):
                    self._sync_instruments(trading_dates[-1])
                if "index_daily" in selected:
                    self._sync_index_daily(mode, trading_dates, start, end)
                if "index_components" in selected:
                    self._sync_index_components(mode, trading_dates, start, end)
                if "index_weights" in selected:
                    self._sync_index_weights(mode, trading_dates, start, end)
                if "index_weights_ex" in selected:
                    self._sync_index_weights_ex(mode, trading_dates, start, end)
                if "option_instruments" in selected:
                    self._sync_option_instruments(mode, trading_dates, start, end)
                if "option_contract_property" in selected:
                    self._sync_option_series(
                        "option_contract_property", mode, trading_dates, start, end
                    )
                if "option_daily" in selected:
                    self._sync_option_series(
                        "option_daily", mode, trading_dates, start, end
                    )
                for dataset in (
                    "stock_daily",
                    "stock_minute",
                    "stock_capital_flow_minute",
                ):
                    if dataset in selected:
                        self._sync_stock_bars(dataset, mode, trading_dates, start, end)
                if "stock_ex_factor" in selected:
                    self._sync_stock_factors(
                        "stock_ex_factor", mode, trading_dates, start, end
                    )
                if "stock_split" in selected:
                    self._sync_stock_factors(
                        "stock_split", mode, trading_dates, start, end
                    )
                if "stock_connect_holding_details" in selected:
                    self._sync_stock_connect_holdings(
                        mode, trading_dates, start, end
                    )
                if dividend_refresh is not None:
                    self._sync_stock_dividends(mode, start, end, plan=dividend_refresh)
                if "fund_holdings" in selected:
                    self._sync_fund_holdings(mode, start, end)
                sync_matrix_bundle(self, [dataset for dataset in MATRIX_SOURCES if dataset in selected], mode, start, end)
                if mode == "repair-consensus-boundaries":
                    repair_completed_boundaries(self,start or date.fromisoformat(self.settings.consensus_start_date),min(end or self.consensus_today,self.consensus_today))
                else:
                    sync_consensus_bundle(
                        self, consensus_datasets, mode, start, end, consensus_date_rule, consensus_report_ranges,
                        resume_auto_end=resume_consensus_refresh,
                    )
                for dataset in FINANCIAL_DATASETS:
                    if dataset in selected:
                        self._sync_financials(dataset, mode, start, end)
                if "concept_catalog" in selected:
                    self._sync_concept_catalog(mode, start, end)
                if "concept_members" in selected:
                    self._sync_concept_members(mode, start, end)
                if "concept_snapshot" in selected:
                    self._sync_concept_snapshot(mode, trading_dates, start, end)
                if "industry_mapping" in selected:
                    self._sync_industry_mapping(trading_dates, end)
                if "industry_members" in selected:
                    self._sync_industry_members(mode, start, end)
                if "industry_snapshot" in selected:
                    self._sync_industry_snapshot(mode, trading_dates, start, end)
                if "sector_snapshot" in selected:
                    self._sync_sector_snapshot(mode, trading_dates, end)
                if FACTOR_DATASET in selected:
                    sync_factor_daily(self, mode, start, end, selected_factors)
                if "tick" in selected:
                    self._sync_tick(mode, trading_dates, start, end)
            except QuotaPaused as exc:
                self.progress.finish("quota_paused")
                LOGGER.warning(
                    "run_quota_paused run_id=%s elapsed_seconds=%.1f reason=%s",
                    self.run_id,
                    monotonic() - run_started,
                    exc,
                )
                self.state.run_event(mode, "quota_paused", message=str(exc))
                return RunSummary(self.run_id, "quota_paused", str(exc))
            except Exception as exc:
                self.progress.finish("failed")
                LOGGER.exception(
                    "run_failed run_id=%s elapsed_seconds=%.1f",
                    self.run_id,
                    monotonic() - run_started,
                )
                self.state.run_event(
                    mode, "failed", message=f"{type(exc).__name__}: {exc}"
                )
                raise
            if self._pending_data_gaps:
                status = "complete_with_gaps"
                message = f"normal data published; {self._pending_data_gaps} stock/date gaps remain in ricequant_coverage_event"
                self.state.run_event(mode, status, message=message)
                self.progress.finish(status)
                LOGGER.warning("run_complete_with_gaps run_id=%s mode=%s pending_gaps=%d elapsed_seconds=%.1f",
                               self.run_id, mode, self._pending_data_gaps, monotonic()-run_started)
                return RunSummary(self.run_id, status, message)
            self.state.run_event(mode, "complete")
            self.progress.finish("complete")
            LOGGER.info(
                "run_complete run_id=%s mode=%s elapsed_seconds=%.1f",
                self.run_id,
                mode,
                monotonic() - run_started,
            )
            return RunSummary(self.run_id, "complete", "all selected datasets complete")

    def _calendar_start(
        self, mode: str, selected: list[str], requested_start: date | None
    ) -> date:
        if requested_start:
            return requested_start
        if "stock_dividend_info" in selected:
            selected = [dataset for dataset in selected if dataset != "stock_dividend_info"]
            if set(selected) <= {"trading_calendar", "instruments"}:
                return self._dataset_history_start("stock_dividend_info")
        selected_starts = [
            self._dataset_history_start(dataset)
            for dataset in selected
            if dataset not in {"trading_calendar", "instruments"}
        ]
        history_start = min(
            selected_starts,
            default=date.fromisoformat(self.settings.history_start_date),
        )
        if mode in {"bootstrap", "backfill"}:
            return history_start
        completed_ends: list[date] = []
        for dataset in selected:
            if dataset in {"trading_calendar", "instruments"}:
                continue
            if dataset.startswith("index_"):
                completed_ends.extend(
                    value
                    for index_id in self._dataset_index_ids(dataset)
                    if (
                        value := self.state.latest_completed_end(
                            dataset, f"{index_id}:"
                        )
                    )
                    is not None
                )
            elif (value := self.state.latest_completed_end(dataset)) is not None:
                completed_ends.append(value)
        if not completed_ends:
            return max(
                history_start,
                self.today
                - timedelta(days=max(62, self.settings.tick_lookback_calendar_days)),
            )
        # Use the least advanced dataset so a quota-created backlog is never
        # hidden by another dataset which has already reached today.
        rescan_days = max(DATASET_SPECS[name].mutable_days for name in selected)
        return max(history_start, min(completed_ends) - timedelta(days=rescan_days))

    def _dataset_history_start(self, dataset: str) -> date:
        if dataset in CONSENSUS_SOURCES:
            return date.fromisoformat(self.settings.consensus_start_date)
        if dataset == FACTOR_DATASET:
            return date.fromisoformat(self.settings.stock_factor_daily_start_date)
        if dataset in MATRIX_SOURCES:
            return date.fromisoformat(self.settings.matrix_start_date)
        if dataset == "index_weights_ex":
            return date.fromisoformat(self.settings.index_weights_ex_start_date)
        if dataset == "stock_daily":
            return date.fromisoformat(self.settings.stock_daily_start_date)
        if dataset == "stock_open_auction":
            return date.fromisoformat(self.settings.stock_open_auction_start_date)
        if dataset == "stock_minute":
            return date.fromisoformat(self.settings.stock_minute_start_date)
        if dataset == "stock_capital_flow_minute":
            return date.fromisoformat(self.settings.stock_capital_flow_minute_start_date)
        if dataset in {
            "option_instruments",
            "option_contract_property",
            "option_daily",
        }:
            return date.fromisoformat(self.settings.option_start_date)
        if dataset in {"stock_ex_factor", "stock_split"}:
            return date.fromisoformat(self.settings.factor_start_date)
        if dataset == "stock_connect_holding_details":
            return date.fromisoformat(
                self.settings.stock_connect_holding_start_date
            )
        if dataset == "fund_holdings":
            return date.fromisoformat(self.settings.fund_holding_start_date)
        if dataset == "stock_dividend_info":
            return date.fromisoformat(self.settings.stock_dividend_start_date)
        if dataset in FINANCIAL_DATASETS or dataset in EARNINGS_FIELDS:
            return date.fromisoformat(self.settings.financial_start_date)
        if dataset in {
            "concept_snapshot",
            "industry_snapshot",
            "sector_snapshot",
        }:
            return self.today - timedelta(
                days=self.settings.classification_lookback_calendar_days - 1
            )
        if dataset.startswith("concept_"):
            return date.fromisoformat(self.settings.concept_start_date)
        return date.fromisoformat(self.settings.history_start_date)

    def _dataset_index_ids(self, dataset: str) -> tuple[str, ...]:
        if dataset == "index_weights_ex":
            return INDEX_WEIGHTS_EX_INDEXES
        return self.settings.indexes

    @staticmethod
    def _completed_slice_covers(
        completed: dict[str, tuple[date, date]], planned: DateSlice
    ) -> bool:
        bounds = completed.get(planned.slice_key)
        return bool(bounds and bounds[0] <= planned.start and bounds[1] >= planned.end)

    @staticmethod
    def _batches(values: list[str], size: int) -> Iterable[list[str]]:
        for position in range(0, len(values), size):
            yield values[position : position + size]

    def _resolve_datasets(self, datasets: Iterable[str] | None) -> list[str]:
        requested = set(
            datasets
            or (
                "index_daily",
                "index_components",
                "index_weights",
                "index_weights_ex",
                "tick",
            )
        )
        unknown = requested - DATASET_SPECS.keys()
        if unknown:
            raise ValueError(f"unknown RiceQuant datasets: {sorted(unknown)}")
        financial_only = bool(requested) and requested <= set(FINANCIAL_DATASETS)
        if requested - {"trading_calendar"} and not financial_only:
            requested.add("trading_calendar")
        pending_dependencies = list(requested)
        while pending_dependencies:
            name = pending_dependencies.pop()
            for dependency in DATASET_SPECS[name].dependencies:
                if dependency not in requested:
                    requested.add(dependency)
                    pending_dependencies.append(dependency)
        # Financials use the instrument universe but their report-period
        # bounds do not depend on exchange trading dates.
        if financial_only:
            requested.discard("trading_calendar")
        order = [
            "trading_calendar",
            "instruments",
            "stock_connect_holding_details",
            "fund_holdings",
            "option_instruments",
            "option_contract_property",
            "option_daily",
            "index_daily",
            "index_components",
            "index_weights",
            "index_weights_ex",
            "stock_daily",
            "stock_open_auction",
            "stock_minute",
            "stock_capital_flow_minute",
            "stock_ex_factor",
            "stock_split",
            "stock_dividend_info",
            "financial_income",
            "financial_balance",
            "financial_cashflow",
            "financial_metric",
            "concept_catalog",
            "concept_members",
            "concept_snapshot",
            "industry_mapping",
            "industry_members",
            "industry_snapshot",
            "sector_snapshot",
            FACTOR_DATASET,
            "tick",
        ]
        order.extend(MATRIX_SOURCES)
        order.extend(CONSENSUS_SOURCES)
        order.extend(EARNINGS_FIELDS)
        return [name for name in order if name in requested]

    def _fetch(
        self, dataset: str, slice_key: str, operation: Callable[[], T]
    ) -> tuple[T, int]:
        self.progress.fetch_started(dataset, slice_key)
        try:
            before = self.client.quota()
            estimate = self.storage.estimate_bytes(dataset, DEFAULT_ESTIMATES[dataset])
            self.guard.check(before, estimate, f"{dataset}:{slice_key}")
            result = operation()
            after = self.client.quota()
            consumed = max(0, after.bytes_used - before.bytes_used)
            row_count = len(result) if hasattr(result, "__len__") else 0
            self.storage.record_quota_observation(
                dataset, slice_key, consumed, row_count
            )
        except QuotaPaused as exc:
            self.progress.fetch_paused(dataset, slice_key, exc)
            raise
        except Exception as exc:
            self.progress.fetch_failed(dataset, slice_key, exc)
            raise
        self.progress.fetch_completed(
            dataset, slice_key, rows=row_count, quota_bytes=consumed
        )
        return result, consumed

    def _sync_calendar(self, start: date, end: date) -> list[date]:
        spec = DATASET_SPECS["trading_calendar"]
        started = monotonic()
        LOGGER.info("dataset_started dataset=%s range=%s..%s", spec.name, start, end)
        trading_dates, consumed = self._fetch(
            spec.name, f"{start}:{end}", lambda: self.client.trading_dates(start, end)
        )
        trading_set = set(trading_dates)
        for year in range(start.year, end.year + 1):
            part_start = max(start, date(year, 1, 1))
            part_end = min(end, date(year, 12, 31))
            values = pd.date_range(part_start, part_end, freq="D").date
            frame = pd.DataFrame(
                {
                    "calendar_date": values,
                    "is_trading_day": [
                        1 if value in trading_set else 0 for value in values
                    ],
                }
            )
            frame = conform(
                add_metadata(frame, "get_trading_dates", self.run_id),
                [
                    "calendar_date",
                    "is_trading_day",
                    "_source",
                    "_api_name",
                    "_batch_id",
                    "_ingest_time",
                    "_record_hash",
                ],
            )
            result = self.storage.publish_partition(
                spec,
                str(year),
                frame,
                replace_range=("calendar_date", part_start, part_end),
            )
            self.state.coverage_event(
                spec,
                f"{year}",
                "complete",
                range_start=str(part_start),
                range_end=str(part_end),
                partition_value=str(year),
                row_count=result.row_count,
                content_hash=result.content_hash,
                quota_bytes_used=consumed,
            )
        LOGGER.info(
            "dataset_complete dataset=%s calendar_days=%d trading_days=%d "
            "quota_bytes=%d elapsed_seconds=%.1f",
            spec.name,
            (end - start).days + 1,
            len(trading_dates),
            consumed,
            monotonic() - started,
        )
        return trading_dates

    def _date_bounds(
        self,
        mode: str,
        trading_dates: list[date],
        start: date | None,
        end: date | None,
        dataset: str,
        prefix: str,
    ) -> tuple[date, date] | None:
        if not trading_dates:
            return None
        upper = min(end or trading_dates[-1], trading_dates[-1])
        if start:
            lower = start
        elif mode in {"bootstrap", "backfill"}:
            lower = self._dataset_history_start(dataset)
        else:
            last = self.state.latest_completed_end(dataset, prefix)
            rescan_days = DATASET_SPECS[dataset].mutable_days
            lower = incremental_start(last, trading_dates[0], rescan_days=rescan_days)
        return (lower, upper) if lower <= upper else None

    def _sync_index_daily(
        self, mode: str, trading_dates: list[date], start: date | None, end: date | None
    ) -> None:
        spec = DATASET_SPECS["index_daily"]
        dataset_started = monotonic()
        LOGGER.info(
            "dataset_started dataset=%s indexes=%d mode=%s",
            spec.name,
            len(self.settings.indexes),
            mode,
        )
        complete = self.state.completed_slice_ranges(spec.name)
        for index_id in self.settings.indexes:
            bounds = self._date_bounds(
                mode, trading_dates, start, end, spec.name, f"{index_id}:"
            )
            if not bounds:
                continue
            slices = list(
                month_slices(*bounds, prefix=f"{index_id}:")
                if mode in {"bootstrap", "backfill"}
                else daily_slices(
                    (
                        value
                        for value in trading_dates
                        if bounds[0] <= value <= bounds[1]
                    ),
                    prefix=f"{index_id}:",
                )
            )
            pending = [
                slice_
                for slice_ in slices
                if not (
                    mode == "bootstrap"
                    and self._completed_slice_covers(complete, slice_)
                )
            ]
            index_started = monotonic()
            total_rows = 0
            total_quota = 0
            LOGGER.info(
                "index_started dataset=%s index=%s range=%s..%s slices=%d skipped=%d",
                spec.name,
                index_id,
                bounds[0],
                bounds[1],
                len(pending),
                len(slices) - len(pending),
            )
            for position, slice_ in enumerate(pending, start=1):
                raw, consumed = self._fetch(
                    spec.name,
                    slice_.slice_key,
                    lambda i=index_id, s=slice_: self.client.index_daily(
                        i, s.start, s.end
                    ),
                )
                frame = index_daily_frame(raw, index_id, self.run_id)
                partition = f"({quote_string(index_id)}, {slice_.start:%Y%m})"
                result = self.storage.publish_partition(
                    spec,
                    partition,
                    frame,
                    replace_range=("trading_date", slice_.start, slice_.end),
                )
                self.state.coverage_event(
                    spec,
                    slice_.slice_key,
                    "complete",
                    range_start=str(slice_.start),
                    range_end=str(slice_.end),
                    partition_value=partition,
                    row_count=result.row_count,
                    content_hash=result.content_hash,
                    quota_bytes_used=consumed,
                    mutable_until=slice_.end + timedelta(days=spec.mutable_days),
                )
                total_rows += result.row_count
                total_quota += consumed
                if position == 1 or position % 50 == 0 or position == len(pending):
                    LOGGER.info(
                        "index_progress dataset=%s index=%s completed=%d/%d "
                        "slice=%s rows=%d elapsed_seconds=%.1f",
                        spec.name,
                        index_id,
                        position,
                        len(pending),
                        slice_.slice_key,
                        total_rows,
                        monotonic() - index_started,
                    )
            LOGGER.info(
                "index_complete dataset=%s index=%s slices=%d rows=%d "
                "quota_bytes=%d elapsed_seconds=%.1f",
                spec.name,
                index_id,
                len(pending),
                total_rows,
                total_quota,
                monotonic() - index_started,
            )
        LOGGER.info(
            "dataset_complete dataset=%s elapsed_seconds=%.1f",
            spec.name,
            monotonic() - dataset_started,
        )

    def _sync_index_components(
        self, mode: str, trading_dates: list[date], start: date | None, end: date | None
    ) -> None:
        spec = DATASET_SPECS["index_components"]
        dataset_started = monotonic()
        LOGGER.info(
            "dataset_started dataset=%s indexes=%d mode=%s",
            spec.name,
            len(self.settings.indexes),
            mode,
        )
        complete = self.state.completed_slice_ranges(spec.name)
        for index_id in self.settings.indexes:
            bounds = self._date_bounds(
                mode, trading_dates, start, end, spec.name, f"{index_id}:"
            )
            if not bounds:
                continue
            slices = list(
                month_slices(*bounds, prefix=f"{index_id}:")
                if mode in {"bootstrap", "backfill"}
                else daily_slices(
                    (
                        value
                        for value in trading_dates
                        if bounds[0] <= value <= bounds[1]
                    ),
                    prefix=f"{index_id}:",
                )
            )
            pending = [
                slice_
                for slice_ in slices
                if not (
                    mode == "bootstrap"
                    and self._completed_slice_covers(complete, slice_)
                )
            ]
            index_started = monotonic()
            total_rows = 0
            total_quota = 0
            LOGGER.info(
                "index_started dataset=%s index=%s range=%s..%s slices=%d skipped=%d",
                spec.name,
                index_id,
                bounds[0],
                bounds[1],
                len(pending),
                len(slices) - len(pending),
            )
            for position, slice_ in enumerate(pending, start=1):
                raw, consumed = self._fetch(
                    spec.name,
                    slice_.slice_key,
                    lambda i=index_id, s=slice_: self.client.index_components(
                        i, s.start, s.end
                    ),
                )
                frame = index_components_frame(raw, index_id, self.run_id, slice_.start)
                partition = f"({quote_string(index_id)}, {slice_.start:%Y%m})"
                result = self.storage.publish_partition(
                    spec,
                    partition,
                    frame,
                    replace_range=("trading_date", slice_.start, slice_.end),
                )
                self.state.coverage_event(
                    spec,
                    slice_.slice_key,
                    "complete",
                    range_start=str(slice_.start),
                    range_end=str(slice_.end),
                    partition_value=partition,
                    row_count=result.row_count,
                    content_hash=result.content_hash,
                    quota_bytes_used=consumed,
                    mutable_until=slice_.end + timedelta(days=spec.mutable_days),
                )
                total_rows += result.row_count
                total_quota += consumed
                if position == 1 or position % 50 == 0 or position == len(pending):
                    LOGGER.info(
                        "index_progress dataset=%s index=%s completed=%d/%d "
                        "slice=%s rows=%d elapsed_seconds=%.1f",
                        spec.name,
                        index_id,
                        position,
                        len(pending),
                        slice_.slice_key,
                        total_rows,
                        monotonic() - index_started,
                    )
            LOGGER.info(
                "index_complete dataset=%s index=%s slices=%d rows=%d "
                "quota_bytes=%d elapsed_seconds=%.1f",
                spec.name,
                index_id,
                len(pending),
                total_rows,
                total_quota,
                monotonic() - index_started,
            )
        LOGGER.info(
            "dataset_complete dataset=%s elapsed_seconds=%.1f",
            spec.name,
            monotonic() - dataset_started,
        )

    def _sync_index_weights(
        self, mode: str, trading_dates: list[date], start: date | None, end: date | None
    ) -> None:
        spec = DATASET_SPECS["index_weights"]
        dataset_started = monotonic()
        LOGGER.info(
            "dataset_started dataset=%s indexes=%d mode=%s",
            spec.name,
            len(self.settings.indexes),
            mode,
        )
        complete = self.state.completed_slice_ranges(spec.name)
        for index_id in self.settings.indexes:
            bounds = self._date_bounds(
                mode, trading_dates, start, end, spec.name, f"{index_id}:"
            )
            if not bounds:
                continue
            eligible = [
                value for value in trading_dates if bounds[0] <= value <= bounds[1]
            ]
            # RQData documents index weights as monthly data. Only closed
            # calendar months get a canonical snapshot, avoiding a new copy on
            # every trading day of the current month.
            snapshots = [
                value
                for value in month_end_trading_dates(eligible)
                if (value.year, value.month) < (bounds[1].year, bounds[1].month)
                or bounds[1].day
                == calendar.monthrange(bounds[1].year, bounds[1].month)[1]
            ]
            slices = list(daily_slices(snapshots, prefix=f"{index_id}:"))
            pending = [
                slice_
                for slice_ in slices
                if not (
                    mode == "bootstrap"
                    and self._completed_slice_covers(complete, slice_)
                )
            ]
            index_started = monotonic()
            total_rows = 0
            total_quota = 0
            LOGGER.info(
                "index_started dataset=%s index=%s range=%s..%s slices=%d skipped=%d",
                spec.name,
                index_id,
                bounds[0],
                bounds[1],
                len(pending),
                len(slices) - len(pending),
            )
            for position, slice_ in enumerate(pending, start=1):
                raw, consumed = self._fetch(
                    spec.name,
                    slice_.slice_key,
                    lambda i=index_id, d=slice_.start: self.client.index_weights(i, d),
                )
                frame = index_weights_frame(raw, index_id, self.run_id, slice_.start)
                partition = f"({quote_string(index_id)}, {slice_.start:%Y%m})"
                result = self.storage.publish_partition(
                    spec,
                    partition,
                    frame,
                    replace_keys=("index_id", "snapshot_date"),
                    replace_values=(index_id, slice_.start),
                )
                self.state.coverage_event(
                    spec,
                    slice_.slice_key,
                    "complete",
                    range_start=str(slice_.start),
                    range_end=str(slice_.end),
                    partition_value=partition,
                    row_count=result.row_count,
                    content_hash=result.content_hash,
                    quota_bytes_used=consumed,
                    mutable_until=slice_.end + timedelta(days=spec.mutable_days),
                )
                total_rows += result.row_count
                total_quota += consumed
                if position == 1 or position % 50 == 0 or position == len(pending):
                    LOGGER.info(
                        "index_progress dataset=%s index=%s completed=%d/%d "
                        "slice=%s rows=%d elapsed_seconds=%.1f",
                        spec.name,
                        index_id,
                        position,
                        len(pending),
                        slice_.slice_key,
                        total_rows,
                        monotonic() - index_started,
                    )
            LOGGER.info(
                "index_complete dataset=%s index=%s slices=%d rows=%d "
                "quota_bytes=%d elapsed_seconds=%.1f",
                spec.name,
                index_id,
                len(pending),
                total_rows,
                total_quota,
                monotonic() - index_started,
            )
        LOGGER.info(
            "dataset_complete dataset=%s elapsed_seconds=%.1f",
            spec.name,
            monotonic() - dataset_started,
        )

    def _sync_index_weights_ex(
        self, mode: str, trading_dates: list[date], start: date | None, end: date | None
    ) -> None:
        spec = DATASET_SPECS["index_weights_ex"]
        index_ids = INDEX_WEIGHTS_EX_INDEXES
        dataset_started = monotonic()
        LOGGER.info(
            "dataset_started dataset=%s indexes=%d mode=%s",
            spec.name,
            len(index_ids),
            mode,
        )
        complete = self.state.completed_slice_ranges(spec.name)
        for index_id in index_ids:
            bounds = self._date_bounds(
                mode, trading_dates, start, end, spec.name, f"{index_id}:"
            )
            if not bounds:
                continue
            slices = list(
                month_slices(*bounds, prefix=f"{index_id}:")
                if mode in {"bootstrap", "backfill"}
                else daily_slices(
                    (
                        value
                        for value in trading_dates
                        if bounds[0] <= value <= bounds[1]
                    ),
                    prefix=f"{index_id}:",
                )
            )
            pending = [
                slice_
                for slice_ in slices
                if not (
                    mode == "bootstrap"
                    and self._completed_slice_covers(complete, slice_)
                )
            ]
            index_started = monotonic()
            total_rows = 0
            total_quota = 0
            LOGGER.info(
                "index_started dataset=%s index=%s range=%s..%s slices=%d skipped=%d",
                spec.name,
                index_id,
                bounds[0],
                bounds[1],
                len(pending),
                len(slices) - len(pending),
            )
            for position, slice_ in enumerate(pending, start=1):
                raw, consumed = self._fetch(
                    spec.name,
                    slice_.slice_key,
                    lambda i=index_id, s=slice_: self.client.index_weights_ex(
                        i, s.start, s.end
                    ),
                )
                frame = index_weights_ex_frame(raw, index_id, self.run_id)
                partition = f"({quote_string(index_id)}, {slice_.start:%Y%m})"
                result = self.storage.publish_partition(
                    spec,
                    partition,
                    frame,
                    replace_range=("trading_date", slice_.start, slice_.end),
                )
                self.state.coverage_event(
                    spec,
                    slice_.slice_key,
                    "complete",
                    range_start=str(slice_.start),
                    range_end=str(slice_.end),
                    partition_value=partition,
                    row_count=result.row_count,
                    content_hash=result.content_hash,
                    quota_bytes_used=consumed,
                    mutable_until=slice_.end + timedelta(days=spec.mutable_days),
                )
                total_rows += result.row_count
                total_quota += consumed
                if position == 1 or position % 25 == 0 or position == len(pending):
                    LOGGER.info(
                        "index_progress dataset=%s index=%s completed=%d/%d "
                        "slice=%s rows=%d elapsed_seconds=%.1f",
                        spec.name,
                        index_id,
                        position,
                        len(pending),
                        slice_.slice_key,
                        total_rows,
                        monotonic() - index_started,
                    )
            LOGGER.info(
                "index_complete dataset=%s index=%s slices=%d rows=%d "
                "quota_bytes=%d elapsed_seconds=%.1f",
                spec.name,
                index_id,
                len(pending),
                total_rows,
                total_quota,
                monotonic() - index_started,
            )
        LOGGER.info(
            "dataset_complete dataset=%s elapsed_seconds=%.1f",
            spec.name,
            monotonic() - dataset_started,
        )

    def _sync_concept_catalog(
        self, mode: str, start: date | None, end: date | None
    ) -> None:
        spec = DATASET_SPECS["concept_catalog"]
        lower = start or self._dataset_history_start(spec.name)
        upper = min(end or self.today, self.today)
        complete = self.state.completed_slice_ranges(spec.name)
        years = list(range(lower.year, upper.year + 1))
        pending_years = [
            year
            for year in years
            if not (
                mode == "bootstrap"
                and self._completed_slice_covers(
                    complete,
                    DateSlice(
                        max(lower, date(year, 1, 1)),
                        min(upper, date(year, 12, 31)),
                        str(year),
                    ),
                )
            )
        ]
        if not pending_years:
            LOGGER.info("dataset_complete dataset=%s reason=all_slices_complete", spec.name)
            return
        fetch_start = max(lower, date(min(pending_years), 1, 1))
        fetch_end = min(upper, date(max(pending_years), 12, 31))
        raw, consumed = self._fetch(
            spec.name,
            f"{fetch_start}:{fetch_end}",
            lambda: self.client.concept_catalog(fetch_start, fetch_end),
        )
        frame = concept_catalog_frame(raw, self.run_id)
        for year in pending_years:
            part_start = max(lower, date(year, 1, 1))
            part_end = min(upper, date(year, 12, 31))
            part = frame[
                frame["inclusion_date"].map(
                    lambda value, y=year: bool(value) and value.year == y
                )
            ].copy()
            result = self.storage.publish_partition(
                spec,
                str(year),
                part,
                replace_range=("inclusion_date", part_start, part_end),
            )
            self.state.coverage_event(
                spec,
                str(year),
                "complete",
                range_start=str(part_start),
                range_end=str(part_end),
                partition_value=str(year),
                row_count=result.row_count,
                content_hash=result.content_hash,
                quota_bytes_used=consumed // max(1, len(pending_years)),
            )
        LOGGER.info(
            "dataset_complete dataset=%s concepts=%d years=%d quota_bytes=%d",
            spec.name,
            len(frame),
            len(pending_years),
            consumed,
        )

    def _sync_concept_members(
        self, mode: str, start: date | None, end: date | None
    ) -> None:
        spec = DATASET_SPECS["concept_members"]
        lower = start or self._dataset_history_start(spec.name)
        upper = min(end or self.today, self.today)
        catalog = self.storage.client.query_df(
            f"SELECT DISTINCT concept_name FROM {self.storage.db}.`ricequant_concept_catalog` "
            f"WHERE inclusion_date <= toDate({quote_string(str(upper))}) ORDER BY concept_name"
        )
        concepts = catalog["concept_name"].astype(str).tolist() if not catalog.empty else []
        frames: list[pd.DataFrame] = []
        total_quota = 0
        batches = list(self._batches(concepts, 100))
        for position, batch in enumerate(batches, start=1):
            raw, consumed = self._fetch(
                spec.name,
                f"{lower}:{upper}:{position}",
                lambda values=batch: self.client.concept_members(values, lower, upper),
            )
            frames.append(concept_member_frame(raw, self.run_id))
            total_quota += consumed
            LOGGER.info(
                "concept_progress dataset=%s batch=%d/%d concepts=%d quota_bytes=%d",
                spec.name,
                position,
                len(batches),
                min(position * 100, len(concepts)),
                total_quota,
            )
        frame = (
            pd.concat(frames, ignore_index=True)
            if frames
            else concept_member_frame(pd.DataFrame(), self.run_id)
        )
        frame = frame.drop_duplicates(list(spec.primary_key))
        for year in range(lower.year, upper.year + 1):
            part_start = max(lower, date(year, 1, 1))
            part_end = min(upper, date(year, 12, 31))
            part = frame[
                frame["inclusion_date"].map(
                    lambda value, y=year: bool(value) and value.year == y
                )
            ].copy()
            result = self.storage.publish_partition(
                spec,
                str(year),
                part,
                replace_range=("inclusion_date", part_start, part_end),
            )
            self.state.coverage_event(
                spec,
                str(year),
                "complete",
                range_start=str(part_start),
                range_end=str(part_end),
                partition_value=str(year),
                row_count=result.row_count,
                content_hash=result.content_hash,
                quota_bytes_used=total_quota
                // max(1, upper.year - lower.year + 1),
            )
        LOGGER.info(
            "dataset_complete dataset=%s concepts=%d memberships=%d quota_bytes=%d",
            spec.name,
            len(concepts),
            len(frame),
            total_quota,
        )

    def _sync_concept_snapshot(
        self,
        mode: str,
        trading_dates: list[date],
        start: date | None,
        end: date | None,
    ) -> None:
        if not trading_dates:
            return
        spec = DATASET_SPECS["concept_snapshot"]
        if start:
            snapshot_dates = [
                value
                for value in trading_dates
                if start <= value <= min(end or trading_dates[-1], trading_dates[-1])
            ]
        else:
            upper = min(end or trading_dates[-1], trading_dates[-1])
            lower = upper - timedelta(
                days=self.settings.classification_lookback_calendar_days - 1
            )
            snapshot_dates = [value for value in trading_dates if lower <= value <= upper]
        observation_date = datetime.now(ZoneInfo("Asia/Shanghai")).date()
        for snapshot_date in snapshot_dates:
            slice_key = f"{observation_date}:{snapshot_date}"
            latest = self.state.latest(spec.name, slice_key)
            if latest and latest.status == "complete" and mode != "backfill":
                continue
            concepts, catalog_quota = self._fetch(
                spec.name,
                f"{snapshot_date}:catalog",
                lambda value=snapshot_date: self.client.concept_names(value),
            )
            frames: list[pd.DataFrame] = []
            total_quota = catalog_quota
            concepts = sorted({str(value) for value in concepts})
            for position, concept_name in enumerate(concepts, start=1):
                members, consumed = self._fetch(
                    spec.name,
                    f"{snapshot_date}:{concept_name}",
                    lambda name=concept_name, value=snapshot_date: self.client.concept_snapshot(
                        name, value
                    ),
                )
                frames.append(
                    concept_snapshot_frame(
                        members,
                        concept_name,
                        snapshot_date,
                        observation_date,
                        datetime.now(ZoneInfo("Asia/Shanghai")),
                        self.run_id,
                    )
                )
                total_quota += consumed
                if position == 1 or position % 100 == 0 or position == len(concepts):
                    LOGGER.info(
                        "snapshot_progress dataset=%s date=%s concepts=%d/%d rows=%d quota_bytes=%d",
                        spec.name,
                        snapshot_date,
                        position,
                        len(concepts),
                        sum(len(value) for value in frames),
                        total_quota,
                    )
            frame = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
            if not frame.empty:
                # A snapshot is published atomically, so its PIT availability time
                # must also be atomic.  Per-request timestamps would let downstream
                # PIT joins observe a partially assembled classification snapshot.
                frame["observed_at"] = datetime.now(ZoneInfo("Asia/Shanghai"))
                frame = frame.drop_duplicates(list(spec.primary_key))
            partition = (
                f"tuple(toDate({quote_string(str(observation_date))}), "
                f"toDate({quote_string(str(snapshot_date))}))"
            )
            result = self.storage.publish_partition(spec, partition, frame)
            self.state.coverage_event(
                spec,
                slice_key,
                "complete",
                range_start=slice_key,
                range_end=slice_key,
                partition_value=partition,
                row_count=result.row_count,
                content_hash=result.content_hash,
                quota_bytes_used=total_quota,
            )

    def _sync_industry_mapping(
        self, trading_dates: list[date], end: date | None
    ) -> None:
        if not trading_dates:
            return
        spec = DATASET_SPECS["industry_mapping"]
        snapshot_date = min(end or trading_dates[-1], trading_dates[-1])
        slice_key = str(snapshot_date)
        latest = self.state.latest(spec.name, slice_key)
        if latest and latest.status == "complete":
            return
        raw, consumed = self._fetch(
            spec.name,
            f"citics_2019:{snapshot_date}",
            lambda: self.client.industry_mapping(snapshot_date),
        )
        frame = industry_mapping_frame(
            raw, snapshot_date, "citics_2019", self.run_id
        )
        result = self.storage.publish_partition(
            spec, quote_string(slice_key), frame
        )
        self.state.coverage_event(
            spec,
            slice_key,
            "complete",
            range_start=slice_key,
            range_end=slice_key,
            partition_value=quote_string(slice_key),
            row_count=result.row_count,
            content_hash=result.content_hash,
            quota_bytes_used=consumed,
        )

    def _sync_industry_members(
        self, mode: str, start: date | None, end: date | None
    ) -> None:
        spec = DATASET_SPECS["industry_members"]
        lower = start or date(2019, 1, 1)
        upper = min(end or self.today, self.today)
        mapping = self.storage.client.query_df(
            f"SELECT * FROM {self.storage.db}.`ricequant_industry_mapping` "
            "WHERE snapshot_date = (SELECT max(snapshot_date) FROM "
            f"{self.storage.db}.`ricequant_industry_mapping`)"
        )
        definitions: list[tuple[int, str, str]] = []
        for level, prefix in ((1, "first"), (2, "second"), (3, "third")):
            code_column = f"{prefix}_industry_code"
            name_column = f"{prefix}_industry_name"
            if code_column in mapping:
                values = mapping[[code_column, name_column]].drop_duplicates()
                definitions.extend(
                    (level, str(row[code_column]), str(row[name_column]))
                    for _, row in values.iterrows()
                    if str(row[code_column])
                )
        frames: list[pd.DataFrame] = []
        total_quota = 0
        for position, (level, code, name) in enumerate(definitions, start=1):
            raw, consumed = self._fetch(
                spec.name,
                f"citics_2019:{level}:{code}",
                lambda c=code, value=level: self.client.industry_changes(c, value),
            )
            frames.append(
                industry_member_frame(
                    raw, "citics_2019", level, code, name, self.run_id
                )
            )
            total_quota += consumed
            if position == 1 or position % 50 == 0 or position == len(definitions):
                LOGGER.info(
                    "industry_progress dataset=%s industries=%d/%d quota_bytes=%d",
                    spec.name,
                    position,
                    len(definitions),
                    total_quota,
                )
        frame = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        if not frame.empty:
            frame = frame.drop_duplicates(list(spec.primary_key))
        for year in range(lower.year, upper.year + 1):
            part_start = max(lower, date(year, 1, 1))
            part_end = min(upper, date(year, 12, 31))
            part = frame[
                frame["start_date"].map(
                    lambda value, y=year: bool(value) and value.year == y
                )
            ].copy() if not frame.empty else frame.copy()
            result = self.storage.publish_partition(
                spec,
                str(year),
                part,
                replace_range=("start_date", part_start, part_end),
            )
            self.state.coverage_event(
                spec,
                str(year),
                "complete",
                range_start=str(part_start),
                range_end=str(part_end),
                partition_value=str(year),
                row_count=result.row_count,
                content_hash=result.content_hash,
                quota_bytes_used=total_quota
                // max(1, upper.year - lower.year + 1),
            )

    def _sync_industry_snapshot(
        self,
        mode: str,
        trading_dates: list[date],
        start: date | None,
        end: date | None,
    ) -> None:
        if not trading_dates:
            return
        spec = DATASET_SPECS["industry_snapshot"]
        if start:
            snapshot_dates = [
                value
                for value in trading_dates
                if start <= value <= min(end or trading_dates[-1], trading_dates[-1])
            ]
        else:
            upper = min(end or trading_dates[-1], trading_dates[-1])
            lower = upper - timedelta(
                days=self.settings.classification_lookback_calendar_days - 1
            )
            snapshot_dates = [value for value in trading_dates if lower <= value <= upper]
        observation_date = datetime.now(ZoneInfo("Asia/Shanghai")).date()
        for snapshot_date in snapshot_dates:
            slice_key = f"{observation_date}:{snapshot_date}"
            latest = self.state.latest(spec.name, slice_key)
            if latest and latest.status == "complete" and mode != "backfill":
                continue
            instruments = self._sync_instruments(snapshot_date)
            universe = self._active_order_book_ids(instruments, snapshot_date)
            frames: list[pd.DataFrame] = []
            total_quota = 0
            batches = list(self._batches(universe, self.settings.stock_daily_batch_size))
            for position, batch in enumerate(batches, start=1):
                raw, consumed = self._fetch(
                    spec.name,
                    f"citics_2019:{snapshot_date}:{position}",
                    lambda ids=batch: self.client.citics_industries(ids, snapshot_date),
                )
                frames.append(
                    citics_industry_snapshot_frame(
                        raw,
                        snapshot_date,
                        observation_date,
                        datetime.now(ZoneInfo("Asia/Shanghai")),
                        self.run_id,
                    )
                )
                total_quota += consumed
                for level in (1, 2, 3):
                    raw, consumed = self._fetch(
                        spec.name,
                        f"shenwan:{level}:{snapshot_date}:{position}",
                        lambda ids=batch, value=level: self.client.shenwan_industries(
                            ids, snapshot_date, value
                        ),
                    )
                    frames.append(
                        shenwan_industry_snapshot_frame(
                            raw,
                            snapshot_date,
                            observation_date,
                            datetime.now(ZoneInfo("Asia/Shanghai")),
                            level,
                            self.run_id,
                        )
                    )
                    total_quota += consumed
                LOGGER.info(
                    "snapshot_progress dataset=%s date=%s batches=%d/%d quota_bytes=%d",
                    spec.name,
                    snapshot_date,
                    position,
                    len(batches),
                    total_quota,
                )
            frame = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
            if not frame.empty:
                frame["observed_at"] = datetime.now(ZoneInfo("Asia/Shanghai"))
                frame = frame.drop_duplicates(list(spec.primary_key))
            partition = (
                f"tuple(toDate({quote_string(str(observation_date))}), "
                f"toDate({quote_string(str(snapshot_date))}))"
            )
            result = self.storage.publish_partition(spec, partition, frame)
            self.state.coverage_event(
                spec,
                slice_key,
                "complete",
                range_start=slice_key,
                range_end=slice_key,
                partition_value=partition,
                row_count=result.row_count,
                content_hash=result.content_hash,
                quota_bytes_used=total_quota,
            )

    def _sync_sector_snapshot(
        self, mode: str, trading_dates: list[date], end: date | None
    ) -> None:
        if not trading_dates:
            return
        spec = DATASET_SPECS["sector_snapshot"]
        latest_trading_date = trading_dates[-1]
        if end and end < latest_trading_date:
            raise ValueError(
                "RQData sector() has no historical date parameter; historical sector snapshots cannot be backfilled"
            )
        observation_date = datetime.now(ZoneInfo("Asia/Shanghai")).date()
        slice_key = str(observation_date)
        latest = self.state.latest(spec.name, slice_key)
        if latest and latest.status == "complete" and mode != "backfill":
            return
        frames: list[pd.DataFrame] = []
        total_quota = 0
        for code, name in SECTOR_NAMES.items():
            members, consumed = self._fetch(
                spec.name,
                f"{observation_date}:{code}",
                lambda value=code: self.client.sector_members(value),
            )
            frames.append(
                sector_snapshot_frame(
                    members,
                    code,
                    name,
                    observation_date,
                    datetime.now(ZoneInfo("Asia/Shanghai")),
                    self.run_id,
                )
            )
            total_quota += consumed
        frame = pd.concat(frames, ignore_index=True).drop_duplicates(
            list(spec.primary_key)
        )
        frame["observed_at"] = datetime.now(ZoneInfo("Asia/Shanghai"))
        result = self.storage.publish_partition(
            spec, quote_string(slice_key), frame
        )
        self.state.coverage_event(
            spec,
            slice_key,
            "complete",
            range_start=slice_key,
            range_end=slice_key,
            partition_value=quote_string(slice_key),
            row_count=result.row_count,
            content_hash=result.content_hash,
            quota_bytes_used=total_quota,
        )

    def _auction_start(self, mode: str, start: date | None, target: date) -> date:
        earliest = self._dataset_history_start("stock_open_auction")
        if start or mode != "incremental":
            return start or earliest
        progress = self.state.latest("stock_open_auction", "daily_progress")
        if progress is None:
            self._save_auction_progress(target, None)
            return target
        lower = max(earliest, date.fromisoformat(progress.cursor["scan_from"]))
        if target < lower:
            raise ValueError("open auction target precedes daily window; use explicit --start for replay")
        return lower

    def _save_auction_progress(self, lower: date, last: date | None) -> None:
        spec = DATASET_SPECS["stock_open_auction"]
        scan_from = incremental_start(last, lower, rescan_days=spec.mutable_days)
        self.state.coverage_event(
            spec, "daily_progress", "checkpoint",
            cursor={"scan_from": str(scan_from), "last_day": str(last) if last else None},
        )

    def _sync_stock_bars(
        self,
        dataset: str,
        mode: str,
        trading_dates: list[date],
        start: date | None,
        end: date | None,
    ) -> None:
        if dataset == "stock_capital_flow_minute":
            self._pending_data_gaps = sync_capital_flow(self, mode, trading_dates, start, end)
            return
        spec = DATASET_SPECS[dataset]
        auction = dataset == "stock_open_auction"
        if auction:
            if not trading_dates:
                return
            bounds = trading_dates[0], trading_dates[-1]
        else:
            bounds = self._date_bounds(mode, trading_dates, start, end, dataset, "")
        if not bounds:
            return
        slices = list(
            daily_slices(
                value for value in trading_dates if bounds[0] <= value <= bounds[1]
            )
        )
        if auction:
            batch_size = self.settings.stock_daily_batch_size
            fetch_bars = self.client.stock_open_auction
            transform_bars = stock_open_auction_frame
        elif dataset == "stock_daily":
            batch_size = self.settings.stock_daily_batch_size
            fetch_bars = self.client.stock_daily
            transform_bars = stock_daily_frame
        else:
            batch_size = self.settings.stock_minute_batch_size
            fetch_bars = self.client.stock_minute
            transform_bars = stock_minute_frame
        dataset_started = monotonic()
        skip_completed = mode == "bootstrap" or (
            (dataset == "stock_daily" or auction) and mode == "incremental" and start is None
        )
        LOGGER.info(
            "dataset_started dataset=%s mode=%s range=%s..%s trading_days=%d batch_size=%d",
            dataset,
            mode,
            bounds[0],
            bounds[1],
            len(slices),
            batch_size,
        )
        for day_position, slice_ in enumerate(slices, start=1):
            latest = self.state.latest(dataset, slice_.slice_key)
            if skip_completed and latest and latest.status == "complete":
                LOGGER.info(
                    "bar_day_skipped dataset=%s date=%s day=%d/%d reason=complete",
                    dataset,
                    slice_.start,
                    day_position,
                    len(slices),
                )
                continue
            day_started = monotonic()
            instruments = self._sync_instruments(slice_.start)
            if auction and "type" in instruments:
                instruments = instruments[instruments["type"] == "CS"]
            universe = self._active_order_book_ids(instruments, slice_.start)
            if auction:
                universe = [
                    code for code in universe
                    if code.endswith((".XSHG", ".XSHE")) and not code.startswith(("200", "900"))
                ]
                if not universe:
                    raise ValueError(f"empty open auction stock universe for {slice_.start}")
            stage, stage_existed = self.storage.prepare_daily_stage(
                spec, slice_.start
            )
            universe_cursor: dict[str, str | int] = {"universe_size": len(universe)}
            resume = stage_existed and latest is not None and latest.status != "complete"
            if auction:
                # A position cursor is valid only for the same dated stock universe.
                universe_hash = hashlib.sha256("\n".join(universe).encode()).hexdigest()
                universe_cursor["universe_hash"] = universe_hash
                resume = (
                    resume
                    and latest is not None
                    and latest.status in {"partial", "quota_paused"}
                    and latest.cursor.get("universe_hash") == universe_hash
                    and latest.cursor.get("universe_size") == len(universe)
                    and (latest.cursor.get("last_order_book_id") == "" or latest.cursor.get("last_order_book_id") in universe)
                )
                if stage_existed and not resume:
                    self.storage.discard_daily_stage(spec, slice_.start)
                    stage, _ = self.storage.prepare_daily_stage(spec, slice_.start)
                if not resume:
                    self.state.coverage_event(
                        spec, slice_.slice_key, "partial", range_start=str(slice_.start),
                        range_end=str(slice_.end), partition_value=str(slice_.start),
                        cursor={**universe_cursor, "last_order_book_id": ""},
                    )
            last_id = (
                str(latest.cursor.get("last_order_book_id", ""))
                if resume and latest is not None
                else ""
            )
            pending = [value for value in universe if value > last_id]
            batches = list(self._batches(pending, batch_size))
            processed_total = len(universe) - len(pending)
            downloaded_rows = (
                latest.row_count if auction and resume and latest is not None else 0
            )
            quota_bytes = 0
            LOGGER.info(
                "bar_day_started dataset=%s date=%s day=%d/%d universe=%d resumed=%d pending=%d batches=%d",
                dataset,
                slice_.start,
                day_position,
                len(slices),
                len(universe),
                processed_total,
                len(pending),
                len(batches),
            )
            for batch_position, order_book_ids in enumerate(batches, start=1):
                try:
                    raw, consumed = self._fetch(
                        dataset,
                        f"{slice_.slice_key}:{order_book_ids[0]}-{order_book_ids[-1]}",
                        lambda ids=order_book_ids, d=slice_.start: fetch_bars(ids, d),
                    )
                except QuotaPaused:
                    self.state.coverage_event(
                        spec,
                        slice_.slice_key,
                        "quota_paused",
                        range_start=str(slice_.start),
                        range_end=str(slice_.end),
                        partition_value=str(slice_.start),
                        cursor={**universe_cursor, "last_order_book_id": last_id},
                        row_count=downloaded_rows,
                        message="resume the same trading day on the next quota day",
                    )
                    LOGGER.warning(
                        "bar_day_quota_paused dataset=%s date=%s processed=%d/%d last=%s rows=%d elapsed_seconds=%.1f",
                        dataset,
                        slice_.start,
                        processed_total,
                        len(universe),
                        last_id or "none",
                        downloaded_rows,
                        monotonic() - day_started,
                    )
                    raise
                frame = transform_bars(raw, slice_.start, self.run_id)
                self.storage.replace_daily_stage_batch(
                    spec, stage, order_book_ids, frame
                )
                if auction and len(frame) < len(order_book_ids):
                    LOGGER.warning(
                        "open_auction_missing date=%s requested=%d returned=%d missing=%d",
                        slice_.start, len(order_book_ids), len(frame), len(order_book_ids) - len(frame),
                    )
                last_id = order_book_ids[-1]
                processed_total += len(order_book_ids)
                downloaded_rows += len(frame)
                quota_bytes += consumed
                self.state.coverage_event(
                    spec,
                    slice_.slice_key,
                    "partial",
                    range_start=str(slice_.start),
                    range_end=str(slice_.end),
                    partition_value=str(slice_.start),
                    cursor={**universe_cursor, "last_order_book_id": last_id},
                    row_count=downloaded_rows,
                )
                if (
                    batch_position == 1
                    or batch_position % 5 == 0
                    or batch_position == len(batches)
                ):
                    LOGGER.info(
                        "bar_day_progress dataset=%s date=%s batch=%d/%d processed=%d/%d percent=%.1f last=%s rows=%d quota_bytes=%d elapsed_seconds=%.1f",
                        dataset,
                        slice_.start,
                        batch_position,
                        len(batches),
                        processed_total,
                        len(universe),
                        100.0 * processed_total / max(1, len(universe)),
                        last_id,
                        downloaded_rows,
                        quota_bytes,
                        monotonic() - day_started,
                    )
            result = self.storage.publish_daily_stage(
                spec, stage, slice_.start, **({"expected_rows": downloaded_rows} if auction else {})
            )
            self.state.coverage_event(
                spec,
                slice_.slice_key,
                "complete",
                range_start=str(slice_.start),
                range_end=str(slice_.end),
                partition_value=str(slice_.start),
                cursor={**universe_cursor, "last_order_book_id": last_id},
                row_count=result.row_count,
                content_hash=result.content_hash,
                quota_bytes_used=quota_bytes,
                mutable_until=slice_.end + timedelta(days=spec.mutable_days),
            )
            LOGGER.info(
                "bar_day_complete dataset=%s date=%s day=%d/%d rows=%d quota_bytes=%d elapsed_seconds=%.1f",
                dataset,
                slice_.start,
                day_position,
                len(slices),
                result.row_count,
                quota_bytes,
                monotonic() - day_started,
            )
        LOGGER.info(
            "dataset_complete dataset=%s trading_days=%d elapsed_seconds=%.1f",
            dataset,
            len(slices),
            monotonic() - dataset_started,
        )

    def _known_order_book_ids(self, snapshot_date: date) -> list[str]:
        if self.requested_order_book_ids:
            return list(self.requested_order_book_ids)
        latest = self._sync_instruments(snapshot_date)
        identifiers = set(self._active_order_book_ids(latest, snapshot_date))
        historical = self.storage.client.query_df(
            f"SELECT DISTINCT order_book_id FROM {self.storage.db}.`ricequant_instrument`"
        )
        if not historical.empty:
            identifiers.update(historical["order_book_id"].dropna().astype(str))
        return sorted(identifiers)

    def _sync_stock_connect_holdings(
        self,
        mode: str,
        trading_dates: list[date],
        start: date | None,
        end: date | None,
    ) -> None:
        spec = DATASET_SPECS["stock_connect_holding_details"]
        bounds = self._date_bounds(mode, trading_dates, start, end, spec.name, "")
        if not bounds:
            return
        slices = list(
            daily_slices(
                value for value in trading_dates if bounds[0] <= value <= bounds[1]
            )
        )
        completed = self.state.completed_slice_ranges(spec.name)
        dataset_started = monotonic()
        LOGGER.info(
            "dataset_started dataset=%s mode=%s range=%s..%s trading_days=%d batch_size=%d",
            spec.name,
            mode,
            bounds[0],
            bounds[1],
            len(slices),
            self.settings.stock_connect_holding_batch_size,
        )
        for day_position, slice_ in enumerate(slices, start=1):
            if mode == "bootstrap" and self._completed_slice_covers(
                completed, slice_
            ):
                LOGGER.info(
                    "holding_day_skipped dataset=%s date=%s reason=complete",
                    spec.name,
                    slice_.start,
                )
                continue
            latest = self.state.latest(spec.name, slice_.slice_key)
            instruments = self._sync_instruments(slice_.start)
            universe = self._active_order_book_ids(instruments, slice_.start)
            stage, stage_existed = self.storage.prepare_daily_stage(
                spec, slice_.start
            )
            last_id = (
                str((latest.cursor if latest else {}).get("last_order_book_id", ""))
                if stage_existed and latest and latest.status != "complete"
                else ""
            )
            pending = [value for value in universe if value > last_id]
            batches = list(
                self._batches(
                    pending, self.settings.stock_connect_holding_batch_size
                )
            )
            processed_total = len(universe) - len(pending)
            day_started = monotonic()
            rows = 0
            quota_bytes = 0
            LOGGER.info(
                "holding_day_started dataset=%s date=%s day=%d/%d universe=%d resumed=%d batches=%d",
                spec.name,
                slice_.start,
                day_position,
                len(slices),
                len(universe),
                len(universe) - len(pending),
                len(batches),
            )
            for batch_position, order_book_ids in enumerate(batches, start=1):
                try:
                    raw, consumed = self._fetch(
                        spec.name,
                        f"{slice_.slice_key}:{order_book_ids[0]}-{order_book_ids[-1]}",
                        lambda ids=order_book_ids, d=slice_.start: self.client.stock_connect_holding_details(
                            ids, d, d
                        ),
                    )
                except QuotaPaused:
                    self.state.coverage_event(
                        spec,
                        slice_.slice_key,
                        "quota_paused",
                        range_start=str(slice_.start),
                        range_end=str(slice_.end),
                        partition_value=str(slice_.start),
                        cursor={
                            "last_order_book_id": last_id,
                            "universe_size": len(universe),
                        },
                        message="resume the same holding day on the next quota day",
                    )
                    raise
                frame = stock_connect_holding_frame(
                    raw, slice_.start, self.run_id
                )
                self.storage.replace_daily_stage_batch(
                    spec, stage, order_book_ids, frame
                )
                last_id = order_book_ids[-1]
                processed_total += len(order_book_ids)
                rows += len(frame)
                quota_bytes += consumed
                self.state.coverage_event(
                    spec,
                    slice_.slice_key,
                    "partial",
                    range_start=str(slice_.start),
                    range_end=str(slice_.end),
                    partition_value=str(slice_.start),
                    cursor={
                        "last_order_book_id": last_id,
                        "universe_size": len(universe),
                    },
                )
                if (
                    batch_position == 1
                    or batch_position % 5 == 0
                    or batch_position == len(batches)
                ):
                    LOGGER.info(
                        "holding_day_progress dataset=%s date=%s batch=%d/%d processed=%d/%d rows=%d quota_bytes=%d",
                        spec.name,
                        slice_.start,
                        batch_position,
                        len(batches),
                        processed_total,
                        len(universe),
                        rows,
                        quota_bytes,
                    )
            result = self.storage.publish_daily_stage(
                spec, stage, slice_.start, allow_empty=True
            )
            self.state.coverage_event(
                spec,
                slice_.slice_key,
                "complete",
                range_start=str(slice_.start),
                range_end=str(slice_.end),
                partition_value=str(slice_.start),
                cursor={
                    "last_order_book_id": last_id,
                    "universe_size": len(universe),
                },
                row_count=result.row_count,
                content_hash=result.content_hash,
                quota_bytes_used=quota_bytes,
                mutable_until=slice_.end + timedelta(days=spec.mutable_days),
            )
            LOGGER.info(
                "holding_day_complete dataset=%s date=%s rows=%d quota_bytes=%d elapsed_seconds=%.1f",
                spec.name,
                slice_.start,
                result.row_count,
                quota_bytes,
                monotonic() - day_started,
            )
        LOGGER.info(
            "dataset_complete dataset=%s trading_days=%d elapsed_seconds=%.1f",
            spec.name,
            len(slices),
            monotonic() - dataset_started,
        )

    def _sync_fund_holdings(
        self, mode: str, start: date | None, end: date | None
    ) -> None:
        spec = DATASET_SPECS["fund_holdings"]
        requested_upper = min(end or self.today, self.today)
        # The final table is partitioned by report month. A historical request
        # ending mid-month must therefore refresh the rest of that month too;
        # publishing a partial stage would delete authoritative later reports.
        requested_month_end = date(
            requested_upper.year,
            requested_upper.month,
            calendar.monthrange(requested_upper.year, requested_upper.month)[1],
        )
        upper = min(requested_month_end, self.today)
        if start:
            lower = start
        elif mode in {"bootstrap", "backfill"}:
            lower = self._dataset_history_start(spec.name)
        else:
            last = self.state.latest_completed_end(spec.name)
            lower = incremental_start(
                last,
                self._dataset_history_start(spec.name),
                rescan_days=self.settings.fund_holding_rescan_days,
            )
        # A monthly partition must always be refreshed from its first day;
        # otherwise an explicit mid-month start could remove earlier reports.
        lower = lower.replace(day=1)
        if lower > upper:
            return
        raw_funds, universe_quota = self._fetch(
            spec.name, "fund-universe", self.client.fund_instruments
        )
        if raw_funds.empty or "order_book_id" not in raw_funds:
            raise ValueError("RQData fund.all_instruments returned no fund universe")
        universe = sorted(
            raw_funds["order_book_id"].dropna().astype(str).unique().tolist()
        )
        universe_hash = hashlib.md5(
            "\n".join(universe).encode(), usedforsecurity=False
        ).hexdigest()
        completed = self.state.completed_slice_ranges(spec.name)
        slices = list(month_slices(lower, upper))
        dataset_started = monotonic()
        LOGGER.info(
            "dataset_started dataset=%s mode=%s range=%s..%s funds=%d months=%d batch_size=%d",
            spec.name,
            mode,
            lower,
            upper,
            len(universe),
            len(slices),
            self.settings.fund_holding_batch_size,
        )
        for month_position, slice_ in enumerate(slices, start=1):
            if mode == "bootstrap" and self._completed_slice_covers(
                completed, slice_
            ):
                LOGGER.info(
                    "fund_holding_month_skipped month=%s reason=complete",
                    slice_.slice_key,
                )
                continue
            latest = self.state.latest(spec.name, slice_.slice_key)
            stage, stage_existed = self.storage.prepare_partition_stage(
                spec, slice_.slice_key
            )
            resume = bool(
                stage_existed
                and latest
                and latest.status in {"partial", "quota_paused"}
                and latest.cursor.get("range_start") == str(slice_.start)
                and latest.cursor.get("range_end") == str(slice_.end)
                and latest.cursor.get("universe_hash") == universe_hash
            )
            if stage_existed and not resume:
                LOGGER.warning(
                    "fund_holding_stage_restarted month=%s reason=authority_bounds_or_universe_changed",
                    slice_.slice_key,
                )
                self.storage.discard_partition_stage(spec, slice_.slice_key)
                stage = self.storage.prepare_partition_stage(
                    spec, slice_.slice_key
                )[0]
            last_id = (
                str(latest.cursor.get("last_fund_id", ""))
                if resume and latest
                else ""
            )
            pending = [value for value in universe if value > last_id]
            batches = list(
                self._batches(pending, self.settings.fund_holding_batch_size)
            )
            month_started = monotonic()
            rows = 0
            quota_bytes = universe_quota if month_position == 1 else 0
            LOGGER.info(
                "fund_holding_month_started month=%s month_number=%d/%d funds=%d resumed=%d batches=%d",
                slice_.slice_key,
                month_position,
                len(slices),
                len(universe),
                len(universe) - len(pending),
                len(batches),
            )
            for batch_position, fund_ids in enumerate(batches, start=1):
                try:
                    raw, consumed = self._fetch(
                        spec.name,
                        f"{slice_.slice_key}:{fund_ids[0]}-{fund_ids[-1]}",
                        lambda ids=fund_ids, s=slice_.start, e=slice_.end: self.client.fund_holdings(
                            ids, s, e
                        ),
                    )
                except QuotaPaused:
                    self.state.coverage_event(
                        spec,
                        slice_.slice_key,
                        "quota_paused",
                        range_start=str(slice_.start),
                        range_end=str(slice_.end),
                        partition_value=str(slice_.start.strftime("%Y%m")),
                        cursor={
                            "last_fund_id": last_id,
                            "universe_size": len(universe),
                            "universe_hash": universe_hash,
                            "range_start": str(slice_.start),
                            "range_end": str(slice_.end),
                        },
                        message="resume the same fund-report month on the next quota day",
                    )
                    raise
                frame = fund_holding_frame(raw, self.run_id)
                if not frame.empty:
                    outside = frame[
                        (frame["report_date"] < slice_.start)
                        | (frame["report_date"] > slice_.end)
                    ]
                    if not outside.empty:
                        raise ValueError(
                            "fund.get_holdings returned report dates outside requested "
                            f"month {slice_.slice_key}"
                        )
                    duplicate_mask = frame.duplicated(
                        list(spec.primary_key), keep=False
                    )
                    if duplicate_mask.any():
                        conflicts = (
                            frame.loc[duplicate_mask]
                            .groupby(list(spec.primary_key), dropna=False)["_record_hash"]
                            .nunique()
                        )
                        if (conflicts > 1).any():
                            raise ValueError(
                                "conflicting fund.get_holdings rows share one business key"
                            )
                        frame = frame.drop_duplicates(list(spec.primary_key))
                self.storage.replace_partition_stage_batch(
                    spec, stage, "fund_id", fund_ids, frame
                )
                last_id = fund_ids[-1]
                rows += len(frame)
                quota_bytes += consumed
                self.state.coverage_event(
                    spec,
                    slice_.slice_key,
                    "partial",
                    range_start=str(slice_.start),
                    range_end=str(slice_.end),
                    partition_value=str(slice_.start.strftime("%Y%m")),
                    cursor={
                        "last_fund_id": last_id,
                        "universe_size": len(universe),
                        "universe_hash": universe_hash,
                        "range_start": str(slice_.start),
                        "range_end": str(slice_.end),
                    },
                )
                if (
                    batch_position == 1
                    or batch_position % 5 == 0
                    or batch_position == len(batches)
                ):
                    LOGGER.info(
                        "fund_holding_month_progress month=%s batch=%d/%d last_fund=%s rows=%d quota_bytes=%d",
                        slice_.slice_key,
                        batch_position,
                        len(batches),
                        last_id,
                        rows,
                        quota_bytes,
                    )
            partition = str(slice_.start.year * 100 + slice_.start.month)
            result = self.storage.publish_partition_stage(
                spec, stage, partition, allow_empty=True
            )
            self.state.coverage_event(
                spec,
                slice_.slice_key,
                "complete",
                range_start=str(slice_.start),
                range_end=str(slice_.end),
                partition_value=partition,
                cursor={
                    "last_fund_id": last_id,
                    "universe_size": len(universe),
                    "universe_hash": universe_hash,
                    "range_start": str(slice_.start),
                    "range_end": str(slice_.end),
                },
                row_count=result.row_count,
                content_hash=result.content_hash,
                quota_bytes_used=quota_bytes,
                mutable_until=slice_.end + timedelta(days=spec.mutable_days),
            )
            LOGGER.info(
                "fund_holding_month_complete month=%s rows=%d quota_bytes=%d elapsed_seconds=%.1f",
                slice_.slice_key,
                result.row_count,
                quota_bytes,
                monotonic() - month_started,
            )
        LOGGER.info(
            "dataset_complete dataset=%s months=%d elapsed_seconds=%.1f",
            spec.name,
            len(slices),
            monotonic() - dataset_started,
        )

    def _sync_stock_factors(
        self,
        dataset: str,
        mode: str,
        trading_dates: list[date],
        start: date | None,
        end: date | None,
    ) -> None:
        if not trading_dates:
            return
        spec = DATASET_SPECS[dataset]
        upper = min(end or trading_dates[-1], trading_dates[-1])
        if start:
            lower = start
        elif mode in {"bootstrap", "backfill"}:
            lower = self._dataset_history_start(dataset)
        else:
            lower = max(
                self._dataset_history_start(dataset),
                upper - timedelta(days=spec.mutable_days),
            )
        identifiers = self._known_order_book_ids(trading_dates[-1])
        complete = self.state.completed_slice_ranges(dataset)
        pending = []
        planned: dict[str, DateSlice] = {}
        for identifier in identifiers:
            slice_key = f"{identifier}:{lower}:{upper}"
            slice_ = DateSlice(lower, upper, slice_key)
            planned[identifier] = slice_
            if not (
                mode == "bootstrap"
                and self._completed_slice_covers(complete, slice_)
            ):
                pending.append(identifier)
        dataset_started = monotonic()
        batch_size = self.settings.stock_daily_batch_size
        batches = list(self._batches(pending, batch_size))
        LOGGER.info(
            "dataset_started dataset=%s mode=%s range=%s..%s instruments=%d skipped=%d batches=%d",
            dataset,
            mode,
            lower,
            upper,
            len(pending),
            len(identifiers) - len(pending),
            len(batches),
        )
        for batch_position, batch in enumerate(batches, start=1):
            if dataset == "stock_ex_factor":
                raw, consumed = self._fetch(
                    dataset,
                    f"{lower}:{upper}:{batch[0]}-{batch[-1]}",
                    lambda ids=batch: self.client.ex_factors(ids, lower, upper),
                )
                transformed = ex_factor_frame(raw, self.run_id)
                date_column = "ex_date"
            else:
                raw, consumed = self._fetch(
                    dataset,
                    f"{lower}:{upper}:{batch[0]}-{batch[-1]}",
                    lambda ids=batch: self.client.splits(ids, lower, upper),
                )
                transformed = split_frame(raw, self.run_id)
                date_column = "ex_dividend_date"
            unexpected = set(transformed["order_book_id"].astype(str)) - set(batch)
            if unexpected:
                raise ValueError(
                    f"{dataset} returned unexpected instruments: {sorted(unexpected)[:5]}"
                )
            per_instrument_quota = consumed // max(1, len(batch))
            for identifier in batch:
                frame = transformed[
                    transformed["order_book_id"].astype(str) == identifier
                ].copy()
                result = self.storage.publish_partition(
                    spec,
                    quote_string(identifier),
                    frame,
                    replace_range=(date_column, lower, upper),
                )
                slice_ = planned[identifier]
                self.state.coverage_event(
                    spec,
                    slice_.slice_key,
                    "complete",
                    range_start=str(lower),
                    range_end=str(upper),
                    partition_value=quote_string(identifier),
                    row_count=result.row_count,
                    content_hash=result.content_hash,
                    quota_bytes_used=per_instrument_quota,
                    mutable_until=upper + timedelta(days=spec.mutable_days),
                )
            LOGGER.info(
                "factor_progress dataset=%s batch=%d/%d instruments=%d/%d rows=%d quota_bytes=%d elapsed_seconds=%.1f",
                dataset,
                batch_position,
                len(batches),
                min(batch_position * batch_size, len(pending)),
                len(pending),
                len(transformed),
                consumed,
                monotonic() - dataset_started,
            )
        LOGGER.info(
            "dataset_complete dataset=%s instruments=%d elapsed_seconds=%.1f",
            dataset,
            len(pending),
            monotonic() - dataset_started,
        )

    def _plan_stock_dividend_refresh(
        self, mode: str, start: date | None, end: date | None, *, resume_auto_end: bool = False
    ) -> _DividendRefresh:
        lower = start or self._dataset_history_start("stock_dividend_info")
        upper = min(end or self.today, self.today)
        if lower > upper:
            raise ValueError("stock_dividend_info start is after end")
        requested_scope = hashlib.sha256(
            "\n".join(self.requested_order_book_ids).encode()
        ).hexdigest()[:16]
        refresh_key = f"refresh:{mode}:{start or 'auto'}:{end or 'auto'}:{requested_scope}"
        previous = self.state.latest("stock_dividend_info", refresh_key)
        saved = previous.cursor if previous and previous.status == "partial" else None
        if resume_auto_end and not saved:
            recurring_key = f"refresh:{mode}:{start or 'auto'}:auto:{requested_scope}"
            recurring = self.state.latest("stock_dividend_info", recurring_key)
            recurring_cursor = recurring.cursor if recurring and recurring.status == "partial" else None
            if not recurring_cursor or date.fromisoformat(recurring_cursor["range_end"]) <= upper:
                return _DividendRefresh(lower, upper, recurring_key, recurring_cursor)
            # The shared key belongs to a newer refresh. Leave its cursor in place.
        return _DividendRefresh(lower, upper, refresh_key, saved)

    def _sync_stock_dividends(
        self, mode: str, start: date | None, end: date | None, *,
        plan: _DividendRefresh | None = None,
    ) -> None:
        """Stock-scoped authoritative ranges, with a durable refresh cursor.

        Completed historical slices do not suppress future refresh cycles.
        A paused cycle owns its original bounds/universe; extending the end
        cannot mark unqueried instruments complete.
        """
        if plan is None:
            plan = self._plan_stock_dividend_refresh(mode, start, end)
            self._sync_calendar(plan.calendar_start, self.today + timedelta(days=14))
        spec = DATASET_SPECS["stock_dividend_info"]
        lower, upper = plan.start, plan.end
        refresh_key, saved = plan.key, plan.saved
        complete = self.state.completed_slice_ranges(spec.name)
        desired = (lower, upper)
        dataset_started = monotonic()
        while True:
            if saved:
                lower = date.fromisoformat(saved["range_start"])
                upper = date.fromisoformat(saved["range_end"])
                last_identifier = saved.get("last_instrument", "")
                cycle_id = str(saved["cycle_id"])
                universe_state = self.state.latest(spec.name, f"universe:{cycle_id}")
                if not universe_state or universe_state.status != "manifest":
                    raise ValueError("stock_dividend_info resume universe manifest is missing")
                identifiers = list(universe_state.cursor["instruments"])
                LOGGER.info(
                    "dividend_resumed range=%s..%s last_instrument=%s cycle_id=%s",
                    lower, upper, last_identifier, cycle_id,
                )
            else:
                lower, upper = desired
                cycle_id = uuid.uuid4().hex
                last_identifier = ""
                if self.requested_order_book_ids:
                    identifiers = list(self.requested_order_book_ids)
                    if any(value.startswith(("200", "900")) for value in identifiers):
                        raise ValueError("stock_dividend_info supports A shares, not B shares")
                else:
                    universe, _ = self._fetch(
                        spec.name, "all_instruments:CS:including_delisted",
                        self.client.dividend_instruments,
                    )
                    if universe.empty or "order_book_id" not in universe:
                        raise ValueError("RQData dividend stock universe is missing or empty")
                    identifiers = sorted(set(
                        universe["order_book_id"].dropna().astype(str)
                    ))
                    # CS also includes mainland B shares; their amounts are not
                    # the documented A-share RMB-per-ten-share contract.
                    identifiers = [
                        value for value in identifiers
                        if not value.startswith(("200", "900"))
                    ]
                    if not identifiers:
                        raise ValueError("RQData dividend A-share universe is empty")
                # Persist the full list once. Repeating ~6k IDs in every stock
                # checkpoint would needlessly inflate the control tables.
                self.state.coverage_event(
                    spec, f"universe:{cycle_id}", "manifest",
                    cursor={"instruments": identifiers},
                )
            cursor = {
                "cycle_id": cycle_id, "range_start": str(lower),
                "range_end": str(upper),
                "last_instrument": last_identifier,
            }
            pending = [value for value in identifiers if value > last_identifier]
            if mode == "bootstrap":
                pending = [
                    value for value in pending
                    if not self._completed_slice_covers(
                        complete, DateSlice(lower, upper, f"{value}:{lower}:{upper}")
                    )
                ]
            self.state.coverage_event(
                spec, refresh_key, "partial", cursor=cursor,
                range_start=str(lower), range_end=str(upper),
            )
            batches = list(self._batches(pending, self.settings.stock_dividend_batch_size))
            LOGGER.info(
                "dataset_started dataset=%s mode=%s range=%s..%s instruments=%d pending=%d batches=%d cycle_id=%s",
                spec.name, mode, lower, upper, len(identifiers), len(pending),
                len(batches), cycle_id,
            )
            for position, batch in enumerate(batches, start=1):
                raw, consumed = self._fetch(
                    spec.name, f"{lower}:{upper}:{batch[0]}-{batch[-1]}",
                    lambda ids=batch: self.client.stock_dividend_info(ids, lower, upper),
                )
                transformed = dividend_frame(raw, self.run_id)
                unexpected = set(transformed["order_book_id"]) - set(batch)
                if unexpected:
                    raise ValueError(f"get_dividend_info returned unexpected instruments: {sorted(unexpected)}")
                if not transformed.empty and not transformed["effective_date"].between(lower, upper).all():
                    raise ValueError("get_dividend_info returned dates outside effective_date interval")
                for identifier in batch:
                    frame = transformed.loc[transformed["order_book_id"] == identifier].copy()
                    result = self.storage.publish_partition(
                        spec, quote_string(identifier), frame,
                        replace_range=("effective_date", lower, upper),
                    )
                    self.state.coverage_event(
                        spec, f"{identifier}:{lower}:{upper}", "complete",
                        range_start=str(lower), range_end=str(upper),
                        partition_value=quote_string(identifier),
                        row_count=result.row_count, content_hash=result.content_hash,
                        quota_bytes_used=consumed // max(1, len(batch)),
                        cursor={"cycle_id": cycle_id},
                    )
                    cursor["last_instrument"] = identifier
                    self.state.coverage_event(
                        spec, refresh_key, "partial", cursor=cursor.copy(),
                        range_start=str(lower), range_end=str(upper),
                    )
                LOGGER.info(
                    "dividend_progress dataset=%s batch=%d/%d instruments=%d/%d rows=%d quota_bytes=%d elapsed_seconds=%.1f",
                    spec.name, position, len(batches),
                    min(position * self.settings.stock_dividend_batch_size, len(pending)),
                    len(pending), len(transformed), consumed,
                    monotonic() - dataset_started,
                )
            self.state.coverage_event(
                spec, refresh_key, "complete", cursor=cursor,
                range_start=str(lower), range_end=str(upper),
            )
            if saved and (lower, upper) != desired:
                # A fresh full-history cycle also catches revisions on stocks
                # already processed before the pause; never stretch coverage.
                saved = None
                continue
            break
        LOGGER.info(
            "dataset_complete dataset=%s range=%s..%s instruments=%d elapsed_seconds=%.1f",
            spec.name, lower, upper, len(identifiers), monotonic() - dataset_started,
        )

    def _sync_financials(
        self,
        dataset: str,
        mode: str,
        start: date | None,
        end: date | None,
    ) -> None:
        """Fetch one independent PIT field group and publish per instrument."""

        spec = DATASET_SPECS[dataset]
        history_start = date.fromisoformat(self.settings.financial_start_date)
        upper = quarter_end_on_or_before(min(end or self.today, self.today))
        if start:
            lower = quarter_end_on_or_after(max(start, history_start))
        elif mode in {"bootstrap", "backfill"}:
            lower = quarter_end_on_or_after(history_start)
        else:
            lower = quarter_end_on_or_after(
                max(
                    history_start,
                    upper - timedelta(days=self.settings.financial_rescan_days),
                )
            )
        if lower > upper:
            LOGGER.info(
                "dataset_complete dataset=%s reason=no_completed_report_period range=%s..%s",
                dataset,
                lower,
                upper,
            )
            return

        query_date = self.today
        start_quarter = quarter_label(lower)
        end_quarter = quarter_label(upper)
        fields = FINANCIAL_FIELDS_BY_DATASET[dataset]
        identifiers = self._known_order_book_ids(query_date)
        complete = self.state.completed_slice_ranges(dataset)
        pending: list[str] = []
        planned: dict[str, DateSlice] = {}
        for identifier in identifiers:
            slice_key = f"{identifier}:{lower}:{upper}"
            slice_ = DateSlice(lower, upper, slice_key)
            planned[identifier] = slice_
            if not (
                mode == "bootstrap"
                and self._completed_slice_covers(complete, slice_)
            ):
                pending.append(identifier)

        dataset_started = monotonic()
        batches = list(self._batches(pending, self.settings.financial_batch_size))
        LOGGER.info(
            "dataset_started dataset=%s mode=%s periods=%s..%s query_date=%s "
            "fields=%d instruments=%d skipped=%d batches=%d statements=all",
            dataset,
            mode,
            start_quarter,
            end_quarter,
            query_date,
            len(fields),
            len(pending),
            len(identifiers) - len(pending),
            len(batches),
        )
        for batch_position, batch in enumerate(batches, start=1):
            raw, consumed = self._fetch(
                dataset,
                f"{start_quarter}:{end_quarter}:{batch[0]}-{batch[-1]}",
                lambda ids=batch: self.client.pit_financials(
                    ids,
                    fields,
                    start_quarter,
                    end_quarter,
                    query_date,
                ),
            )
            observed_at = datetime.now(ZoneInfo("Asia/Shanghai"))
            transformed = financial_statement_frame(
                raw,
                fields,
                query_date,
                observed_at,
                self.run_id,
            )
            returned_ids = (
                set(transformed["order_book_id"].astype(str))
                if not transformed.empty
                else set()
            )
            unexpected = returned_ids - set(batch)
            if unexpected:
                raise ValueError(
                    f"{dataset} returned unexpected instruments: {sorted(unexpected)[:5]}"
                )
            returned_periods = (
                set(transformed["report_period"].dropna())
                if not transformed.empty
                else set()
            )
            out_of_range = {
                value for value in returned_periods if value < lower or value > upper
            }
            if out_of_range:
                raise ValueError(
                    f"{dataset} returned report periods outside request: "
                    f"{sorted(out_of_range)[:5]}"
                )

            per_instrument_quota = consumed // max(1, len(batch))
            published_rows = 0
            for identifier in batch:
                frame = transformed[
                    transformed["order_book_id"].astype(str) == identifier
                ].copy()
                result = self.storage.publish_partition(
                    spec,
                    quote_string(identifier),
                    frame,
                    replace_range=("report_period", lower, upper),
                )
                slice_ = planned[identifier]
                self.state.coverage_event(
                    spec,
                    slice_.slice_key,
                    "complete",
                    range_start=str(lower),
                    range_end=str(upper),
                    partition_value=quote_string(identifier),
                    row_count=len(frame),
                    content_hash=result.content_hash,
                    quota_bytes_used=per_instrument_quota,
                    mutable_until=upper
                    + timedelta(days=self.settings.financial_rescan_days),
                    message=f"query_date={query_date};statements=all",
                )
                published_rows += len(frame)
            LOGGER.info(
                "financial_progress dataset=%s batch=%d/%d instruments=%d/%d "
                "rows=%d quota_bytes=%d elapsed_seconds=%.1f",
                dataset,
                batch_position,
                len(batches),
                min(
                    batch_position * self.settings.financial_batch_size,
                    len(pending),
                ),
                len(pending),
                published_rows,
                consumed,
                monotonic() - dataset_started,
            )
        LOGGER.info(
            "dataset_complete dataset=%s periods=%s..%s instruments=%d "
            "elapsed_seconds=%.1f",
            dataset,
            start_quarter,
            end_quarter,
            len(pending),
            monotonic() - dataset_started,
        )

    def _sync_instruments(self, trading_date: date) -> pd.DataFrame:
        spec = DATASET_SPECS["instruments"]
        slice_key = str(trading_date)
        latest = self.state.latest(spec.name, slice_key)
        where = f"snapshot_date = toDate({quote_string(slice_key)})"
        if latest and latest.status == "complete":
            frame = self.storage.table_frame(spec.table, where)
            LOGGER.info(
                "snapshot_reused dataset=%s date=%s rows=%d",
                spec.name,
                trading_date,
                len(frame),
            )
            return frame
        started = monotonic()
        LOGGER.info("snapshot_started dataset=%s date=%s", spec.name, trading_date)
        raw, consumed = self._fetch(
            spec.name, slice_key, lambda: self.client.instruments(trading_date)
        )
        frame = instruments_frame(raw, trading_date, self.run_id)
        partition = f"{trading_date:%Y%m%d}"
        result = self.storage.publish_partition(spec, partition, frame)
        self.state.coverage_event(
            spec,
            slice_key,
            "complete",
            range_start=slice_key,
            range_end=slice_key,
            partition_value=partition,
            row_count=result.row_count,
            content_hash=result.content_hash,
            quota_bytes_used=consumed,
        )
        LOGGER.info(
            "snapshot_complete dataset=%s date=%s rows=%d quota_bytes=%d "
            "elapsed_seconds=%.1f",
            spec.name,
            trading_date,
            result.row_count,
            consumed,
            monotonic() - started,
        )
        return frame

    def _sync_option_instruments(
        self,
        mode: str,
        trading_dates: list[date],
        start: date | None,
        end: date | None,
    ) -> None:
        spec = DATASET_SPECS["option_instruments"]
        bounds = self._date_bounds(mode, trading_dates, start, end, spec.name, "")
        if not bounds:
            return
        snapshot_dates = [
            value for value in trading_dates if bounds[0] <= value <= bounds[1]
        ]
        observation_date = datetime.now(ZoneInfo("Asia/Shanghai")).date()
        dataset_started = monotonic()
        LOGGER.info(
            "dataset_started dataset=%s mode=%s range=%s..%s trading_days=%d",
            spec.name,
            mode,
            bounds[0],
            bounds[1],
            len(snapshot_dates),
        )
        for position, snapshot_date in enumerate(snapshot_dates, start=1):
            slice_key = str(snapshot_date)
            latest = self.state.latest(spec.name, slice_key)
            if latest and latest.status == "complete":
                LOGGER.info(
                    "snapshot_skipped dataset=%s date=%s day=%d/%d reason=complete",
                    spec.name,
                    snapshot_date,
                    position,
                    len(snapshot_dates),
                )
                continue
            raw, consumed = self._fetch(
                spec.name,
                slice_key,
                lambda value=snapshot_date: self.client.option_instruments(value),
            )
            observed_at = datetime.now(ZoneInfo("Asia/Shanghai"))
            frame = option_instruments_frame(
                raw,
                snapshot_date,
                observation_date,
                observed_at,
                self.run_id,
            )
            if not frame.empty:
                frame = frame.drop_duplicates(list(spec.primary_key))
            partition = (
                f"tuple(toDate({quote_string(str(observation_date))}), "
                f"toDate({quote_string(str(snapshot_date))}))"
            )
            result = self.storage.publish_partition(spec, partition, frame)
            self.state.coverage_event(
                spec,
                slice_key,
                "complete",
                range_start=str(snapshot_date),
                range_end=str(snapshot_date),
                partition_value=partition,
                row_count=result.row_count,
                content_hash=result.content_hash,
                quota_bytes_used=consumed,
            )
            if position == 1 or position % 20 == 0 or position == len(snapshot_dates):
                LOGGER.info(
                    "snapshot_progress dataset=%s date=%s day=%d/%d rows=%d quota_bytes=%d elapsed_seconds=%.1f",
                    spec.name,
                    snapshot_date,
                    position,
                    len(snapshot_dates),
                    result.row_count,
                    consumed,
                    monotonic() - dataset_started,
                )
        LOGGER.info(
            "dataset_complete dataset=%s trading_days=%d elapsed_seconds=%.1f",
            spec.name,
            len(snapshot_dates),
            monotonic() - dataset_started,
        )

    def _option_month_universe(
        self, start: date, end: date, *, etf_only: bool
    ) -> list[str]:
        frame = self.storage.client.query_df(
            f"""
            SELECT order_book_id,
                   argMax(underlying_symbol, tuple(observed_at, _ingest_time)) AS underlying_symbol
            FROM {self.storage.db}.`ricequant_option_instrument`
            WHERE snapshot_date BETWEEN toDate({quote_string(str(start))})
                                    AND toDate({quote_string(str(end))})
            GROUP BY order_book_id
            ORDER BY order_book_id
            """
        )
        if frame.empty:
            return []
        if etf_only:
            underlying = frame["underlying_symbol"].fillna("").astype(str)
            frame = frame[underlying.str.endswith((".XSHG", ".XSHE"))]
        return sorted(set(frame["order_book_id"].dropna().astype(str)))

    def _sync_option_series(
        self,
        dataset: str,
        mode: str,
        trading_dates: list[date],
        start: date | None,
        end: date | None,
    ) -> None:
        spec = DATASET_SPECS[dataset]
        bounds = self._date_bounds(mode, trading_dates, start, end, dataset, "")
        if not bounds:
            return
        dates = [value for value in trading_dates if bounds[0] <= value <= bounds[1]]
        month_groups: dict[tuple[int, int], list[date]] = {}
        for trading_date in dates:
            month_groups.setdefault((trading_date.year, trading_date.month), []).append(
                trading_date
            )
        slices = [
            DateSlice(values[0], values[-1], f"{year:04d}-{month:02d}")
            for (year, month), values in sorted(month_groups.items())
        ]
        complete = self.state.completed_slice_ranges(dataset)
        dataset_started = monotonic()
        LOGGER.info(
            "dataset_started dataset=%s mode=%s range=%s..%s months=%d batch_size=%d",
            dataset,
            mode,
            bounds[0],
            bounds[1],
            len(slices),
            self.settings.option_batch_size,
        )
        for month_position, slice_ in enumerate(slices, start=1):
            if mode in {"bootstrap", "backfill"} and self._completed_slice_covers(
                complete, slice_
            ):
                LOGGER.info(
                    "option_month_skipped dataset=%s month=%s reason=complete",
                    dataset,
                    slice_.slice_key,
                )
                continue
            latest = self.state.latest(dataset, slice_.slice_key)
            if mode == "incremental" and latest and latest.status in {"partial", "quota_paused"}:
                saved_start = date.fromisoformat(latest.cursor["range_start"])
                saved_end = date.fromisoformat(latest.cursor["range_end"])
                if (
                    saved_start.strftime("%Y-%m") == slice_.slice_key
                    and saved_end.strftime("%Y-%m") == slice_.slice_key
                    and trading_dates[0] <= saved_start <= saved_end <= slice_.end
                    and (start is None or saved_start == slice_.start)
                ):
                    # Finish the durable interval before introducing new dates or
                    # contracts. Incremental bounds can also move backwards when
                    # this month's partial event hides its previous completion.
                    extension = [value for value in dates if saved_end < value <= slice_.end]
                    if extension:
                        slices.insert(
                            month_position,
                            DateSlice(extension[0], extension[-1], slice_.slice_key),
                        )
                    slice_ = DateSlice(saved_start, saved_end, slice_.slice_key)
            month_dates = [
                value for value in trading_dates if slice_.start <= value <= slice_.end
            ]
            universe = self._option_month_universe(
                slice_.start,
                slice_.end,
                etf_only=dataset == "option_contract_property",
            )
            resume_requested = bool(
                latest
                and latest.status in {"partial", "quota_paused"}
                and latest.cursor.get("range_start") == str(slice_.start)
                and latest.cursor.get("range_end") == str(slice_.end)
            )
            stages: dict[date, str] = {}
            all_existed = True
            for trading_date in month_dates:
                stage, existed = self.storage.prepare_daily_stage(spec, trading_date)
                stages[trading_date] = stage
                all_existed = all_existed and existed
            resume = resume_requested and all_existed
            if not resume:
                for trading_date in month_dates:
                    self.storage.discard_daily_stage(spec, trading_date)
                    stages[trading_date] = self.storage.prepare_daily_stage(
                        spec, trading_date
                    )[0]
            last_id = (
                str(latest.cursor.get("last_order_book_id", ""))
                if resume and latest
                else ""
            )
            pending = [value for value in universe if value > last_id]
            batches = list(self._batches(pending, self.settings.option_batch_size))
            month_started = monotonic()
            quota_bytes = 0
            downloaded_rows = 0
            LOGGER.info(
                "option_month_started dataset=%s month=%s month_position=%d/%d range=%s..%s universe=%d resumed=%d pending=%d batches=%d",
                dataset,
                slice_.slice_key,
                month_position,
                len(slices),
                slice_.start,
                slice_.end,
                len(universe),
                len(universe) - len(pending),
                len(pending),
                len(batches),
            )
            if not universe:
                raise ValueError(
                    f"no option instruments found for {dataset} {slice_.start}..{slice_.end}"
                )
            for batch_position, order_book_ids in enumerate(batches, start=1):
                try:
                    if dataset == "option_contract_property":
                        raw, consumed = self._fetch(
                            dataset,
                            f"{slice_.slice_key}:{order_book_ids[0]}-{order_book_ids[-1]}",
                            lambda ids=order_book_ids, value=slice_: self.client.option_contract_property(
                                ids, value.start, value.end
                            ),
                        )
                        frame = option_contract_property_frame(raw, self.run_id)
                    else:
                        raw, consumed = self._fetch(
                            dataset,
                            f"{slice_.slice_key}:{order_book_ids[0]}-{order_book_ids[-1]}",
                            lambda ids=order_book_ids, value=slice_: self.client.option_daily(
                                ids, value.start, value.end
                            ),
                        )
                        frame = option_daily_frame(raw, self.run_id)
                except QuotaPaused:
                    self.state.coverage_event(
                        spec,
                        slice_.slice_key,
                        "quota_paused",
                        range_start=str(slice_.start),
                        range_end=str(slice_.end),
                        cursor={
                            "last_order_book_id": last_id,
                            "universe_size": len(universe),
                            "range_start": str(slice_.start),
                            "range_end": str(slice_.end),
                        },
                        message="resume the same option month on the next quota day",
                    )
                    LOGGER.warning(
                        "option_month_quota_paused dataset=%s month=%s processed=%d/%d last=%s rows=%d elapsed_seconds=%.1f",
                        dataset,
                        slice_.slice_key,
                        len(universe) - len(pending) + (batch_position - 1) * self.settings.option_batch_size,
                        len(universe),
                        last_id or "none",
                        downloaded_rows,
                        monotonic() - month_started,
                    )
                    raise
                returned_dates = set(frame["trading_date"].dropna()) if not frame.empty else set()
                unexpected_dates = returned_dates - set(month_dates)
                if unexpected_dates:
                    raise ValueError(
                        f"RQData {dataset} returned dates outside requested month: {sorted(unexpected_dates)[:5]}"
                    )
                for trading_date in month_dates:
                    day_frame = frame[frame["trading_date"] == trading_date].copy()
                    self.storage.replace_daily_stage_batch(
                        spec, stages[trading_date], order_book_ids, day_frame
                    )
                last_id = order_book_ids[-1]
                downloaded_rows += len(frame)
                quota_bytes += consumed
                self.state.coverage_event(
                    spec,
                    slice_.slice_key,
                    "partial",
                    range_start=str(slice_.start),
                    range_end=str(slice_.end),
                    cursor={
                        "last_order_book_id": last_id,
                        "universe_size": len(universe),
                        "range_start": str(slice_.start),
                        "range_end": str(slice_.end),
                    },
                )
                if (
                    batch_position == 1
                    or batch_position % 5 == 0
                    or batch_position == len(batches)
                ):
                    LOGGER.info(
                        "option_month_progress dataset=%s month=%s batch=%d/%d last=%s rows=%d quota_bytes=%d elapsed_seconds=%.1f",
                        dataset,
                        slice_.slice_key,
                        batch_position,
                        len(batches),
                        last_id,
                        downloaded_rows,
                        quota_bytes,
                        monotonic() - month_started,
                    )
            results = [
                self.storage.publish_daily_stage(spec, stages[value], value)
                for value in month_dates
            ]
            content_hash = hashlib.md5(
                "".join(result.content_hash for result in results).encode(),
                usedforsecurity=False,
            ).hexdigest()
            row_count = sum(result.row_count for result in results)
            self.state.coverage_event(
                spec,
                slice_.slice_key,
                "complete",
                range_start=str(slice_.start),
                range_end=str(slice_.end),
                partition_value=f"{slice_.start}..{slice_.end}",
                cursor={
                    "last_order_book_id": last_id,
                    "universe_size": len(universe),
                    "range_start": str(slice_.start),
                    "range_end": str(slice_.end),
                },
                row_count=row_count,
                content_hash=content_hash,
                quota_bytes_used=quota_bytes,
                mutable_until=slice_.end + timedelta(days=spec.mutable_days),
            )
            LOGGER.info(
                "option_month_complete dataset=%s month=%s days=%d rows=%d quota_bytes=%d elapsed_seconds=%.1f",
                dataset,
                slice_.slice_key,
                len(month_dates),
                row_count,
                quota_bytes,
                monotonic() - month_started,
            )
        LOGGER.info(
            "dataset_complete dataset=%s months=%d elapsed_seconds=%.1f",
            dataset,
            len(slices),
            monotonic() - dataset_started,
        )

    def _sync_tick(
        self, mode: str, trading_dates: list[date], start: date | None, end: date | None
    ) -> None:
        spec = DATASET_SPECS["tick"]
        dataset_started = monotonic()
        upper = (
            min(end or self.today, trading_dates[-1]) if trading_dates else self.today
        )
        if start:
            lower = start
        elif mode in {"bootstrap", "backfill"}:
            lower = upper - timedelta(days=self.settings.tick_lookback_calendar_days)
        else:
            last = self.state.latest_completed_end(spec.name)
            lower = incremental_start(
                last,
                upper
                - timedelta(days=max(62, self.settings.tick_lookback_calendar_days)),
            )
        slices = list(
            daily_slices(value for value in trading_dates if lower <= value <= upper)
        )
        LOGGER.info(
            "dataset_started dataset=%s mode=%s range=%s..%s trading_days=%d",
            spec.name,
            mode,
            lower,
            upper,
            len(slices),
        )
        for day_position, slice_ in enumerate(slices, start=1):
            latest = self.state.latest(spec.name, slice_.slice_key)
            if latest and latest.status == "complete":
                LOGGER.info(
                    "tick_day_skipped date=%s day=%d/%d reason=complete",
                    slice_.start,
                    day_position,
                    len(slices),
                )
                continue
            day_started = monotonic()
            instruments = self._sync_instruments(slice_.start)
            universe = self._active_order_book_ids(instruments, slice_.start)
            stage = self.storage.prepare_tick_day(slice_.start)
            last_id = str(
                (latest.cursor if latest else {}).get("last_order_book_id", "")
            )
            pending = [value for value in universe if value > last_id]
            processed_since_checkpoint = 0
            processed_since_log = 0
            processed_total = len(universe) - len(pending)
            downloaded_rows = 0
            quota_bytes = 0
            LOGGER.info(
                "tick_day_started date=%s day=%d/%d universe=%d resumed=%d pending=%d",
                slice_.start,
                day_position,
                len(slices),
                len(universe),
                processed_total,
                len(pending),
            )
            for order_book_id in pending:
                try:
                    raw, consumed = self._fetch(
                        spec.name,
                        f"{slice_.slice_key}:{order_book_id}",
                        lambda i=order_book_id, d=slice_.start: self.client.tick(i, d),
                    )
                except QuotaPaused:
                    self.state.coverage_event(
                        spec,
                        slice_.slice_key,
                        "quota_paused",
                        range_start=str(slice_.start),
                        range_end=str(slice_.end),
                        partition_value=str(slice_.start),
                        cursor={
                            "last_order_book_id": last_id,
                            "universe_size": len(universe),
                        },
                        message="resume the same trading day on the next quota day",
                    )
                    LOGGER.warning(
                        "tick_day_quota_paused date=%s processed=%d/%d last=%s "
                        "downloaded_rows=%d elapsed_seconds=%.1f",
                        slice_.start,
                        processed_total,
                        len(universe),
                        last_id or "none",
                        downloaded_rows,
                        monotonic() - day_started,
                    )
                    raise
                frame = tick_frame(raw, order_book_id, slice_.start, self.run_id)
                self.storage.replace_tick_instrument(stage, order_book_id, frame)
                last_id = order_book_id
                processed_since_checkpoint += 1
                processed_since_log += 1
                processed_total += 1
                downloaded_rows += len(frame)
                quota_bytes += consumed
                if processed_since_checkpoint >= 25:
                    self.state.coverage_event(
                        spec,
                        slice_.slice_key,
                        "partial",
                        range_start=str(slice_.start),
                        range_end=str(slice_.end),
                        partition_value=str(slice_.start),
                        cursor={
                            "last_order_book_id": last_id,
                            "universe_size": len(universe),
                        },
                    )
                    processed_since_checkpoint = 0
                if processed_since_log >= 100 or processed_total == len(universe):
                    LOGGER.info(
                        "tick_day_progress date=%s processed=%d/%d percent=%.1f "
                        "last=%s downloaded_rows=%d quota_bytes=%d "
                        "elapsed_seconds=%.1f",
                        slice_.start,
                        processed_total,
                        len(universe),
                        100.0 * processed_total / max(1, len(universe)),
                        last_id,
                        downloaded_rows,
                        quota_bytes,
                        monotonic() - day_started,
                    )
                    processed_since_log = 0
            result = self.storage.publish_tick_day(stage, slice_.start)
            self.state.coverage_event(
                spec,
                slice_.slice_key,
                "complete",
                range_start=str(slice_.start),
                range_end=str(slice_.end),
                partition_value=str(slice_.start),
                cursor={"last_order_book_id": last_id, "universe_size": len(universe)},
                row_count=result.row_count,
                content_hash=result.content_hash,
            )
            LOGGER.info(
                "tick_day_complete date=%s day=%d/%d rows=%d quota_bytes=%d "
                "elapsed_seconds=%.1f",
                slice_.start,
                day_position,
                len(slices),
                result.row_count,
                quota_bytes,
                monotonic() - day_started,
            )
        LOGGER.info(
            "dataset_complete dataset=%s trading_days=%d elapsed_seconds=%.1f",
            spec.name,
            len(slices),
            monotonic() - dataset_started,
        )

    @staticmethod
    def _active_order_book_ids(frame: pd.DataFrame, trading_date: date) -> list[str]:
        if frame.empty:
            return []
        active = frame.copy()
        # Fresh API frames contain Python ``date`` objects, while Date32
        # columns read back from ClickHouse are pandas ``datetime64[ns]``.
        # Normalize both paths at this boundary so snapshot reuse has exactly
        # the same universe semantics as a newly downloaded snapshot.
        comparison_date = pd.Timestamp(trading_date)
        if "listed_date" in active:
            listed_date = pd.to_datetime(active["listed_date"], errors="coerce")
            active = active[
                listed_date.isna() | (listed_date <= comparison_date)
            ]
        if "de_listed_date" in active:
            de_listed_date = pd.to_datetime(
                active["de_listed_date"], errors="coerce"
            )
            active = active[
                de_listed_date.isna() | (de_listed_date >= comparison_date)
            ]
        return sorted(active["order_book_id"].dropna().astype(str).unique().tolist())
