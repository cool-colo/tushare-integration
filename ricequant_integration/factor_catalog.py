"""Pinned phase-one get_factor names; no aliases or cross-source substitution."""
from __future__ import annotations

import hashlib
import json

from ricequant_integration.matrix_sources import VALUATION_FIELDS, VALUATION_RATIO_FIELDS

FACTOR_DATASET = "stock_factor_daily"
FACTOR_TABLE = "ricequant_stock_factor_daily"
FACTOR_KEYS = ("factor_name", "trading_date", "order_book_id")
FACTOR_COLUMNS = (*FACTOR_KEYS, "factor_value", "_batch_id", "_ingest_time")
FACTOR_BUCKETS = 16  # Changing this requires an explicit table rebuild.
FACTOR_PARTITION = "tuple(toYYYYMM(trading_date), cityHash64(factor_name) % 16)"
FACTOR_HISTORY_START = "2015-01-05"
FACTOR_DOC = "https://www.ricequant.com/doc/rqdata/python/stock-mod#rqdata-API-factors"

OTHER_FACTORS = (
    "return_on_asset", "return_on_invested_capital", "return_on_equity",
    "total_asset_turnover", "inventory_turnover", "account_receivable_turnover_rate",
)
OPERATIONAL_FACTORS = (
    "account_receivable_turnover_days_lyr", "account_receivable_turnover_days_ttm",
    "account_receivable_turnover_rate_lyr", "account_receivable_turnover_rate_ttm",
    "inventory_turnover_lyr", "inventory_turnover_ttm", "operating_cycle_lyr",
    "operating_cycle_ttm", "total_asset_turnover_lyr", "total_asset_turnover_ttm",
)
FINANCIAL_FACTORS = (
    "interest_bearing_debt_lf", "interest_bearing_debt_lyr", "interest_bearing_debt_ttm",
    "invested_capital_lf", "invested_capital_lyr", "invested_capital_ttm",
    "net_debt_lyr", "net_debt_ttm", "non_interest_bearing_current_debt_lf",
    "non_interest_bearing_current_debt_lyr", "non_interest_bearing_current_debt_ttm",
    "non_interest_bearing_non_current_debt_lf", "non_interest_bearing_non_current_debt_lyr",
    "non_interest_bearing_non_current_debt_ttm",
)
FACTOR_GROUPS = {
    "eod_indicator": VALUATION_FIELDS, "other": OTHER_FACTORS,
    "operational_indicator": OPERATIONAL_FACTORS, "financial_indicator": FINANCIAL_FACTORS,
}
PHASE1_FACTORS = tuple(name for names in FACTOR_GROUPS.values() for name in names)


def select_factors(values) -> tuple[str, ...]:
    if isinstance(values, str):
        raise ValueError("factor names must be a list, not one string")
    names = tuple(values)
    if not names or any(not isinstance(name, str) for name in names):
        raise ValueError("select at least one phase-one factor name")
    unknown = set(names) - set(PHASE1_FACTORS)
    if unknown or len(names) != len(set(names)):
        raise ValueError(f"unknown or repeated phase-one factors: {sorted(unknown)}")
    return tuple(sorted(names))


def contract_hash(factors) -> str:
    return hashlib.sha256(json.dumps(
        [list(factors), FACTOR_COLUMNS, FACTOR_PARTITION, "source_null_and_infinity_v1"],
        sort_keys=True,
    ).encode()).hexdigest()


def catalog_records(enabled=PHASE1_FACTORS):
    enabled = set(enabled)
    rows = []
    for category, names in FACTOR_GROUPS.items():
        for name in names:
            if category == "other":
                unit, status = "vendor_native_unspecified", "unverified"
            elif category == "financial_indicator" or (
                category == "eod_indicator" and name not in VALUATION_RATIO_FIELDS
            ):
                unit, status = "CNY", "documented_formula"
            elif "days_" in name or name.startswith("operating_cycle_"):
                unit, status = "day", "documented_formula"
            else:
                unit, status = "dimensionless_vendor_scale", "documented_formula"
            rows.append(dict(
                factor_name=name, factor_type=category, unit=unit, unit_status=status,
                definition_ref=FACTOR_DOC, enabled=int(name in enabled),
            ))
    return rows
