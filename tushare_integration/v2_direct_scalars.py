"""V2 direct fields and the joins for their report and event states."""

from collections import defaultdict
from datetime import date
import json
from pathlib import Path

from tushare_integration.dwd import DWD_CALENDAR_TABLE

_ROOT = Path(__file__).parent
MANIFEST = json.loads((_ROOT / "schema/dws/v2_direct_scalar_20261202.json").read_text())
FIELDS = [item for item in MANIFEST if item["status"] == "ready"]
SOURCES = ["dwd_stock_st", "dwd_ci_industry_member", DWD_CALENDAR_TABLE]

# Only joins that consume an instrument state carry a lineage payload.
JOINS = {
    "direct_bench": "ASOF LEFT JOIN direct_benchmark direct_bench ON price.trade_date = direct_bench.event_date AND price.available_trade_date >= direct_bench.available_trade_date",
    "direct_ci": "ASOF LEFT JOIN direct_industry direct_ci ON price.instrument_id = direct_ci.instrument_id AND price.available_trade_date >= direct_ci.available_trade_date",
    "direct_st": "LEFT JOIN direct_st_daily direct_st ON price.instrument_id = direct_st.instrument_id AND price.trade_date = direct_st.trade_date AND price.available_trade_date >= direct_st.available_trade_date",
    "direct_st_last": "ASOF LEFT JOIN direct_st_history direct_st_last ON price.instrument_id = direct_st_last.instrument_id AND price.trade_date >= direct_st_last.trade_date",
    "direct_st_days": "LEFT JOIN direct_st_calendar direct_st_days ON price.trade_date = direct_st_days.trade_date",
    "direct_div": "ASOF LEFT JOIN direct_dividend_states direct_div ON price.instrument_id = direct_div.instrument_id AND price.available_trade_date >= direct_div.available_trade_date",
    "direct_np": "ASOF LEFT JOIN direct_forecast_states direct_np ON price.instrument_id = direct_np.instrument_id AND toYear(price.available_trade_date) = direct_np.forecast_year AND subtractMonths(price.available_trade_date, 3) >= direct_np.available_trade_date",
}
LINEAGE_JOINS = ("direct_bench", "direct_ci", "direct_st", "direct_st_last", "direct_div", "direct_np")


def financial_groups() -> dict[tuple[str, str], list[tuple[str, str, str, str]]]:
    groups = defaultdict(list)
    for item in FIELDS:
        if "api" not in item:
            continue
        kind, offset_str = item["suffix"].split("_")
        offset = int(offset_str)
        # Keep long-period expansion narrow and independent of the original
        # financial joins and of any short slots for the same source.
        if kind == "lyr":
            group = "annual"
        elif offset + (3 if kind == "ttm" else 0) > 15:
            group = "long"
        else:
            group = "short"
        groups[(item["api"], group)].append(
            (item["api"], item["field"], item["suffix"], item["name"])
        )
    return dict(groups)


def required_offsets(entries: list[tuple[str, str, str, str]]) -> list[int]:
    offsets = set()
    for _, _, suffix, _ in entries:
        kind, number = suffix.split("_")
        start = int(number)
        offsets.update(range(start, start + (4 if kind == "ttm" else 1)))
    return sorted(offsets)


def render_bounds(db: str, min_trade_date_sql: str, fixed_dates: dict[str, str] | None = None) -> str:
    if fixed_dates is not None:
        dates = ",\n           ".join(
            f"toDate32('{date.fromisoformat(fixed_dates[name]).isoformat()}') AS {name}"
            for name in ("first_cutoff", "last_cutoff", "first_day", "last_day")
        )
        return f"""direct_bounds AS (
    SELECT {dates},
           v2_batch_instruments AS instruments
)"""
    return f"""direct_bounds AS (
    SELECT min(available_trade_date) AS first_cutoff, max(available_trade_date) AS last_cutoff,
           min(event_date) AS first_day, max(event_date) AS last_day,
           groupUniqArray(instrument_id) AS instruments
    FROM {db}.dwd_stock_eod_price
    WHERE sys_to = toDateTime64('9999-12-31 00:00:00', 3)
      AND event_date >= {min_trade_date_sql}
)"""


def report_bounds(group: str, offsets: list[int]) -> str:
    def period(bound: str, offset: int) -> str:
        if group == "annual":
            return f"addDays(addYears(toStartOfYear(addDays({bound}, 1)), -{offset}), -1)"
        return f"addDays(addMonths(toStartOfQuarter(addDays({bound}, 1)), -{3 * offset}), -1)"

    first = period("(SELECT first_cutoff FROM direct_bounds)", max(offsets))
    last = period("(SELECT last_cutoff FROM direct_bounds)", min(offsets))
    return f"""          AND src.event_date BETWEEN {first} AND {last}
          AND src.instrument_id IN (SELECT arrayJoin(instruments) FROM direct_bounds)
          AND src.event_date = toLastDayOfMonth(src.event_date)
          AND toMonth(src.event_date) {'= 12' if group == 'annual' else 'IN (3, 6, 9, 12)'}
          AND src.available_trade_date <= (SELECT last_cutoff FROM direct_bounds)"""


def _float_join(offset: int) -> str:
    return f"""ASOF LEFT JOIN direct_float_states direct_float_{offset}
    ON price.instrument_id = direct_float_{offset}.instrument_id
   AND toYear(addDays(price.available_trade_date, 1)) - {offset + 1} = direct_float_{offset}.fiscal_year
   AND price.available_trade_date >= direct_float_{offset}.available_trade_date"""


def render_joins() -> str:
    return "\n".join([*JOINS.values(), *(_float_join(i) for i in range(4))])


def supplemental_expressions() -> dict[str, str]:
    return {
        "bench_total_ret": "direct_bench.value",
        "citic_l1_code": "direct_ci.value",
        "st_risk_flag": """multiIf(direct_st.present = 1, toInt64(1),
            direct_st_days.day_covered = 1, toInt64(0), CAST(NULL, 'Nullable(Int64)'))""",
        "st_risk_last_60d": """multiIf(direct_st_last.trade_date >= direct_st_days.window_start
            AND direct_st_days.window_start > toDate32('1970-01-01'), toInt64(1),
            direct_st_days.complete_window = 1, toInt64(0), CAST(NULL, 'Nullable(Int64)'))""",
        "cash_dps_trailing_12m": "direct_div.value",
        "analyst_np_consensus_same_target_lag_3m_cny": "direct_np.value",
        **{f"float_share_lyr_{i}": f"direct_float_{i}.value" for i in range(4)},
    }


def lineage(column: str) -> str:
    aliases = [*LINEAGE_JOINS, *(f"direct_float_{i}" for i in range(4))]
    return "".join(f", '|', ifNull({alias}.{column}, '')" for alias in aliases)


def render_ctes(db: str) -> str:
    path = _ROOT / "sql/v2_direct_scalar_states.sql"
    return path.read_text(encoding="utf-8").strip().replace("{db}", db)
