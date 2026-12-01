"""Independent source contracts for source_matrix's seven download gaps.

These are not aliases for Tushare fields, and do not implement a v3 wide table.
Field lists are pinned to the verified rqdatac 3.8.1 public responses.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class SourceColumn:
    name: str
    sql_type: str
    comment: str


@dataclass(frozen=True)
class MatrixSource:
    api_name: str
    table: str
    date_column: str
    columns: tuple[SourceColumn, ...]
    keys: tuple[str, ...]
    rescan_days: int = 7
    identity_fields: tuple[str, ...] = ()
    history_basis: str = "source_current_daily"
    announcement: bool = False
    all_market: bool = False
    # Explicit opt-in for source quotient values; never relax amounts/quantities.
    allow_infinite_fields: tuple[str, ...] = ()


def column(name: str, sql_type: str, comment: str) -> SourceColumn:
    return SourceColumn(name, sql_type, comment)


DAILY_KEYS = ("trading_date", "order_book_id")
DAILY_COLUMNS = (
    column("order_book_id", "String", "米筐证券代码"),
    column("trading_date", "Date32", "源日频观察日期；不代表真实公告或修订时间"),
)
DISCLOSURE_COLUMNS = (
    column("order_book_id", "String", "米筐证券代码"),
    column("info_date", "Date32", "源公告日期；API按此日期筛选"),
    column("end_date", "Date32", "源持股报告截止日；不强制解释为标准季度末"),
)
SOURCE_TIME = (column("rice_create_tm", "Nullable(DateTime64(6, 'Asia/Shanghai'))", "米筐入库时间；不是公开可用时间"),)

# Complete, verified eod_indicator category, not the 13k+ full factor catalog.
VALUATION_FIELDS = (
    "pe_ratio_lyr", "pe_ratio_ttm", "ep_ratio_lyr", "ep_ratio_ttm",
    "pcf_ratio_total_lyr", "pcf_ratio_total_ttm", "pcf_ratio_lyr", "pcf_ratio_ttm",
    "cfp_ratio_lyr", "cfp_ratio_ttm", "pb_ratio_lyr", "pb_ratio_ttm", "pb_ratio_lf",
    "pb_ratio_1_lyr", "pb_ratio_1_ttm", "pb_ratio_1_lf", "book_to_market_ratio_lyr",
    "book_to_market_ratio_ttm", "book_to_market_ratio_lf", "dividend_yield_ttm",
    "peg_ratio_lyr", "peg_ratio_ttm", "ps_ratio_lyr", "ps_ratio_ttm",
    "sp_ratio_lyr", "sp_ratio_ttm", "market_cap", "market_cap_2", "market_cap_3",
    "a_share_market_val_3", "a_share_market_val_in_circulation", "ev_lyr", "ev_ttm",
    "ev_lf", "ev_no_cash_lyr", "ev_no_cash_ttm", "ev_no_cash_lf",
    "ev_to_ebitda_lyr", "ev_to_ebitda_ttm", "ev_no_cash_to_ebit_lyr", "ev_no_cash_to_ebit_ttm",
)

# Official formulas: stock-mod#financial_indicators-value. These are quotients
# whose zero denominators can produce vendor +/-Inf, distinct from missing data.
# Keep an explicit whitelist: future fields must not be admitted by exclusion.
VALUATION_RATIO_FIELDS = (
    "pe_ratio_lyr", "pe_ratio_ttm", "ep_ratio_lyr", "ep_ratio_ttm",
    "pcf_ratio_total_lyr", "pcf_ratio_total_ttm", "pcf_ratio_lyr", "pcf_ratio_ttm",
    "cfp_ratio_lyr", "cfp_ratio_ttm", "pb_ratio_lyr", "pb_ratio_ttm", "pb_ratio_lf",
    "pb_ratio_1_lyr", "pb_ratio_1_ttm", "pb_ratio_1_lf", "book_to_market_ratio_lyr",
    "book_to_market_ratio_ttm", "book_to_market_ratio_lf", "dividend_yield_ttm",
    "peg_ratio_lyr", "peg_ratio_ttm", "ps_ratio_lyr", "ps_ratio_ttm",
    "sp_ratio_lyr", "sp_ratio_ttm", "ev_to_ebitda_lyr", "ev_to_ebitda_ttm",
    "ev_no_cash_to_ebit_lyr", "ev_no_cash_to_ebit_ttm",
)


def values(names: tuple[str, ...], comment: str) -> tuple[SourceColumn, ...]:
    return tuple(column(name, "Nullable(Float64)", comment) for name in names)


SHAREHOLDER_COLUMNS = DISCLOSURE_COLUMNS + (
    column("rank", "Int64", "源排名；不把排名变化当作源修订历史"),
    column("shareholder_name", "String", "源股东名称；身份键的一部分"),
    column("shareholder_attr", "Nullable(String)", "源股东属性"),
    column("shareholder_kind", "Nullable(String)", "源股东性质"),
    column("shareholder_type", "Nullable(String)", "源股东类型"),
) + values(("hold_percent_total", "hold_percent_float"), "源持股比例，百分数；分母定义保留米筐口径") + values(
    ("share_pledge", "share_freeze"), "源质押或冻结股数，股；NULL不补零"
) + SOURCE_TIME

MATRIX_SOURCES: dict[str, MatrixSource] = {
    "stock_turnover_rate": MatrixSource(
        "get_turnover_rate", "ricequant_stock_turnover_rate", "trading_date",
        DAILY_COLUMNS + values(("today", "week", "month", "year", "current_year"), "米筐换手率，百分数；保留各平均窗口定义"),
        DAILY_KEYS,
    ),
    "stock_shares": MatrixSource(
        "get_shares", "ricequant_stock_shares", "trading_date",
        DAILY_COLUMNS + values(("total", "circulation_a", "non_circulation_a", "total_a", "preferred_shares", "free_circulation"), "股本，股；SDK向交易日展开的当前权威值") + SOURCE_TIME,
        DAILY_KEYS, history_basis="source_current_sdk_daily_expanded",
    ),
    "stock_valuation": MatrixSource(
        "get_factor", "ricequant_stock_valuation", "trading_date",
        DAILY_COLUMNS + values(VALUATION_FIELDS, "米筐估值因子原值；比率不乘100，市值及EV单位元；不映射Tushare同名指标"),
        DAILY_KEYS, history_basis="source_current_vendor_factor",
        allow_infinite_fields=VALUATION_RATIO_FIELDS,
    ),
    "stock_connect": MatrixSource(
        "get_stock_connect", "ricequant_stock_connect", "trading_date",
        DAILY_COLUMNS + (
            column("shares_holding", "Nullable(Float64)", "源北向汇总持股数，股"),
            column("holding_ratio", "Nullable(Float64)", "源持股比例，百分数；分母与Tushare不可假定相同"),
            column("adjusted_holding_ratio", "Nullable(Float64)", "源调整后持股比例，百分数；不替代原比例"),
        ), DAILY_KEYS,
    ),
    "stock_securities_margin": MatrixSource(
        "get_securities_margin", "ricequant_stock_securities_margin", "trading_date",
        DAILY_COLUMNS + values(("margin_balance", "buy_on_margin_value", "margin_repayment", "short_balance", "total_balance"), "源融资融券金额，人民币元；沪深字段覆盖不同，NULL不推算") + values(
            ("short_balance_quantity", "short_sell_quantity", "short_repayment_quantity"), "源融券数量，股"
        ), DAILY_KEYS,
    ),
    "stock_holder_number": MatrixSource(
        "get_holder_number", "ricequant_stock_holder_number", "info_date",
        DISCLOSURE_COLUMNS + values(("share_holders", "a_share_holders"), "源股东户数，户；总户数与A股户数独立") + values(
            ("avg_circulation_share_holders", "avg_share_holders", "avg_a_share_holders"), "源户均持股数，股/户"
        ) + SOURCE_TIME,
        ("order_book_id", "info_date", "end_date"), rescan_days=365,
        history_basis="source_current_disclosure_dated", announcement=True,
    ),
    "stock_abnormal": MatrixSource(
        "get_abnormal_stocks", "ricequant_stock_abnormal", "trading_date",
        DAILY_COLUMNS + (
            column("event_key", "FixedString(32)", "由异动类型、窗口和原因形成的源事件身份键"),
            column("type", "String", "源异动类型代码"),
            column("abnormal_s_date", "Nullable(Date32)", "源异动窗口开始日"),
            column("abnormal_e_date", "Nullable(Date32)", "SDK返回的窗口截止日；3.8.1将其设为上榜日期"),
            column("reason", "Nullable(String)", "源上榜原因"),
            column("volume", "Nullable(Float64)", "异动窗口成交量，股"),
            column("total_turnover", "Nullable(Float64)", "异动窗口成交额，元"),
        ) + values(("change_rate", "turnover_rate", "amplitude", "deviation"), "保留米筐原比例尺度，不与Tushare百分数自动映射"),
        ("order_book_id", "trading_date", "event_key"),
        identity_fields=("type", "abnormal_s_date", "abnormal_e_date", "reason"), all_market=True,
    ),
    "stock_abnormal_detail": MatrixSource(
        "get_abnormal_stocks_detail", "ricequant_stock_abnormal_detail", "trading_date",
        DAILY_COLUMNS + (
            column("event_key", "FixedString(32)", "类型、方向、排名、机构和原因组成的源明细身份"),
            column("side", "String", "源买卖方向buy/sell/cum；cum不是买卖合计"),
            column("rank", "Int64", "源机构排名"),
            column("agency", "String", "源营业部名称"),
            column("type", "String", "源异动类型代码"),
            column("reason", "Nullable(String)", "源上榜原因"),
        ) + values(("buy_value", "sell_value"), "源机构买卖金额，人民币元；不加工净额"),
        ("order_book_id", "trading_date", "event_key"),
        identity_fields=("type", "side", "rank", "agency", "reason"),
    ),
    "stock_main_shareholder": MatrixSource(
        "get_main_shareholder(is_total=True)", "ricequant_stock_main_shareholder", "info_date",
        SHAREHOLDER_COLUMNS,
        ("order_book_id", "info_date", "end_date", "rank", "shareholder_name"),
        rescan_days=365, history_basis="source_current_disclosure_dated", announcement=True,
    ),
    "stock_main_floatholder": MatrixSource(
        "get_main_shareholder(is_total=False)", "ricequant_stock_main_floatholder", "info_date",
        SHAREHOLDER_COLUMNS,
        ("order_book_id", "info_date", "end_date", "rank", "shareholder_name"),
        rescan_days=365, history_basis="source_current_disclosure_dated", announcement=True,
    ),
}
