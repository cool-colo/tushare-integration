"""Pinned rqdatac 3.8.1 consensus contracts; vendor-native values only."""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json

from ricequant_integration.matrix_sources import SourceColumn

INDICATOR = "stock_consensus_indicator"
COMP = "stock_consensus_comp_indicators"
END_BOUNDARY_POLICY = "inclusive_shanghai_day_v2"
INDICATOR_FIELDS = (
    "net_profit_t",
    "net_profit_t1",
    "net_profit_t2",
    "revenue_t",
    "revenue_t1",
    "revenue_t2",
    "net_asset_t",
    "net_asset_t1",
    "net_asset_t2",
    "cash_from_operating_activities_t",
    "cash_from_operating_activities_t1",
    "cash_from_operating_activities_t2",
    "profit_from_operation_t",
    "profit_from_operation_t1",
    "profit_from_operation_t2",
    "cost_of_goods_sold_t",
    "cost_of_goods_sold_t1",
    "cost_of_goods_sold_t2",
    "profit_before_tax_t",
    "profit_before_tax_t1",
    "profit_before_tax_t2",
    "ebit_t",
    "ebit_t1",
    "ebit_t2",
    "operating_revenue_per_share_t",
    "operating_revenue_per_share_t1",
    "operating_revenue_per_share_t2",
    "eps_t",
    "eps_t1",
    "eps_t2",
    "bps_t",
    "bps_t1",
    "bps_t2",
    "share_cap_chg_date",
    "report_main_id",
    "grade_coef",
    "targ_price",
    "ebitda_t",
    "ebitda_t1",
    "ebitda_t2",
    "profit_res_t",
    "profit_res_t1",
    "profit_res_t2",
    "operate_cash_flow_per_share_t",
    "operate_cash_flow_per_share_t1",
    "operate_cash_flow_per_share_t2",
    "profit_chg_t",
    "profit_chg_t1",
    "profit_chg_t2",
    "grade_chg_t",
    "grade_chg_t1",
    "grade_chg_t2",
    "targ_price_chg_t",
    "targ_price_chg_t1",
    "targ_price_chg_t2",
    "chg_reason_t",
    "chg_reason_t1",
    "chg_reason_t2",
    "create_time",
    "summary",
)
INDICATOR_TEXT_FIELDS = (
    "share_cap_chg_date",
    "report_main_id",
    "chg_reason_t",
    "chg_reason_t1",
    "chg_reason_t2",
    "create_time",
    "summary",
)
COMP_FIELDS = (
    "comp_operating_revenue_t",
    "comp_con_operating_revenue_t1",
    "comp_con_operating_revenue_t2",
    "comp_con_operating_revenue_t3",
    "comp_con_operating_revenue_ftm",
    "comp_net_profit_t",
    "comp_con_net_profit_t1",
    "comp_con_net_profit_t2",
    "comp_con_net_profit_t3",
    "comp_con_net_profit_ftm",
    "comp_eps_t",
    "comp_con_eps_t1",
    "comp_con_eps_t2",
    "comp_con_eps_t3",
    "comp_net_asset_t",
    "comp_con_net_asset_t1",
    "comp_con_net_asset_t2",
    "comp_con_net_asset_t3",
    "comp_con_net_asset_ftm",
    "comp_cash_flow_t",
    "comp_con_cash_flow_t1",
    "comp_con_cash_flow_t2",
    "comp_con_cash_flow_t3",
    "comp_con_cash_flow_ftm",
    "comp_roe_t",
    "comp_con_roe_t1",
    "comp_con_roe_t2",
    "comp_con_roe_t3",
    "comp_con_roe_ftm",
    "comp_pe_t",
    "comp_con_pe_t1",
    "comp_con_pe_t2",
    "comp_con_pe_t3",
    "comp_con_pe_ftm",
    "comp_ps_t",
    "comp_con_ps_t1",
    "comp_con_ps_t2",
    "comp_con_ps_t3",
    "comp_con_ps_ftm",
    "comp_pb_t",
    "comp_con_pb_t1",
    "comp_con_pb_t2",
    "comp_con_pb_t3",
    "comp_con_pb_ftm",
    "comp_peg",
    "comp_operating_revenue_growth_ratio_t",
    "comp_con_operating_revenue_growth_ratio_t1",
    "comp_con_operating_revenue_growth_ratio_t2",
    "comp_con_operating_revenue_growth_ratio_t3",
    "comp_con_operating_revenue_growth_ratio_ftm",
    "comp_net_profit_growth_ratio_t",
    "comp_con_net_profit_growth_ratio_t1",
    "comp_con_net_profit_growth_ratio_t2",
    "comp_con_net_profit_growth_ratio_t3",
    "comp_con_net_profit_growth_ratio_ftm",
    "con_grd_coef",
    "con_targ_price",
    "comp_con_eps_ftm",
    "ty_profit_t1",
    "ty_profit_t2",
    "ty_profit_t3",
    "ty_profit_ftm",
    "ty_eps_t1",
    "ty_eps_t2",
    "ty_eps_t3",
    "ty_eps_ftm",
)
COMP3_FIELDS = (
    "comp_con_net_profit_t1",
    "comp_con_net_profit_t2",
    "comp_con_net_profit_t3",
    "comp_con_operating_revenue_t1",
    "comp_con_operating_revenue_t2",
    "comp_con_operating_revenue_t3",
    "comp_con_cash_flow_t1",
    "comp_con_cash_flow_t2",
    "comp_con_cash_flow_t3",
    "comp_con_eps_t1",
    "comp_con_eps_t2",
    "comp_con_eps_t3",
    "comp_con_eps_ftm",
    "con_targ_price",
)
IDENTITY_FIELDS = ("institute", "report_title", "author", "data_source", "report_main_id")
SOURCE_TIMES = ("rice_create_tm", "create_tm", "create_time")
DATE_RULES = ("rice_create_tm", "rpt_dt")


def select_report_ranges(values):
    if isinstance(values, (str, int)):
        raise ValueError("consensus report ranges must be a list")
    result = tuple(values)
    if not result or any(type(v) is not int or v not in (0, 3) for v in result) or len(set(result)) != len(result):
        raise ValueError("select distinct consensus report ranges from 0 and 3")
    return tuple(sorted(result))


def col(name, kind, comment="源字段；保留米筐原值，不与Tushare互补"):
    return SourceColumn(name, kind, comment)


@dataclass(frozen=True)
class ConsensusSource:
    api_name: str
    table: str
    date_column: str
    keys: tuple[str, ...]
    columns: tuple[SourceColumn, ...]

    def fields(self, report_range=0):
        return INDICATOR_FIELDS if self.api_name.endswith("get_indicator") else COMP_FIELDS if report_range == 0 else COMP3_FIELDS

    @property
    def partition(self):
        return f"toYYYYMM({self.date_column})"

    def contract_hash(self, axis, report_range):
        return hashlib.sha256(json.dumps([
            self.api_name, axis, report_range, self.keys,
            [(c.name, c.sql_type) for c in self.columns],
            "returned_keys_current_values_null_inf_v1",
        ], sort_keys=True).encode()).hexdigest()


_time_type = "Nullable(DateTime64(6, 'Asia/Shanghai'))"
_indicator_columns = (
    col("order_book_id", "String"), col("report_date", "Date32", "源研报发布日期"),
    col("fiscal_year", "UInt32", "源研报基准年份；不按查询日期推算"),
    col("report_key", "FixedString(64)", "机构、标题、作者、类型、主要股票/行业代码形成的身份摘要"),
    col("institute", "String"), col("report_title", "String"), col("author", "Nullable(String)"),
    col("data_source", "Nullable(UInt8)", "0公司报告，1行业报告；不替代米筐来源标签"),
    col("rice_create_tm", _time_type, "2022-06-09之前源由create_tm填充；不是研报公开时间"),
    col("create_tm", _time_type, "数据商入库时间，不是公开时间"),
) + tuple(col(name,
    "Nullable(Date32)" if name == "share_cap_chg_date" else _time_type if name == "create_time"
    else "Nullable(String)" if name in INDICATOR_TEXT_FIELDS else "Nullable(Float64)",
) for name in INDICATOR_FIELDS)
_comp_columns = (
    col("report_range", "UInt8", "独立下载的0或3口径；禁止跨口径补值"),
    col("order_book_id", "String"), col("trading_date", "Date32", "源日频一致预期观察日"),
    col("report_year_t", "Nullable(UInt32)", "最近年报年度，不按交易日推算"),
    col("rice_create_tm", _time_type), col("create_tm", _time_type),
) + tuple(col(name, "Nullable(Float64)") for name in COMP_FIELDS)

CONSENSUS_SOURCES = {
    INDICATOR: ConsensusSource("consensus.get_indicator", "ricequant_" + INDICATOR, "report_date",
        ("order_book_id", "report_date", "fiscal_year", "report_key"), _indicator_columns),
    COMP: ConsensusSource("consensus.get_comp_indicators", "ricequant_" + COMP, "trading_date",
        ("report_range", "order_book_id", "trading_date"), _comp_columns),
}

