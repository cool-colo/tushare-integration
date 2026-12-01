import datetime
import json
import unittest
from types import SimpleNamespace
from unittest import mock

import pandas as pd

from tushare_integration.settings import TushareIntegrationSettings
from tushare_integration.db_engine import ClickhouseEngine
from tushare_integration.dwd import DWDManager
from tushare_integration.dws import (
    DWS_CLICKHOUSE_SEND_RECEIVE_TIMEOUT,
    DWS_CLICKHOUSE_QUERY_SETTINGS,
    DWSManager,
    FINANCIAL_FEATURE_COLUMNS,
    STOCK_CASHFLOW_QUARTER_FIELDS,
    STOCK_CASHFLOW_QUARTER_SOURCE,
    STOCK_FINANCIAL_INDICATOR_QUARTER_FIELDS,
    STOCK_FINANCIAL_INDICATOR_QUARTER_SOURCE,
    STOCK_INCOME_QUARTER_FIELDS,
    STOCK_INCOME_QUARTER_SOURCE,
)
from tushare_integration.manager import CrawlManager
from tushare_integration.spiders.index.quotes import IndexWeightSpider
from tushare_integration.spiders.stock.basic import STSpider
from tushare_integration.spiders.stock.financial import FinaMainBZSpider
from tushare_integration.spiders.stock.market import ShareFloatSpider
from tushare_integration.spiders.stock.special import CyqChipsSpider, ReportRCSpider


class DummyResponse:
    def __init__(self, payload, params=None):
        self.text = json.dumps(payload, ensure_ascii=False)
        self.meta = {"params": params or {}}


class DummySpiderSettings(SimpleNamespace):
    tushare_url = "https://api.tushare.pro"
    tushare_token = "token"

    def get_download_delay(self):
        return 0.25


class DummyDB:
    def __init__(self, responses):
        self.responses = responses
        self.queries = []

    def query_df(self, sql):
        self.queries.append(sql)
        return self.responses.pop(0)


class TushareResponseTest(unittest.TestCase):
    def _clickhouse_settings(self):
        return TushareIntegrationSettings(
            tushare_token="token",
            feishu_webhook="",
            database={
                "db_type": "clickhouse",
                "host": "localhost",
                "port": 8123,
                "user": "default",
                "password": "",
                "db_name": "default",
            },
        )

    def test_clickhouse_engine_applies_send_receive_timeout(self):
        settings = self._clickhouse_settings()

        with mock.patch("tushare_integration.db_engine.clickhouse_connect.get_client") as get_client:
            ClickhouseEngine(settings, send_receive_timeout=1200)

        self.assertEqual(get_client.call_args.kwargs["send_receive_timeout"], 1200)

    def test_clickhouse_create_table_adds_missing_schema_columns(self):
        settings = self._clickhouse_settings()
        schema = {
            "primary_key": [],
            "indexes": [],
            "columns": [
                {"name": "ts_code", "data_type": "str", "comment": "股票代码"},
                {"name": "st_type", "data_type": "str", "nullable": True, "comment": "类型"},
            ],
        }

        with mock.patch("tushare_integration.db_engine.clickhouse_connect.get_client") as get_client:
            client = get_client.return_value
            client.query_df.return_value = pd.DataFrame({"name": ["ts_code"]})
            engine = ClickhouseEngine(settings)

            engine.create_table("st_raw", schema)

        executed_sql = [call.args[0] for call in client.query.call_args_list]
        self.assertTrue(any("CREATE TABLE IF NOT EXISTS default.st_raw" in sql for sql in executed_sql))
        self.assertTrue(
            any(
                "ALTER TABLE `default`.`st_raw` ADD COLUMN IF NOT EXISTS `st_type` Nullable(String) COMMENT '类型'"
                in sql
                for sql in executed_sql
            )
        )

    def test_dws_clickhouse_sync_uses_extended_timeout(self):
        manager = object.__new__(DWSManager)
        manager.settings = self._clickhouse_settings()
        manager.db_engine = None
        db_engine = object()

        with mock.patch("tushare_integration.dws.DatabaseEngineFactory.create", return_value=db_engine) as create:
            self.assertIs(manager.get_db_engine(), db_engine)

        create.assert_called_once_with(
            manager.settings,
            clickhouse_send_receive_timeout=DWS_CLICKHOUSE_SEND_RECEIVE_TIMEOUT,
            clickhouse_query_settings=DWS_CLICKHOUSE_QUERY_SETTINGS,
        )

    def test_dws_stock_factor_wide_uses_asof_financial_join(self):
        manager = object.__new__(DWSManager)
        manager.settings = self._clickhouse_settings()

        sql = manager.render_sync_sql("dws_stock_factor_wide")

        self.assertIn("ASOF LEFT JOIN financial_indicator", sql)
        self.assertIn("price.available_trade_date >= financial_indicator.available_trade_date", sql)
        self.assertIn("financial_indicator_report_versions", sql)
        self.assertIn("financial_indicator_state_dates", sql)
        self.assertIn("src.update_flag DESC", sql)
        self.assertNotIn("financial_indicator.available_trade_date <= price.available_trade_date", sql)
        self.assertNotIn("available_trade_date <= price.available_trade_date", sql)
        self.assertNotIn("PARTITION BY price.instrument_id, price.event_date", sql)
        self.assertIn("AND event_date >= toDate32('2010-01-01')", sql)

    def test_dws_stock_factor_wide_uses_daily_sources_for_replaced_quote_metrics(self):
        manager = object.__new__(DWSManager)
        manager.settings = self._clickhouse_settings()

        sql = manager.render_sync_sql("dws_stock_factor_wide")

        self.assertIn("daily_basic.volume_ratio AS vol_ratio", sql)
        self.assertIn("daily_basic.turnover_rate AS turn_over", sql)
        self.assertIn("(price.high - price.low) / nullIf(price.pre_close, 0) * 100 AS swing", sql)
        self.assertIn("price.amount * 10 / nullIf(price.vol, 0) AS avg_price", sql)
        self.assertNotIn("quote_metrics.vol_ratio AS vol_ratio", sql)
        self.assertNotIn("quote_metrics.turn_over AS turn_over", sql)
        self.assertNotIn("quote_metrics.swing AS swing", sql)
        self.assertNotIn("quote_metrics.avg_price AS avg_price", sql)

    def test_dwd_financial_statements_use_effective_announcement_date(self):
        manager = object.__new__(DWDManager)
        manager.settings = self._clickhouse_settings()

        for table_name in (
            "dwd_stock_income",
            "dwd_stock_balance_sheet",
            "dwd_stock_cashflow",
        ):
            with self.subTest(table_name=table_name):
                sql = manager.render_sync_sql(table_name)
                self.assertIn("nullIf(src.f_ann_date, toDate32('1970-01-01'))", sql)
                self.assertIn("greatest(", sql)
                self.assertIn("ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING", sql)
                self.assertNotIn("o.cal_date >", sql)
                self.assertIn(
                    "calendar_map.calendar_date = src._calendar_lookup_date",
                    sql,
                )

    def test_direct_financial_statement_joins_use_only_normal_consolidated_reports(self):
        manager = object.__new__(DWSManager)
        manager.settings = self._clickhouse_settings()

        sql = manager.render_sync_sql("dws_stock_factor_wide")

        # Each ordinary statement CTE owns its own type=1 filter. This prevents
        # adjusted comparative and parent-company rows from entering LF fields.
        self.assertEqual(sql.count("AND src.report_type = '1'"), 3)
        self.assertGreaterEqual(sql.count("AND src.ann_date >= src.event_date"), 3)
        for cte_name in ("income", "balance_sheet", "cashflow"):
            self.assertIn(f"{cte_name}_report_versions AS (", sql)
            self.assertIn(f"{cte_name}_state_dates AS (", sql)

        # event_date is deliberately ordered first: a late correction to an
        # older period must not displace an already visible newer period.
        self.assertIn(
            "r.event_date DESC,\n                    r.available_trade_date DESC,",
            sql,
        )
        self.assertIn("r.f_ann_date DESC", sql)
        self.assertIn("r.update_flag DESC", sql)

    def test_dws_stock_factor_wide_includes_pit_adj_factor(self):
        manager = object.__new__(DWSManager)
        manager.settings = self._clickhouse_settings()

        sql = manager.render_sync_sql("dws_stock_factor_wide")
        spec = manager.load_spec("dws_stock_factor_wide")
        column_names = [column["name"] for column in spec["schema"]["columns"]]

        self.assertIn("adj_factor", column_names)
        self.assertIn("dwd_stock_adj_factor", manager.get_required_source_tables(spec))
        self.assertIn("FROM default.dwd_stock_adj_factor", sql)
        self.assertIn("LEFT JOIN adj_factor", sql)
        self.assertIn("adj_factor.event_date = price.event_date", sql)
        self.assertIn("coalesce(adj_factor.available_trade_date, price.available_trade_date)", sql)
        self.assertIn("adj_factor.adj_factor AS adj_factor", sql)
        self.assertIn("|', coalesce(adj_factor.source_batch_id, '')", sql)
        self.assertIn("|', coalesce(adj_factor.source_record_hash, '')", sql)
        self.assertNotIn("ASOF LEFT JOIN adj_factor", sql)

    def test_financial_source_and_dwd_schemas_include_requested_factor_fields(self):
        manager = object.__new__(DWDManager)
        requested_fields_by_table = {
            "dwd_stock_income": {
                "total_revenue",
                "revenue",
                "n_income",
                "n_income_attr_p",
                "compr_inc_attr_p",
                "compr_inc_attr_m_s",
                "oper_cost",
                "total_profit",
                "ebit",
                "ebitda",
                "admin_exp",
                "sell_exp",
                "fin_exp",
                "income_tax",
                "total_opcost",
            },
            "dwd_stock_balance_sheet": {
                "total_assets",
                "total_liab",
                "total_cur_liab",
                "total_cur_assets",
                "money_cap",
                "total_hldr_eqy_exc_min_int",
            },
            "dwd_stock_cashflow": {
                "c_inf_fr_operate_a",
                "st_cash_out_act",
                "stot_out_inv_act",
                "stot_inflows_inv_act",
                "stot_cash_in_fnc_act",
                "stot_cashout_fnc_act",
            },
            "dwd_stock_financial_indicator": {
                "assets_turn",
                "inv_turn",
                "ar_turn",
                "ebit",
                "ebitda",
            },
        }

        for table_name, requested_fields in requested_fields_by_table.items():
            spec = manager.load_spec(table_name)
            dwd_schema = manager.build_schema(spec)
            dwd_columns = {column["name"] for column in dwd_schema["columns"]}

            self.assertTrue(
                requested_fields.issubset(dwd_columns),
                f"{table_name} missing {sorted(requested_fields - dwd_columns)}",
            )

    def test_dws_stock_factor_wide_includes_financial_statement_sources(self):
        manager = object.__new__(DWSManager)
        manager.settings = self._clickhouse_settings()

        sql = manager.render_sync_sql("dws_stock_factor_wide")
        spec = manager.load_spec("dws_stock_factor_wide")
        column_names = {column["name"] for column in spec["schema"]["columns"]}
        requested_columns = {
            "assets_turn",
            "inv_turn",
            "ar_turn",
            "total_revenue",
            "revenue",
            "n_income",
            "n_income_attr_p",
            "compr_inc_attr_p",
            "compr_inc_attr_m_s",
            "oper_cost",
            "total_profit",
            "ebit",
            "ebitda",
            "admin_exp",
            "sell_exp",
            "fin_exp",
            "income_tax",
            "total_opcost",
            "total_assets",
            "total_liab",
            "total_cur_liab",
            "total_cur_assets",
            "money_cap",
            "total_hldr_eqy_exc_min_int",
            "c_inf_fr_operate_a",
            "st_cash_out_act",
            "stot_out_inv_act",
            "stot_inflows_inv_act",
            "stot_cash_in_fnc_act",
            "stot_cashout_fnc_act",
        }

        self.assertTrue(requested_columns.issubset(column_names))
        self.assertIn("dwd_stock_income", manager.get_required_source_tables(spec))
        self.assertIn("dws_stock_income_quarter", manager.get_required_source_tables(spec))
        self.assertIn("dwd_stock_balance_sheet", manager.get_required_source_tables(spec))
        self.assertIn("dwd_stock_cashflow", manager.get_required_source_tables(spec))
        self.assertIn("dws_stock_cashflow_quarter", manager.get_required_source_tables(spec))
        self.assertIn("FROM default.dwd_stock_income", sql)
        self.assertIn("FROM default.dwd_stock_balance_sheet", sql)
        self.assertIn("FROM default.dwd_stock_cashflow", sql)
        self.assertIn("ASOF LEFT JOIN income", sql)
        self.assertIn("ASOF LEFT JOIN balance_sheet", sql)
        self.assertIn("ASOF LEFT JOIN cashflow", sql)
        self.assertIn("price.available_trade_date >= income.available_trade_date", sql)
        self.assertIn("price.available_trade_date >= balance_sheet.available_trade_date", sql)
        self.assertIn("price.available_trade_date >= cashflow.available_trade_date", sql)
        self.assertIn("income.total_revenue AS total_revenue", sql)
        self.assertIn("balance_sheet.total_assets AS total_assets", sql)
        self.assertIn("cashflow.c_inf_fr_operate_a AS c_inf_fr_operate_a", sql)
        self.assertIn("financial_indicator.ocf_to_profit,", sql)
        self.assertIn("financial_indicator.event_date = income.event_date", sql)
        self.assertIn("financial_indicator.event_date = cashflow.event_date", sql)
        self.assertIn(
            "100.0 * cashflow.n_cashflow_act / nullIf(income.operate_profit, 0)",
            sql,
        )
        self.assertIn("|', coalesce(income.source_batch_id, '')", sql)
        self.assertIn("|', coalesce(balance_sheet.source_record_hash, '')", sql)
        self.assertIn("|', coalesce(cashflow.source_record_hash, '')", sql)

    def test_dws_stock_factor_wide_includes_single_quarter_financial_features(self):
        manager = object.__new__(DWSManager)
        manager.settings = self._clickhouse_settings()

        sql = manager.render_sync_sql("dws_stock_factor_wide")
        spec = manager.load_spec("dws_stock_factor_wide")
        column_names = {column["name"] for column in spec["schema"]["columns"]}
        feature_columns = {column for _, _, _, column in FINANCIAL_FEATURE_COLUMNS}
        requested_columns = {
            "revenue_ttm_0",
            "revenue_ttm_4",
            "n_income_lyr_1",
            "money_cap_mrq_0",
            "total_assets_mrq_4",
            "ebitda_ttm",
            "ebitda_lyr",
            "basic_eps_lyr_0",
            "total_assets_mrq_1",
            "interestdebt_lf",
            "working_capital_ttm",
            "profit_dedt_ttm_0",
            "volume_ratio",
            "assets_impair_loss",
            "ev_ttm",
        }

        self.assertEqual(len(feature_columns), len(FINANCIAL_FEATURE_COLUMNS))
        self.assertTrue(feature_columns.issubset(column_names))
        self.assertTrue(requested_columns.issubset(column_names))
        self.assertIn("income_quarter_features", sql)
        self.assertIn("cashflow_quarter_features", sql)
        self.assertIn("balance_sheet_quarter_features", sql)
        self.assertIn("financial_indicator_quarter_quarter_features", sql)
        self.assertIn("ASOF LEFT JOIN income_quarter_features", sql)
        self.assertIn("ASOF LEFT JOIN balance_sheet_annual_features", sql)
        self.assertIn("ASOF LEFT JOIN financial_indicator_quarter_annual_features", sql)
        self.assertIn("income_quarter_features.`revenue_ttm_0` AS `revenue_ttm_0`", sql)
        self.assertIn("income_annual_features.`n_income_lyr_1` AS `n_income_lyr_1`", sql)
        self.assertIn("balance_sheet_quarter_features.`money_cap_mrq_0` AS `money_cap_mrq_0`", sql)
        self.assertIn(
            "financial_indicator_quarter_quarter_features.`interestdebt_lf` AS `interestdebt_lf`",
            sql,
        )
        self.assertIn(
            "financial_indicator_quarter_quarter_features.`ebit_ttm` AS `ebit_ttm`",
            sql,
        )
        self.assertIn(
            "sumIf(`revenue`, report_offset >= 0 AND report_offset < 4)",
            sql,
        )
        self.assertIn(
            "avgIf(`total_assets`, report_offset >= 0 AND report_offset < 4)",
            sql,
        )
        self.assertIn(
            "avgIf(`interestdebt`, report_offset >= 0 AND report_offset < 4)",
            sql,
        )
        self.assertIn(
            "sumIf(`profit_dedt`, report_offset >= 0 AND report_offset < 4)",
            sql,
        )
        self.assertIn(
            "sumIf(`ebitda`, report_offset >= 0 AND report_offset < 4)",
            sql,
        )
        self.assertIn(
            "sumIf(`ebit`, report_offset >= 0 AND report_offset < 4)",
            sql,
        )
        self.assertIn(
            "financial_indicator_quarter_quarter_features.`ebitda_ttm` AS `ebitda_ttm`",
            sql,
        )
        self.assertIn(
            "financial_indicator_quarter_annual_features.`ebitda_lyr` AS `ebitda_lyr`",
            sql,
        )
        annual_start = sql.index("financial_indicator_quarter_annual_reports AS (")
        annual_end = sql.index("financial_indicator_quarter_annual_dates AS (", annual_start)
        annual_sql = sql[annual_start:annual_end]
        self.assertIn("FROM default.dwd_stock_financial_indicator src", annual_sql)
        self.assertIn("AND toMonth(src.event_date) = 12", annual_sql)
        self.assertNotIn("FROM default.dws_stock_financial_indicator_quarter src", annual_sql)

        quarter_start = sql.index("financial_indicator_quarter_quarter_reports AS (")
        quarter_end = sql.index("financial_indicator_quarter_quarter_dates AS (", quarter_start)
        quarter_sql = sql[quarter_start:quarter_end]
        self.assertIn("FROM default.dws_stock_financial_indicator_quarter src", quarter_sql)
        self.assertIn("daily_basic.`volume_ratio` AS `volume_ratio`", sql)
        self.assertIn(
            "`total_mv` * 10000 + `interestdebt_ttm` - `money_cap_ttm_0` AS `ev_ttm`",
            sql,
        )
        self.assertIn("|', coalesce(income_quarter_features.source_batch_id, '')", sql)
        self.assertIn("|', coalesce(cashflow_annual_features.source_record_hash, '')", sql)

    def test_dws_stock_financial_indicator_quarter_table_derives_requested_fields(self):
        manager = object.__new__(DWSManager)
        manager.settings = self._clickhouse_settings()

        sql = manager.render_sync_sql("dws_stock_financial_indicator_quarter")
        spec = manager.load_spec("dws_stock_financial_indicator_quarter")
        column_names = {column["name"] for column in spec["schema"]["columns"]}
        comments = {column["name"]: column["comment"] for column in spec["schema"]["columns"]}

        self.assertTrue(set(STOCK_FINANCIAL_INDICATOR_QUARTER_FIELDS).issubset(column_names))
        self.assertIn("profit_dedt", column_names)
        self.assertIn("ebit", column_names)
        self.assertIn("ebitda", column_names)
        self.assertEqual(manager.get_required_source_tables(spec), [STOCK_FINANCIAL_INDICATOR_QUARTER_SOURCE])
        self.assertIn("FROM default.dwd_stock_financial_indicator src", sql)
        self.assertIn("src.update_flag DESC", sql)
        self.assertIn("report_changes AS (", sql)
        self.assertIn("affected_quarters AS (", sql)
        self.assertIn("toMonth(src.event_date) IN (3, 6, 9, 12)", sql)
        self.assertIn("toQuarter(event_date) = 1", sql)
        self.assertIn("prev.event_date = curr.previous_event_date", sql)
        self.assertIn("`ebit` - `prev_ebit`", sql)
        self.assertIn("`ebitda` - `prev_ebitda`", sql)
        self.assertIn("`extra_item` - `prev_extra_item`", sql)
        self.assertIn("`fcfe` - `prev_fcfe`", sql)
        self.assertIn("`fcff` - `prev_fcff`", sql)
        self.assertIn("`profit_dedt` - `prev_profit_dedt`", sql)
        self.assertIn("toQuarter(event_date) = 1", sql)
        self.assertIn("curr.`ar_turn` AS `ar_turn`", sql)
        self.assertIn("当期累计值减上一季度累计值", comments["extra_item"])
        self.assertIn("当期累计值减上一季度累计值", comments["ebit"])
        self.assertIn("当期累计值减上一季度累计值", comments["ebitda"])
        self.assertIn("当期累计值减上一季度累计值", comments["profit_dedt"])
        self.assertIn("存量指标不做差分", comments["interestdebt"])
        self.assertIn("不可由累计值差分单季化", comments["ar_turn"])

    def test_dws_stock_income_and_cashflow_quarter_tables_derive_cumulative_reports(self):
        manager = object.__new__(DWSManager)
        manager.settings = self._clickhouse_settings()

        income_sql = manager.render_sync_sql("dws_stock_income_quarter")
        income_spec = manager.load_spec("dws_stock_income_quarter")
        income_columns = {column["name"] for column in income_spec["schema"]["columns"]}
        cashflow_sql = manager.render_sync_sql("dws_stock_cashflow_quarter")
        cashflow_spec = manager.load_spec("dws_stock_cashflow_quarter")
        cashflow_columns = {column["name"] for column in cashflow_spec["schema"]["columns"]}

        self.assertTrue(set(STOCK_INCOME_QUARTER_FIELDS).issubset(income_columns))
        self.assertEqual(manager.get_required_source_tables(income_spec), [STOCK_INCOME_QUARTER_SOURCE])
        self.assertIn("FROM default.dwd_stock_income src", income_sql)
        self.assertIn("src.report_type IN ('1', '4')", income_sql)
        self.assertIn("AND src.ann_date >= src.event_date", income_sql)
        self.assertIn("WHERE toQuarter(change.affected_event_date) != 4", income_sql)
        self.assertNotIn("src.report_type IN ('1', '3')", income_sql)
        self.assertIn("report_changes AS (", income_sql)
        self.assertIn("affected_quarters AS (", income_sql)
        self.assertIn("toLastDayOfMonth(addMonths(change.affected_event_date, 3))", income_sql)
        self.assertIn("WHERE r.available_trade_date <= a.state_available_trade_date", income_sql)
        self.assertIn("ASOF LEFT JOIN reports prev", income_sql)
        self.assertIn("curr.state_available_trade_date >= prev.available_trade_date", income_sql)
        self.assertIn("prev.event_date = curr.previous_event_date", income_sql)
        self.assertIn("`revenue` - `prev_revenue`", income_sql)
        self.assertIn("`diluted_eps` - `prev_diluted_eps`", income_sql)

        self.assertTrue(set(STOCK_CASHFLOW_QUARTER_FIELDS).issubset(cashflow_columns))
        self.assertEqual(manager.get_required_source_tables(cashflow_spec), [STOCK_CASHFLOW_QUARTER_SOURCE])
        self.assertIn("FROM default.dwd_stock_cashflow src", cashflow_sql)
        self.assertIn("src.report_type IN ('1', '4')", cashflow_sql)
        self.assertIn("AND src.ann_date >= src.event_date", cashflow_sql)
        self.assertIn("WHERE toQuarter(change.affected_event_date) != 4", cashflow_sql)
        self.assertIn("toLastDayOfMonth(addMonths(change.affected_event_date, 3))", cashflow_sql)
        self.assertNotIn("src.report_type IN ('1', '3')", cashflow_sql)
        self.assertIn("affected_quarters AS (", cashflow_sql)
        self.assertIn("prev.event_date = curr.previous_event_date", cashflow_sql)
        self.assertIn("`depr_fa_coga_dpba` - `prev_depr_fa_coga_dpba`", cashflow_sql)

    def test_parse_response_treats_common_no_data_message_as_empty_item(self):
        spider = CyqChipsSpider()
        response = DummyResponse(
            {
                "code": -2001,
                "msg": "抱歉，您查询的数据为空，请确认输入参数是否正确",
                "data": None,
            },
            params={"ts_code": "000001.SZ", "trade_date": "20180102"},
        )

        item = spider.parse_response(response)

        self.assertTrue(item["data"].empty)
        self.assertEqual(item["data"].columns.tolist(), ["ts_code", "trade_date", "price", "percent"])

    def test_parse_response_treats_generic_tushare_query_failure_as_empty_item(self):
        spider = CyqChipsSpider()
        response = DummyResponse(
            {
                "code": 50101,
                "msg": "查询数据失败，请确认参数！可以反馈管理员协助您排查问题",
                "data": None,
            },
            params={"ts_code": "832317.BJ", "trade_date": "20180102"},
        )

        item = spider.parse_response(response)

        self.assertTrue(item["data"].empty)
        self.assertEqual(item["data"].columns.tolist(), ["ts_code", "trade_date", "price", "percent"])

    def test_parse_response_still_raises_for_parameter_validation_errors(self):
        spider = CyqChipsSpider()
        response = DummyResponse(
            {
                "code": 50101,
                "msg": "参数校验失败, ts_code,trade_date至少输入一个参数",
                "data": None,
            }
        )

        with self.assertRaisesRegex(RuntimeError, "参数校验失败"):
            spider.parse_response(response)

    def test_parse_response_treats_success_without_data_payload_as_empty_item(self):
        spider = CyqChipsSpider()
        response = DummyResponse({"code": 0, "msg": "", "data": None})

        item = spider.parse_response(response)

        self.assertTrue(item["data"].empty)
        self.assertEqual(item["data"].columns.tolist(), ["ts_code", "trade_date", "price", "percent"])

    def test_manager_signal_description_includes_failure_message(self):
        class DummyFailure:
            value = RuntimeError("api failed")

        detail = CrawlManager.describe_signal({"signal": object(), "spider": None, "failure": DummyFailure()})

        self.assertIn("api failed", detail)

    def test_manager_does_not_raise_for_tushare_rate_limit_signal(self):
        class DummyFailure:
            value = RuntimeError("抱歉，您访问接口(cyq_chips)频率超限(200000次/天)")

        manager = object.__new__(CrawlManager)
        manager.signals = [{"signal": object(), "spider": None, "failure": DummyFailure()}]

        manager.raise_for_signal()

    def test_manager_still_raises_for_non_rate_limit_signal(self):
        class DummyFailure:
            value = RuntimeError("api failed")

        manager = object.__new__(CrawlManager)
        manager.signals = [{"signal": object(), "spider": None, "failure": DummyFailure()}]

        with self.assertRaisesRegex(RuntimeError, "api failed"):
            manager.raise_for_signal()

    def test_settings_apply_safety_ratio_to_auto_frequency(self):
        settings = TushareIntegrationSettings(
            tushare_token="token",
            tushare_point=5000,
            feishu_webhook="",
            database={
                "db_type": "clickhouse",
                "host": "localhost",
                "port": 8123,
                "user": "default",
                "password": "",
                "db_name": "default",
            },
        )

        self.assertEqual(settings.get_max_request_frequency(), 500)
        self.assertEqual(settings.get_effective_request_frequency(), 450)
        self.assertAlmostEqual(settings.get_settings()["DOWNLOAD_DELAY"], 60 / 450)

    def test_settings_preserve_manual_frequency_as_effective_frequency(self):
        settings = TushareIntegrationSettings(
            tushare_token="token",
            tushare_point=5000,
            tushare_max_concurrent_requests=400,
            tushare_rate_limit_ratio=0.5,
            feishu_webhook="",
            database={
                "db_type": "clickhouse",
                "host": "localhost",
                "port": 8123,
                "user": "default",
                "password": "",
                "db_name": "default",
            },
        )

        self.assertEqual(settings.get_max_request_frequency(), 400)
        self.assertEqual(settings.get_effective_request_frequency(), 400)
        self.assertAlmostEqual(settings.get_settings()["DOWNLOAD_DELAY"], 0.15)

    def test_request_with_requests_uses_shared_rate_limiter(self):
        spider = CyqChipsSpider()
        spider.spider_settings = DummySpiderSettings()
        response = DummyResponse(
            {
                "code": 0,
                "msg": "",
                "data": {
                    "fields": ["ts_code", "trade_date", "price", "percent"],
                    "items": [],
                },
            }
        )

        with (
            mock.patch("tushare_integration.spiders.tushare.TushareRequestRateLimiter.wait") as wait,
            mock.patch("tushare_integration.spiders.tushare.requests.post", return_value=response),
        ):
            spider.request_with_requests({"ts_code": "000001.SZ"})

        wait.assert_called_once_with(0.25)

    def test_request_with_requests_retries_rate_limit_response(self):
        spider = CyqChipsSpider()
        spider.spider_settings = DummySpiderSettings(retry_times=1, retry_delay=1)
        rate_limited_response = DummyResponse({"code": 40201, "msg": "频率超限", "data": None})
        success_response = DummyResponse(
            {
                "code": 0,
                "msg": "",
                "data": {
                    "fields": ["ts_code", "trade_date", "price", "percent"],
                    "items": [],
                },
            }
        )

        with (
            mock.patch("tushare_integration.spiders.tushare.TushareRequestRateLimiter.wait"),
            mock.patch(
                "tushare_integration.spiders.tushare.requests.post",
                side_effect=[rate_limited_response, success_response],
            ) as post,
            mock.patch("tushare_integration.spiders.tushare.time.sleep") as sleep,
        ):
            spider.request_with_requests({"ts_code": "000001.SZ"})

        self.assertEqual(post.call_count, 2)
        sleep.assert_called_once_with(60)

    def test_cyq_chips_uses_latest_trade_date_by_default(self):
        spider = CyqChipsSpider()
        spider.progress_store = mock.Mock()
        spider.progress_store.get_completed_windows.return_value = []
        spider.progress_store.get_pending_windows.return_value = []
        spider.progress_store.get_last_attempts.return_value = {}
        spider.spider_settings = DummySpiderSettings(database=SimpleNamespace(db_name="default"))
        fake_db = DummyDB(
            [
                pd.DataFrame({"latest_trade_date": [pd.Timestamp("2026-05-08")]}),
                pd.DataFrame({"trade_date": pd.to_datetime(["2026-05-11"])}),
            ]
        )

        trade_dates = spider.get_missing_trade_dates(fake_db, "000565.SZ")

        self.assertEqual(trade_dates["trade_date"].dt.strftime("%Y%m%d").tolist(), ["20260511"])
        self.assertIn("trade_date > '2026-05-08'", fake_db.queries[-1])
        self.assertNotIn("NOT IN", fake_db.queries[-1])

    def test_cyq_chips_can_opt_into_gap_backfill(self):
        spider = CyqChipsSpider()
        spider.progress_store = mock.Mock()
        spider.progress_store.get_completed_windows.return_value = []
        spider.progress_store.get_pending_windows.return_value = []
        spider.progress_store.get_last_attempts.return_value = {}
        spider.spider_settings = DummySpiderSettings(database=SimpleNamespace(db_name="default"))
        spider.custom_settings = spider.custom_settings | {"BACKFILL_GAPS": True}
        fake_db = DummyDB([pd.DataFrame({"trade_date": pd.to_datetime(["2022-05-24"])})])

        trade_dates = spider.get_missing_trade_dates(fake_db, "000565.SZ")

        self.assertEqual(trade_dates["trade_date"].dt.strftime("%Y%m%d").tolist(), ["20220524"])
        self.assertIn("trade_date NOT IN", fake_db.queries[-1])

    def test_cyq_chips_bounds_missing_dates_to_listing_window(self):
        spider = CyqChipsSpider()
        spider.progress_store = mock.Mock()
        spider.progress_store.get_completed_windows.return_value = []
        spider.progress_store.get_pending_windows.return_value = []
        spider.progress_store.get_last_attempts.return_value = {}
        spider.spider_settings = DummySpiderSettings(database=SimpleNamespace(db_name="default"))
        fake_db = DummyDB(
            [
                pd.DataFrame({"latest_trade_date": [pd.NaT]}),
                pd.DataFrame({"trade_date": pd.to_datetime(["2021-12-15"])}),
            ]
        )

        trade_dates = spider.get_missing_trade_dates(
            fake_db,
            "832317.BJ",
            list_date=pd.Timestamp("2020-07-27"),
            delist_date=pd.Timestamp("2022-04-26"),
        )

        self.assertEqual(trade_dates["trade_date"].dt.strftime("%Y%m%d").tolist(), ["20211215"])
        self.assertIn("trade_date >= '2020-07-27'", fake_db.queries[-1])
        self.assertIn("trade_date <= '2022-04-26'", fake_db.queries[-1])

    def test_cyq_chips_start_requests_uses_current_stock_code(self):
        spider = CyqChipsSpider()
        spider.progress_store = mock.Mock()
        spider.progress_store.get_completed_windows.return_value = []
        spider.progress_store.get_pending_windows.return_value = []
        spider.progress_store.get_last_attempts.return_value = {}
        spider.spider_settings = DummySpiderSettings(database=SimpleNamespace(db_name="default"))
        fake_db = DummyDB(
            [
                pd.DataFrame(
                    {
                        "ts_code": ["000001.SZ"],
                        "list_date": [pd.Timestamp("1991-04-03")],
                        "delist_date": [pd.NaT],
                    }
                ),
                pd.DataFrame({"latest_trade_date": [pd.Timestamp("2026-05-08")]}),
                pd.DataFrame({"trade_date": pd.to_datetime(["2026-05-11"])}),
            ]
        )

        with mock.patch.object(spider, "get_db_engine", return_value=fake_db):
            requests = list(spider.start_requests())

        request_params = [json.loads(request.body.decode("utf-8"))["params"] for request in requests]
        self.assertEqual(
            request_params,
            [{"ts_code": "000001.SZ", "start_date": "20260511", "end_date": "20260511", "limit": 6000, "offset": 0}],
        )

    def test_cyq_chips_chunks_trade_dates_into_range_requests(self):
        spider = CyqChipsSpider()
        spider.progress_store = mock.Mock()
        spider.progress_store.get_completed_windows.return_value = []
        spider.progress_store.get_pending_windows.return_value = []
        spider.progress_store.get_last_attempts.return_value = {}
        spider.spider_settings = DummySpiderSettings(
            database=SimpleNamespace(db_name="default"),
            cyq_chips_request_chunk_trade_days=2,
        )
        fake_db = DummyDB(
            [
                pd.DataFrame(
                    {
                        "ts_code": ["000001.SZ"],
                        "list_date": [pd.Timestamp("1991-04-03")],
                        "delist_date": [pd.NaT],
                    }
                ),
                pd.DataFrame({"latest_trade_date": [pd.Timestamp("2026-05-08")]}),
                pd.DataFrame(
                    {"trade_date": pd.to_datetime(["2026-05-11", "2026-05-12", "2026-05-13"])}
                ),
            ]
        )

        with mock.patch.object(spider, "get_db_engine", return_value=fake_db):
            requests = list(spider.start_requests())

        request_params = [json.loads(request.body.decode("utf-8"))["params"] for request in requests]
        self.assertEqual(
            request_params,
            [
                {"ts_code": "000001.SZ", "start_date": "20260511", "end_date": "20260512", "limit": 6000, "offset": 0},
            ],
        )

    def test_cyq_chips_respects_per_run_request_cap(self):
        spider = CyqChipsSpider()
        spider.progress_store = mock.Mock()
        spider.progress_store.get_completed_windows.return_value = []
        spider.progress_store.get_pending_windows.return_value = []
        spider.progress_store.get_last_attempts.return_value = {}
        spider.spider_settings = DummySpiderSettings(
            database=SimpleNamespace(db_name="default"),
            cyq_chips_request_chunk_trade_days=1,
            cyq_chips_max_requests_per_run=1,
        )
        fake_db = DummyDB(
            [
                pd.DataFrame(
                    {
                        "ts_code": ["000001.SZ"],
                        "list_date": [pd.Timestamp("1991-04-03")],
                        "delist_date": [pd.NaT],
                    }
                ),
                pd.DataFrame({"latest_trade_date": [pd.Timestamp("2026-05-08")]}),
                pd.DataFrame({"trade_date": pd.to_datetime(["2026-05-11", "2026-05-12"])}),
            ]
        )

        with mock.patch.object(spider, "get_db_engine", return_value=fake_db):
            requests = list(spider.start_requests())

        request_params = [json.loads(request.body.decode("utf-8"))["params"] for request in requests]
        self.assertEqual(
            request_params,
            [{"ts_code": "000001.SZ", "start_date": "20260511", "end_date": "20260511", "limit": 6000, "offset": 0}],
        )

    def test_cyq_chips_primary_key_preserves_price_buckets(self):
        spider = CyqChipsSpider()

        self.assertEqual(spider.schema["primary_key"], ["ts_code", "trade_date", "price"])

    def test_report_rc_primary_key_preserves_report_forecast_rows(self):
        spider = ReportRCSpider()

        self.assertEqual(
            spider.schema["primary_key"],
            [
                "ts_code",
                "report_date",
                "org_name",
                "report_title",
                "author_name",
                "quarter",
                "report_type",
                "classify",
                "create_time",
            ],
        )

    def test_st_schema_uses_tushare_st_type_field(self):
        spider = STSpider()

        self.assertEqual(spider.schema["primary_key"], ["ts_code", "pub_date", "imp_date", "st_type"])
        self.assertIn("st_type", [column["name"] for column in spider.schema["columns"]])
        self.assertNotIn("st_tpye", [column["name"] for column in spider.schema["columns"]])

    def test_fina_mainbz_primary_key_preserves_business_items(self):
        spider = FinaMainBZSpider()

        self.assertEqual(spider.schema["primary_key"], ["ts_code", "end_date", "bz_code", "bz_item", "update_flag"])
        self.assertEqual(
            [column["name"] for column in spider.schema["columns"]],
            [
                "ts_code",
                "end_date",
                "bz_item",
                "bz_code",
                "bz_sales",
                "bz_profit",
                "bz_cost",
                "curr_type",
                "update_flag",
            ],
        )

    def test_share_float_primary_key_preserves_shareholder_rows(self):
        spider = ShareFloatSpider()

        self.assertEqual(
            spider.schema["primary_key"],
            [
                "ts_code",
                "ann_date",
                "float_date",
                "holder_name",
                "share_type",
                "float_share",
                "float_ratio",
            ],
        )

    def test_share_float_start_requests_enables_pagination(self):
        spider = ShareFloatSpider()
        spider.spider_settings = DummySpiderSettings(database=SimpleNamespace(db_name="default"))
        fake_db = DummyDB([pd.DataFrame({"ts_code": ["688795.SH"]})])

        with mock.patch.object(spider, "get_db_engine", return_value=fake_db):
            requests = list(spider.start_requests())

        request_params = json.loads(requests[0].body.decode("utf-8"))["params"]
        self.assertEqual(
            request_params,
            {"ts_code": "688795.SH", "offset": 0, "limit": ShareFloatSpider.PAGE_LIMIT},
        )

    def test_share_float_parse_fetches_all_pages(self):
        spider = ShareFloatSpider()
        spider.PAGE_LIMIT = 2
        spider.spider_settings = DummySpiderSettings(database=SimpleNamespace(db_name="default"))
        fields = ["ts_code", "ann_date", "float_date", "float_share", "float_ratio", "holder_name", "share_type"]
        first_page = [
            ["688795.SH", "20260829", "20260907", 100, 0.1, "holder-a", "type-a"],
            ["688795.SH", "20260829", "20260907", 200, 0.2, "holder-b", "type-a"],
        ]
        final_page = {
            "data": pd.DataFrame(
                [["688795.SH", "20260529", "20260605", 300, 0.3, "holder-c", "type-b"]],
                columns=fields,
            )
        }
        response = DummyResponse(
            {"code": 0, "msg": "", "data": {"fields": fields, "items": first_page}},
            params={"ts_code": "688795.SH", "offset": 0, "limit": 2},
        )

        with mock.patch.object(spider, "request_with_requests", return_value=final_page) as request_page:
            item = spider.parse(response)

        self.assertEqual(len(item["data"]), 3)
        self.assertEqual(item["data"]["holder_name"].tolist(), ["holder-a", "holder-b", "holder-c"])
        request_page.assert_called_once_with(
            params={"ts_code": "688795.SH", "offset": 2, "limit": 2}
        )

    def test_index_weight_start_requests_uses_documented_monthly_index_code_params(self):
        spider = IndexWeightSpider()
        spider.spider_settings = DummySpiderSettings(database=SimpleNamespace(db_name="default"))
        fake_db = DummyDB(
            [
                pd.DataFrame({"row_count": [0], "latest_trade_date": [pd.NaT]}),
                pd.DataFrame(
                    {
                        "ts_code": ["399300.SZ"],
                        "base_date": [pd.to_datetime("2004-12-31")],
                        "list_date": [pd.to_datetime("2015-04-16")],
                        "exp_date": [pd.to_datetime("1970-01-01")],
                    }
                ),
            ]
        )

        with mock.patch.object(spider, "get_db_engine", return_value=fake_db):
            with mock.patch.object(spider, "get_request_end_date", return_value=datetime.date(2015, 5, 31)):
                requests = list(spider.start_requests())

        self.assertEqual(len(requests), 2)
        request_params = [json.loads(request.body.decode("utf-8"))["params"] for request in requests]
        self.assertEqual(
            request_params,
            [
                {"index_code": "399300.SZ", "start_date": "20150401", "end_date": "20150430"},
                {"index_code": "399300.SZ", "start_date": "20150501", "end_date": "20150531"},
            ],
        )
        self.assertNotIn("offset", request_params[0])
        self.assertNotIn("limit", request_params[0])

    def test_index_weight_parse_returns_current_response_data_without_pagination(self):
        spider = IndexWeightSpider()
        response = DummyResponse(
            {
                "code": 0,
                "msg": "",
                "data": {
                    "fields": ["index_code", "con_code", "trade_date", "weight"],
                    "items": [
                        ["399300.SZ", "000001.SZ", "20200101", 1.0],
                        ["399300.SZ", "000002.SZ", "20200101", 2.0],
                    ],
                },
            }
        )

        item = spider.parse(response)

        self.assertEqual(
            item["data"].to_dict("records"),
            [
                {"index_code": "399300.SZ", "con_code": "000001.SZ", "trade_date": "20200101", "weight": 1.0},
                {"index_code": "399300.SZ", "con_code": "000002.SZ", "trade_date": "20200101", "weight": 2.0},
            ],
        )


if __name__ == "__main__":
    unittest.main()
