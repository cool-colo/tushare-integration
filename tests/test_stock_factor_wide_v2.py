import unittest

from tushare_integration.dws import (
    DWSManager,
    STOCK_FACTOR_WIDE_V2_BASE_SQL,
    V2_CALCULATED_FACTOR_COLUMNS,
    V2_FINANCIAL_FEATURE_COLUMNS,
)
from tushare_integration import v2_direct_scalars as direct


class StockFactorWideV2Test(unittest.TestCase):
    def setUp(self):
        self.manager = DWSManager()

    def test_v2_catalog_includes_requested_scalar_extensions(self):
        columns = {column for _, _, _, column in V2_FINANCIAL_FEATURE_COLUMNS}
        self.assertEqual(len(columns), 1784)
        self.assertEqual(len(V2_CALCULATED_FACTOR_COLUMNS), 28)
        self.assertTrue({f"interestdebt_mrq_{i}" for i in range(9)} <= columns)
        self.assertTrue({f"interestdebt_ttm_{i}" for i in range(9)} <= columns)
        self.assertTrue({f"interestdebt_lyr_{i}" for i in range(5)} <= columns)
        self.assertNotIn("interestdebt_lf", columns)
        self.assertIn("non_cur_liab_due_1y_mrq_0", columns)
        self.assertNotIn("non_cur_liab_due_1y_mrq_8", columns)
        self.assertTrue({"fin_exp_int_exp_mrq_0", "fin_exp_int_exp_mrq_4"} <= columns)
        self.assertNotIn("fin_exp_int_exp_mrq_1", columns)

    def test_direct_fields_use_separate_exact_slot_sets_and_keep_market_st_calendar(self):
        spec = self.manager.load_spec("dws_stock_factor_wide_v2")
        columns = [c["name"] for c in spec["schema"]["columns"]]
        manifest_names = {item["name"] for item in direct.FIELDS}
        self.assertEqual(len(manifest_names), 239)
        self.assertEqual(len(columns), len(set(columns)))
        self.assertTrue(manifest_names <= set(columns))
        self.assertNotIn("share_repurchase_amount_lyr_0", columns)
        self.assertNotIn("analyst_np_consensus_pre_annual_announcement", columns)
        sql = self.manager.render_sync_sql("dws_stock_factor_wide_v2", instrument_ids=["stock:000001.SZ"])
        self.assertIn("ARRAY JOIN range(16) AS report_offset", sql)
        self.assertIn("ARRAY JOIN [13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23]", sql)
        self.assertIn("FROM default.dwd_stock_st AS whole_market", sql)
        self.assertIn("AND src.report_type IN ('2', '3')", sql)

    def test_direct_fir_and_tushare_fields_use_matching_report_sources(self):
        ctes, columns, aliases = self.manager._render_v2_direct_financial("default")
        groups = (
            (
                "direct_fina_indicator_native_short_quarter",
                "dwd_stock_financial_indicator",
                [*(f"roe_mrq_{i}" for i in range(8)), *(f"roa_mrq_{i}" for i in range(8))],
            ),
            (
                "direct_fina_indicator_annual_annual",
                "dwd_stock_financial_indicator",
                ["depreciation_amortization_lyr_0", "depreciation_amortization_lyr_1"],
            ),
            ("direct_income_short_quarter", "dws_stock_income_quarter", [f"operate_profit_mrq_{i}" for i in (2, 3, 6, 7)]),
            ("direct_balancesheet_short_quarter", "dwd_stock_balance_sheet", ["contract_liab_mrq_7", "contract_liab_mrq_8"]),
        )
        for prefix, table, names in groups:
            with self.subTest(prefix=prefix):
                alias = f"{prefix}_features"
                self.assertIn(alias, aliases)
                reports = ctes.split(f"{prefix}_reports AS (", 1)[1].split(f"{prefix}_dates AS (", 1)[0]
                self.assertIn(f"FROM default.{table} src", reports)
                self.assertIn("src.instrument_id IN (SELECT arrayJoin(instruments) FROM direct_bounds)", reports)
                for name in names:
                    self.assertEqual(columns[name], f"{alias}.`{name}`")
        native = ctes.split("direct_fina_indicator_native_short_quarter_reports AS (", 1)[1]
        reports, features = native.split("direct_fina_indicator_native_short_quarter_dates AS (", 1)
        self.assertIn("AND toMonth(src.event_date) IN (3, 6, 9, 12)", reports)
        self.assertIn("AND src.ann_date >= src.event_date", reports)
        self.assertIn("ARRAY JOIN [0, 1, 2, 3, 4, 5, 6, 7] AS report_offset", features)
        self.assertIn("anyIf(`q_roe`, report_offset = 7 AND report_exists = 1) AS `roe_mrq_7`", features)
        self.assertIn("anyIf(`q_npta`, report_offset = 7 AND report_exists = 1) AS `roa_mrq_7`", features)

    def test_v2_schema_keeps_raw_tushare_ttm_fields_and_groups_prefixes(self):
        spec = self.manager.load_spec("dws_stock_factor_wide_v2")
        names = [column["name"] for column in spec["schema"]["columns"]]
        for raw_column in ("pe_ttm", "ps_ttm", "dv_ttm"):
            self.assertIn(raw_column, names)
        self.assertNotIn("ebit_ttm", names)
        self.assertNotIn("working_capital_lf", names)

        expected = (
            [f"interestdebt_mrq_{i}" for i in range(9)]
            + [f"interestdebt_ttm_{i}" for i in range(9)]
            + [f"interestdebt_lyr_{i}" for i in range(5)]
        )
        start = names.index("interestdebt_mrq_0")
        self.assertEqual(names[start : start + len(expected)], expected)

    def test_v2_sql_uses_fixed_slots_and_distinguishes_period_and_field_missingness(self):
        sql = self.manager.render_sync_sql("dws_stock_factor_wide_v2")
        self.assertIn("FROM default.dwd_stock_eod_price", sql)
        self.assertNotIn("FROM default.dws_stock_factor_wide\n", sql)
        self.assertIn("toStartOfQuarter(addDays(available_trade_date, 1))", sql)
        self.assertIn(
            "addDays(addMonths(toStartOfQuarter(addDays(available_trade_date, 1)), "
            "-3 * toInt32(report_offset)), -1)",
            sql,
        )
        self.assertNotIn(
            "addMonths(addDays(toStartOfQuarter(addDays(available_trade_date, 1)), -1)",
            sql,
        )
        self.assertIn("ARRAY JOIN range(16) AS report_offset", sql)
        self.assertIn("countIf(report_offset >= 0 AND report_offset < 4 AND report_exists = 1) = 4", sql)
        self.assertIn("countIf(report_offset >= 0 AND report_offset < 4 AND `revenue` IS NOT NULL)", sql)
        self.assertIn("/ countIf(report_offset >= 0 AND report_offset < 4 AND `revenue` IS NOT NULL) * 4", sql)
        self.assertIn("/ countIf(report_offset >= 0 AND report_offset < 4 AND `total_assets` IS NOT NULL)", sql)

    def test_v1_rendering_remains_on_visible_report_ordering(self):
        sql = self.manager.render_sync_sql("dws_stock_factor_wide")
        self.assertIn("ORDER BY report_period DESC", sql)
        self.assertIn("countIf(report_offset >= 0 AND report_offset < 4 AND `revenue` IS NOT NULL) = 4", sql)
        self.assertNotIn("stock_factor_wide_v2", sql)

    def test_v2_dependencies_are_independent_from_old_wide(self):
        spec = self.manager.load_spec("dws_stock_factor_wide_v2")
        sources = self.manager.get_required_source_tables(spec)
        self.assertNotIn("dws_stock_factor_wide", sources)
        self.assertIn("dwd_stock_eod_price", sources)
        self.assertIn("dwd_stock_balance_sheet", sources)
        self.assertIn("dws_stock_income_quarter", sources)

    def test_v2_base_sql_projects_only_columns_used_downstream(self):
        base_sql = STOCK_FACTOR_WIDE_V2_BASE_SQL.read_text(encoding="utf-8")
        rendered_sql = self.manager.render_sync_sql("dws_stock_factor_wide_v2")
        for sql in (base_sql, rendered_sql):
            self.assertNotIn("SELECT *", sql)
            self.assertNotIn("src.*", sql)
        self.assertIn("src.source_record_hash", base_sql)
        self.assertIn("price.source_batch_id", base_sql)

    def test_v2_uses_daily_sources_for_replaced_quote_metrics(self):
        sql = self.manager.render_sync_sql("dws_stock_factor_wide_v2")

        self.assertIn("daily_basic.volume_ratio AS vol_ratio", sql)
        self.assertIn("daily_basic.turnover_rate AS turn_over", sql)
        self.assertIn("(price.high - price.low) / nullIf(price.pre_close, 0) * 100 AS swing", sql)
        self.assertIn("price.amount * 10 / nullIf(price.vol, 0) AS avg_price", sql)
        self.assertNotIn("quote_metrics.vol_ratio AS vol_ratio", sql)
        self.assertNotIn("quote_metrics.turn_over AS turn_over", sql)
        self.assertNotIn("quote_metrics.swing AS swing", sql)
        self.assertNotIn("quote_metrics.avg_price AS avg_price", sql)

    def test_v2_fills_missing_ocf_to_profit_from_same_report_period(self):
        sql = self.manager.render_sync_sql("dws_stock_factor_wide_v2")

        self.assertIn("src.operate_profit", sql)
        self.assertIn("src.n_cashflow_act", sql)
        self.assertIn("financial_indicator.ocf_to_profit,", sql)
        self.assertIn("financial_indicator.event_date = income.event_date", sql)
        self.assertIn("financial_indicator.event_date = cashflow.event_date", sql)
        self.assertIn(
            "100.0 * cashflow.n_cashflow_act / nullIf(income.operate_profit, 0)",
            sql,
        )

    def test_v2_calculates_only_on_financial_and_calendar_change_dates(self):
        sql = self.manager.render_sync_sql("dws_stock_factor_wide_v2")
        self.assertIn("FROM balance_sheet_quarter_reports\n    UNION DISTINCT", sql)
        self.assertIn("min(p.available_trade_date) AS available_trade_date", sql)
        self.assertIn("FROM default.dwd_stock_eod_price", sql)
        self.assertIn("SETTINGS max_insert_threads = 1, max_compress_block_size = 65536", sql)

    def test_build_resource_limits_apply_only_to_v2_including_tmp_targets(self):
        limits = {
            "max_local_read_bandwidth": 100 * 1024 * 1024,
            "max_local_write_bandwidth": 100 * 1024 * 1024,
            "max_bytes_before_external_group_by": 2 * 1024**3,
            "max_bytes_before_external_sort": 2 * 1024**3,
        }
        for table_name in self.manager.list_tables():
            with self.subTest(table=table_name):
                sql = self.manager.render_sync_sql(table_name)
                if table_name == "dws_stock_factor_wide_v2":
                    settings_sql = sql.rsplit("\nSETTINGS ", 1)[1]
                    self.assertNotIn("max_threads", settings_sql)
                    self.assertNotIn("max_memory_usage", settings_sql)
                    for setting, value in limits.items():
                        self.assertIn(f"{setting} = {value}", settings_sql)
                else:
                    for setting in limits:
                        self.assertNotIn(setting, sql)

        tmp_sql = self.manager.render_sync_sql(
            "dws_stock_factor_wide_v2", target_table_name="dws_stock_factor_wide_v2_tmp"
        )
        self.assertIn("INSERT INTO default.dws_stock_factor_wide_v2_tmp", tmp_sql)
        self.assertNotIn("max_threads", tmp_sql.rsplit("\nSETTINGS ", 1)[1])
        self.assertNotIn("max_memory_usage", tmp_sql.rsplit("\nSETTINGS ", 1)[1])
        for setting, value in limits.items():
            self.assertIn(f"{setting} = {value}", tmp_sql.rsplit("\nSETTINGS ", 1)[1])

    def test_v2_trial_scopes_stock_history_and_preserves_full_index_snapshots(self):
        sql = self.manager.render_sync_sql(
            "dws_stock_factor_wide_v2", instrument_ids=["stock:000001.SZ", "stock:600519.SH"]
        )
        self.assertIn("FROM v2_scope_dwd_stock_eod_price", sql)
        self.assertIn("FROM v2_scope_dwd_stock_research_report r", sql)
        self.assertIn("FROM v2_scope_dwd_stock_income src", sql)
        self.assertIn("FROM v2_scope_dws_stock_income_quarter src", sql)
        self.assertIn("WHERE instrument_id IN ('stock:000001.SZ', 'stock:600519.SH')", sql)
        self.assertIn("WHERE concat('stock:', ts_code) IN ('stock:000001.SZ', 'stock:600519.SH')", sql)
        self.assertIn("FROM default.dwd_index_weight WHERE index_code = '000906.SH'", sql)
        self.assertNotIn("v2_scope_dwd_index_weight", sql)
        self.assertNotIn("v2_scope_dwd_index_eod_price", sql)
        self.assertIn("FROM default.dwd_trade_calendar", sql)
        self.assertNotIn("FROM default.trade_cal", sql)
        self.assertNotIn("v2_scope_dwd_trade_calendar", sql)
        self.assertNotIn("SELECT *", sql)
        # Source lineage must still name the original physical inputs.
        self.assertIn("default.dwd_stock_research_report", sql)

    def test_trial_scopes_are_rejected_for_other_builders_or_when_empty(self):
        with self.assertRaisesRegex(ValueError, "only for dws_stock_factor_wide_v2"):
            self.manager.render_sync_sql("dws_stock_income_quarter", instrument_ids=["stock:000001.SZ"])
        with self.assertRaisesRegex(ValueError, "at least one instrument"):
            self.manager.render_sync_sql("dws_stock_factor_wide_v2", instrument_ids=[])

    def test_batched_sql_uses_one_stock_list_and_fixed_dates(self):
        sql = self.manager.render_sync_sql(
            "dws_stock_factor_wide_v2", instrument_ids=["stock:000001.SZ", "stock:600519.SH"],
            fixed_dates={"first_cutoff": "2010-01-05", "last_cutoff": "2026-12-02",
                         "first_day": "2010-01-04", "last_day": "2026-12-01"},
            build_time_ms=1796200000000,
        )
        self.assertEqual(sql.count("stock:000001.SZ"), 1)
        self.assertIn("WHERE instrument_id IN (v2_batch_instruments)", sql)
        bounds = sql.split("\ndirect_bounds AS (", 1)[1].split("\n),", 1)[0]
        self.assertIn("toDate32('2010-01-05') AS first_cutoff", bounds)
        self.assertIn("toDate32('2026-12-01') AS last_day", bounds)
        self.assertIn("v2_batch_instruments AS instruments", bounds)
        self.assertIn("fromUnixTimestamp64Milli(1796200000000) AS `build_time`", sql)
        self.assertIn("FROM default.dwd_stock_st AS whole_market", sql)
        self.assertIn("FROM default.dwd_index_weight WHERE index_code = '000906.SH'", sql)


if __name__ == "__main__":
    unittest.main()
