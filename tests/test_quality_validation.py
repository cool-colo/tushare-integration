import json
import unittest
from datetime import date
from unittest import mock

import pandas as pd
from typer.testing import CliRunner

from tushare_integration import commands
from tushare_integration.dwd import DWDManager, FAR_FUTURE_TS_SQL
from tushare_integration.quality import (
    DWD_EVENT_ROW_COUNT,
    DqcManager,
    QualityManager,
    QualityValidationError,
    ValidationResult,
    ValidationRule,
    _FactorExpressionReferenceEvaluator,
)
from tushare_integration.settings import TushareIntegrationSettings


class DummyDB:
    def __init__(self):
        self.inserts = []
        self.created_tables = []

    def create_table(self, table_name, schema):
        self.created_tables.append(table_name)

    def insert(self, table_name, schema, data):
        self.inserts.append((table_name, data.copy()))

    def query_df(self, sql):
        return pd.DataFrame({"issue_count": [0]})

    def query(self, sql):
        return None


class DqcSqlDB(DummyDB):
    def __init__(self):
        super().__init__()
        self.queries = []

    def query_df(self, sql):
        self.queries.append(sql)
        return pd.DataFrame(
            {
                "issue_count": [0],
                "checked_count": [100],
                "observed_value": [100.0],
            }
        )


class DqcMetricDB(DummyDB):
    def __init__(self):
        super().__init__()
        self.queries = []

    def query_df(self, sql):
        self.queries.append(sql)
        if "uniqExact(instrument_id)" in sql:
            return pd.DataFrame(
                {
                    "trade_date": [pd.Timestamp("2026-05-25").date()],
                    "row_count": [100],
                    "instrument_count": [100],
                    "max_available_trade_date_day": [20000.0],
                    "max_build_time_ts": [1770000000.0],
                }
            )
        return pd.DataFrame()


class DqcFactorCrossCheckDB(DummyDB):
    def __init__(self, actual_value=0.1):
        super().__init__()
        self.queries = []
        self.actual_value = actual_value

    def query_df(self, sql):
        self.queries.append(sql)
        if "actual_value" in sql:
            return pd.DataFrame({"actual_value": [self.actual_value]})
        if "dws_stock_factor_wide_matrix" in sql and "arrayElement" in sql:
            return pd.DataFrame(
                {
                    "instrument_id": ["stock:300119.SZ"],
                    "trade_date": [pd.Timestamp("2026-05-25").date()],
                    "source_code": ["300119.SZ"],
                    "factor_id": ["a158_vsumn30"],
                }
            )
        if "dws_stock_factor_wide" in sql:
            return pd.DataFrame(
                {
                    "trade_date": pd.to_datetime(
                        ["2026-05-20", "2026-05-21", "2026-05-22", "2026-05-25"]
                    ).date,
                    "volume": [10.0, 8.0, 11.0, 7.0],
                }
            )
        return pd.DataFrame()


class QualityValidationTest(unittest.TestCase):
    def _settings(self, quality=None):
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
            quality=quality or {"mode": "warn_only", "create_result_tables": False},
        )

    def test_skip_mode_records_bypass_without_running_rules(self):
        db = DummyDB()
        manager = QualityManager(settings=self._settings(), db_engine=db)

        with mock.patch.object(manager, "run_rules") as run_rules:
            run = manager.validate_publish(
                layer="dwd",
                table_name="dwd_stock_eod_price",
                target_table_name="dwd_stock_eod_price_tmp",
                stage="pre_dwd_publish",
                skip_validation=True,
            )

        run_rules.assert_not_called()
        self.assertEqual(run.mode, "skip")
        self.assertEqual(run.status, "SKIPPED")
        self.assertEqual(db.inserts[0][0], "dq_validation_run")

    def test_warn_only_records_failures_but_does_not_raise(self):
        db = DummyDB()
        manager = QualityManager(settings=self._settings(), db_engine=db)
        failure = ValidationResult(
            rule_id="market_ohlc_consistency",
            severity="BLOCKER",
            status="FAIL",
            issue_count=2,
            description="bad ohlc",
            total_count=40,
            issue_rate=0.05,
        )

        with mock.patch.object(manager, "run_rules", return_value=[failure]):
            run = manager.validate_publish(
                layer="dwd",
                table_name="dwd_stock_eod_price",
                target_table_name="dwd_stock_eod_price_tmp",
                stage="pre_dwd_publish",
                mode="warn_only",
            )

        self.assertEqual(run.status, "FAIL")
        self.assertFalse(run.should_block)
        self.assertEqual(db.inserts[1][0], "dq_validation_result")
        result_insert = db.inserts[1][1]
        self.assertEqual(result_insert["total_count"].iloc[0], 40)
        self.assertEqual(result_insert["issue_rate"].iloc[0], 0.05)

    def test_strict_blocks_on_blocker_failure(self):
        db = DummyDB()
        manager = QualityManager(settings=self._settings(), db_engine=db)
        failure = ValidationResult(
            rule_id="dwd_single_open_version",
            severity="BLOCKER",
            status="FAIL",
            issue_count=1,
            description="duplicate open version",
        )

        with mock.patch.object(manager, "run_rules", return_value=[failure]):
            with self.assertRaises(QualityValidationError):
                manager.validate_publish(
                    layer="dwd",
                    table_name="dwd_stock_eod_price",
                    target_table_name="dwd_stock_eod_price_tmp",
                    stage="pre_dwd_publish",
                    mode="strict",
                )

    def test_table_mode_overrides_global_mode(self):
        manager = QualityManager(
            settings=self._settings(
                {
                    "mode": "strict",
                    "table_modes": {"dwd_stock_financial_indicator": "skip"},
                    "create_result_tables": False,
                }
            ),
            db_engine=DummyDB(),
        )

        self.assertEqual(manager.resolve_mode("dwd", "dwd_stock_financial_indicator"), "skip")
        self.assertEqual(manager.resolve_mode("dwd", "dwd_stock_eod_price"), "strict")

    def test_strict_margin_balance_warning_allows_publication(self):
        manager = QualityManager(settings=self._settings(), db_engine=DummyDB())
        warning = ValidationResult(
            rule_id="margin_total_balance_reconciliation", severity="WARN", status="FAIL",
            issue_count=1, description="total balance mismatch",
        )
        with mock.patch.object(manager, "run_rules", return_value=[warning]):
            run = manager.validate_publish(
                layer="dwd", table_name="dwd_stock_margin_trading",
                target_table_name="dwd_stock_margin_trading_tmp", stage="pre_dwd_publish",
            )

        self.assertEqual((run.mode, run.status), ("strict", "FAIL"))
        self.assertFalse(run.should_block)

    def test_margin_tables_default_to_strict(self):
        manager = QualityManager(
            settings=self._settings({"dwd_mode": "warn_only", "create_result_tables": False}),
            db_engine=DummyDB(),
        )
        tables = ("dwd_stock_margin_trading", "dwd_ricequant_stock_securities_margin")
        for table in tables:
            with self.subTest(table=table):
                self.assertEqual(manager.resolve_mode("dwd", table), "strict")
                self.assertEqual(manager.resolve_mode("dwd", table, override_mode="warn_only"), "warn_only")

        self.assertEqual(manager.resolve_mode("dwd", "dwd_stock_eod_price"), "warn_only")
        manager.settings.quality.table_modes[tables[0]] = "warn_only"
        self.assertEqual(manager.resolve_mode("dwd", tables[0]), "warn_only")
        self.assertEqual(manager.resolve_mode("dwd", tables[1]), "strict")

        margin_rules = {rule.rule_id: rule.severity for rule in manager.list_rules("dwd", tables[0])}
        self.assertNotIn("margin_nonnegative_fields", margin_rules)
        self.assertEqual(margin_rules["margin_total_balance_reconciliation"], "WARN")

    def test_dwd_event_row_requirement_follows_normal_validation_modes(self):
        required_date = date(2026, 12, 16)
        table = "dwd_stock_margin_trading"
        for rows, mode, status, published in (
            (0, None, "FAIL", False),
            (2, None, "FAIL", False),
            (3, None, "FAIL", False),
            (4, None, "PASS", True),
            (0, "warn_only", "FAIL", True),
            (0, "skip", "SKIPPED", True),
        ):
            with self.subTest(rows=rows, mode=mode):
                manager = DWDManager.__new__(DWDManager)
                manager.settings = self._settings()
                manager.db_engine = mock.Mock()
                manager.db_engine.query_df.return_value = pd.DataFrame({"count": [rows]})
                with (
                    mock.patch.object(manager, "ensure_source_tables"),
                    mock.patch.object(manager, "_replace_clickhouse_table_from_tmp") as publish,
                    mock.patch.object(QualityManager, "run_rules", return_value=[]),
                ):
                    event_options = dict(require_event_date=required_date, require_event_rows_over=3)
                    if published:
                        run = manager.sync_table(table, validation_mode=mode, **event_options)
                        publish.assert_called_once_with(table, table + "_tmp")
                    else:
                        with self.assertRaises(QualityValidationError) as raised:
                            manager.sync_table(table, validation_mode=mode, **event_options)
                        run = raised.exception.run
                        publish.assert_not_called()

                self.assertEqual(run.status, status)
                if mode == "skip":
                    manager.db_engine.query_df.assert_not_called()
                    self.assertEqual(run.results, [])
                    continue
                manager.db_engine.query_df.assert_called_once()
                sql = manager.db_engine.query_df.call_args.args[0]
                self.assertIn(f"FROM default.{table}_tmp", sql)
                self.assertIn("event_date = '2026-12-16' AND sys_to = toDateTime64(", sql)
                result, = run.results
                self.assertEqual((result.rule_id, result.severity, result.status), (DWD_EVENT_ROW_COUNT, "BLOCKER", status))
                self.assertEqual(result.message, f"event_date=2026-12-16 rows={rows} required_rows_over=3")

    def test_ricequant_dwd_counts_only_open_rows_in_the_formal_target_date(self):
        manager = DWDManager.__new__(DWDManager)
        manager.settings = self._settings()
        manager.db_engine = mock.Mock()
        target = date(2026, 12, 11)
        with mock.patch("tushare_integration.db_engine.clickhouse_connect.get_client") as connect:
            self.assertIsNone(manager.count_target_rows("dwd_ricequant_fund_holding", target))
            self.assertIsNone(manager.count_target_rows("dwd_ricequant_stock_consensus_indicator", target))
            connect.assert_not_called()
            client = connect.return_value
            client.query.return_value.first_row = (3540,)
            self.assertEqual(manager.count_target_rows("dwd_ricequant_stock_securities_margin", target), 3540)
        config = manager.settings.database
        connect.assert_called_once_with(
            host=config.host, port=config.port, username=config.user, password=config.password, database=config.db_name,
            apply_server_timezone=True, connect_timeout=2, send_receive_timeout=12, query_retries=0,
            autogenerate_session_id=False,
        )
        client.query.assert_called_once_with(
            "SELECT count() FROM `default`.`dwd_ricequant_stock_securities_margin` WHERE event_date = '2026-12-11' "
            f"AND sys_to = {FAR_FUTURE_TS_SQL} "
            "SETTINGS max_execution_time = 10, timeout_before_checking_execution_speed = 0, timeout_overflow_mode = 'throw'"
        )
        client.close.assert_called_once_with()
        self.assertEqual(manager.db_engine.mock_calls, [])

    def test_ricequant_earnings_count_by_disclosure_not_period_end(self):
        manager = DWDManager.__new__(DWDManager)
        manager.settings = self._settings()
        with mock.patch("tushare_integration.db_engine.clickhouse_connect.get_client") as connect:
            client = connect.return_value
            client.query.return_value.first_row = (0,)
            for api in ("performance_forecast", "current_performance"):
                table = f"dwd_ricequant_stock_{api}"
                self.assertEqual(manager.count_target_rows(table, date(2026, 12, 11)), 0)
                self.assertIn(f"WHERE info_date = '2026-12-11' AND sys_to = {FAR_FUTURE_TS_SQL}", client.query.call_args.args[0])

    def test_dwd_count_timeout_keeps_success_and_existing_date_proof(self):
        table = "dwd_ricequant_stock_securities_margin"
        target = date(2026, 12, 11)
        manager = mock.Mock()
        manager.sync_table.return_value.results = [
            ValidationResult(
                rule_id=DWD_EVENT_ROW_COUNT, severity="BLOCKER", status="PASS",
                issue_count=0, description="target date coverage",
            ),
        ]
        manager.count_target_rows.side_effect = TimeoutError("timeout")
        with mock.patch.object(commands, "DWDManager", return_value=manager):
            result = CliRunner().invoke(commands.dwd_app, [
                "sync", table, "--require-event-date", str(target), "--require-event-rows-over", "2832",
                "--report-target-date", str(target),
            ])
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertEqual(json.loads(result.output), {
            "verified_target_date": str(target),
            "target_row_count": {"date": str(target), "status": "unavailable"},
        })
        self.assertEqual(manager.method_calls, [
            mock.call.sync_table(
                table, validation_mode=None, skip_validation=False,
                require_event_date=target, require_event_rows_over=2832,
            ),
            mock.call.count_target_rows(table, target),
        ])

    def test_calendar_requires_continuous_open_versions_before_publication(self):
        manager = DWDManager.__new__(DWDManager)
        manager.settings = self._settings()
        manager.db_engine = mock.Mock()
        manager.db_engine.query_df.return_value = pd.DataFrame()
        with (
            mock.patch.object(manager, "ensure_source_tables"),
            mock.patch.object(manager, "_replace_clickhouse_table_from_tmp") as publish,
        ):
            with self.assertRaisesRegex(RuntimeError, "Invalid SSE calendar coverage"):
                manager.sync_table("dwd_trade_calendar", require_event_date=date(2026, 12, 17))
            publish.assert_not_called()
        sql = manager.db_engine.query_df.call_args.args[0]
        self.assertIn("exchange = 'SSE' AND sys_to =", sql)
        self.assertIn("countIf(event_date = '2026-12-17') = 1", sql)
        self.assertIn("uniqExact(event_date)", sql)

    def test_calendar_basic_checks_cannot_be_skipped_without_a_target(self):
        manager = DWDManager.__new__(DWDManager)
        manager.settings = self._settings()
        manager.db_engine = mock.Mock()
        manager.db_engine.query_df.return_value = pd.DataFrame()
        with (
            mock.patch.object(manager, "ensure_source_tables"),
            mock.patch.object(manager, "_replace_clickhouse_table_from_tmp") as publish,
            self.assertRaisesRegex(RuntimeError, "Invalid SSE calendar coverage"),
        ):
            manager.sync_table("dwd_trade_calendar", skip_validation=True)
        publish.assert_not_called()

    def test_sync_all_checks_calendar_before_dependents(self):
        manager = DWDManager.__new__(DWDManager)
        tables = ["dwd_ci_industry_member", "dwd_trade_calendar"]
        with (
            mock.patch.object(manager, "list_tables", return_value=tables),
            mock.patch.object(manager, "sync_table", side_effect=RuntimeError("invalid calendar")) as sync,
            self.assertRaisesRegex(RuntimeError, "invalid calendar"),
        ):
            manager.sync_all()
        sync.assert_called_once_with("dwd_trade_calendar", validation_mode=None, skip_validation=False)

    def test_stock_limit_does_not_publish_without_the_required_event_date(self):
        table = "dwd_stock_limit"
        manager = DWDManager.__new__(DWDManager)
        manager.settings = self._settings()
        manager.db_engine = mock.Mock()
        manager.db_engine.query_df.return_value = pd.DataFrame()
        with (
            mock.patch.object(manager, "ensure_source_tables"),
            mock.patch.object(manager, "_replace_clickhouse_table_from_tmp") as publish,
        ):
            with self.assertRaisesRegex(RuntimeError, "has no data for 2026-12-17; publication aborted"):
                manager.sync_table(table, validation_mode="warn_only", require_event_date=date(2026, 12, 17))
            publish.assert_not_called()
        manager.db_engine.query_df.assert_called_once_with(
            "SELECT 1 FROM default.dwd_stock_limit_tmp WHERE event_date = '2026-12-17' LIMIT 1"
        )

    def test_daily_price_requires_event_rows_before_replacing_formal_table(self):
        table = "dwd_stock_eod_price"
        required_date = date(2026, 12, 17)
        ohlc_failure = ValidationResult(
            rule_id="market_ohlc_consistency", severity="BLOCKER", status="FAIL",
            issue_count=2, description="invalid OHLC relationship",
        )
        for rows, mode, published in (
            (0, "warn_only", False),
            (4460, "warn_only", False),
            (4461, "warn_only", True),
            (4460, "skip", False),
            (4461, "skip", True),
        ):
            with self.subTest(rows=rows, mode=mode):
                manager = DWDManager.__new__(DWDManager)
                manager.settings = self._settings()
                manager.db_engine = mock.Mock()
                manager.db_engine.query_df.return_value = pd.DataFrame({"count": [rows]})
                event_options = dict(require_event_date=required_date, require_event_rows_over=4460)
                with (
                    mock.patch.object(manager, "ensure_source_tables"),
                    mock.patch.object(manager, "_replace_clickhouse_table_from_tmp") as publish,
                    mock.patch.object(QualityManager, "run_rules", return_value=[ohlc_failure]) as rules,
                    mock.patch.object(QualityManager, "_record_run") as record,
                ):
                    if published:
                        manager.sync_table(table, validation_mode=mode, **event_options)
                        publish.assert_called_once_with(table, table + "_tmp")
                    else:
                        with self.assertRaisesRegex(RuntimeError, rf"rows={rows} required_rows_over=4460"):
                            manager.sync_table(table, validation_mode=mode, **event_options)
                        publish.assert_not_called()

                manager.db_engine.query_df.assert_called_once()
                record.assert_called_once()
                run = record.call_args.args[0]
                self.assertEqual(run.mode, mode)
                if mode == "skip":
                    rules.assert_not_called()
                    self.assertEqual(run.status, "SKIPPED" if published else "FAIL")
                else:
                    rules.assert_called_once()
                    self.assertEqual(run.status, "FAIL")
                self.assertEqual(run.results[-1].rule_id, DWD_EVENT_ROW_COUNT)
                self.assertEqual(run.results[-1].status, "PASS" if published else "FAIL")

    def test_run_rules_computes_total_count_and_issue_rate(self):
        db = DummyDB()
        db.query_df = mock.Mock(return_value=pd.DataFrame({"issue_count": [5]}))
        manager = QualityManager(settings=self._settings(), db_engine=db)
        rule = ValidationRule(
            rule_id="demo_rule",
            description="demo",
            severity="WARN",
            issue_count_sql="SELECT 5 AS issue_count",
        )

        with (
            mock.patch.object(manager, "build_rules", return_value=[rule]),
            mock.patch.object(manager, "checked_count", return_value=100),
        ):
            result = manager.run_rules("dwd", "dwd_stock_eod_price")[0]

        self.assertEqual(result.total_count, 100)
        self.assertEqual(result.issue_count, 5)
        self.assertEqual(result.issue_rate, 0.05)

    def test_validation_result_schema_includes_total_count_and_issue_rate(self):
        manager = QualityManager(settings=self._settings(), db_engine=DummyDB())

        columns = {
            column["name"]: column
            for column in manager._metadata_table_schemas()["dq_validation_result"]["columns"]
        }

        self.assertIn("total_count", columns)
        self.assertIn("issue_rate", columns)
        self.assertTrue(columns["issue_rate"]["nullable"])

    def test_dwd_market_rules_include_business_checks(self):
        manager = QualityManager(settings=self._settings(), db_engine=DummyDB())

        rule_ids = {
            rule.rule_id
            for rule in manager.list_rules(
                layer="dwd",
                table_name="dwd_stock_eod_price",
                target_table_name="dwd_stock_eod_price_tmp",
            )
        }

        self.assertIn("market_ohlc_consistency", rule_ids)
        self.assertIn("market_positive_prices_when_traded", rule_ids)
        self.assertIn("dwd_single_open_version", rule_ids)

    def test_dwd_stock_limit_schema_and_rules(self):
        dwd = DWDManager.__new__(DWDManager)
        dwd.settings = self._settings()
        dwd.db_engine = None

        self.assertIn("dwd_stock_limit", dwd.list_tables())
        spec = dwd.load_spec("dwd_stock_limit")
        schema = dwd.build_schema(spec)
        columns = {column["name"] for column in schema["columns"]}
        for expected in ("up_limit", "down_limit", "pre_close", "instrument_id", "event_date"):
            self.assertIn(expected, columns)

        sql = dwd.render_sync_sql("dwd_stock_limit", target_table_name="dwd_stock_limit_tmp")
        self.assertIn("stk_limit_raw", sql)
        self.assertIn("stock:", sql)

        manager = QualityManager(settings=self._settings(), db_engine=DummyDB())
        rules = {
            rule.rule_id: rule
            for rule in manager.list_rules(
                layer="dwd",
                table_name="dwd_stock_limit",
                target_table_name="dwd_stock_limit_tmp",
            )
        }
        self.assertIn("stock_limit_positive_prices", rules)
        self.assertIn("stock_limit_up_not_below_down", rules)
        self.assertIn("stock_limit_brackets_pre_close", rules)
        # trade-date keyed → scoped to rows since 2010
        self.assertIn(
            "event_date >= toDate32('2010-01-01')",
            rules["stock_limit_positive_prices"].issue_count_sql,
        )
        positive_prices_sql = rules["stock_limit_positive_prices"].issue_count_sql
        self.assertIn(
            "up_limit = 99999.99",
            positive_prices_sql,
        )
        self.assertIn("exchange = 'BJ'", positive_prices_sql)
        self.assertNotIn("instrument_id =", positive_prices_sql)
        self.assertNotIn("instrument_type =", positive_prices_sql)
        self.assertIn(
            "NOT (pre_close = 0 AND event_date < toDate32('2020-01-01'))",
            positive_prices_sql,
        )
        self.assertNotIn(
            "up_limit = 99999.99",
            rules["stock_limit_up_not_below_down"].issue_count_sql,
        )

    def test_checked_count_sql_uses_trade_date_scope(self):
        manager = QualityManager(settings=self._settings(), db_engine=DummyDB())

        dwd_sql = manager.checked_count_sql(
            layer="dwd",
            table_name="dwd_stock_eod_price",
            target_table_name="dwd_stock_eod_price_tmp",
        )
        dws_sql = manager.checked_count_sql(
            layer="dws",
            table_name="dws_stock_factor_wide",
            target_table_name="dws_stock_factor_wide_tmp",
        )
        ods_sql = manager.checked_count_sql(layer="ods", table_name="daily", target_table_name="daily")

        self.assertIn("event_date >= toDate32('2010-01-01')", dwd_sql)
        self.assertIn("trade_date >= toDate32('2010-01-01')", dws_sql)
        self.assertNotIn("2010-01-01", ods_sql)

    def test_market_ohlc_consistency_only_checks_active_price_rows(self):
        manager = QualityManager(settings=self._settings(), db_engine=DummyDB())

        rules = {
            rule.rule_id: rule
            for rule in manager.list_rules(
                layer="dwd",
                table_name="dwd_future_eod_price",
                target_table_name="dwd_future_eod_price_tmp",
            )
        }

        self.assertIn("vol > 0 OR open > 0 OR high > 0 OR low > 0", rules["market_ohlc_consistency"].issue_count_sql)
        self.assertIn("high < low OR high < open OR high < close", rules["market_ohlc_consistency"].issue_count_sql)

    def test_dwd_trade_rules_are_limited_to_rows_since_2010(self):
        manager = QualityManager(settings=self._settings(), db_engine=DummyDB())

        rules = {
            rule.rule_id: rule
            for rule in manager.list_rules(
                layer="dwd",
                table_name="dwd_stock_eod_price",
                target_table_name="dwd_stock_eod_price_tmp",
            )
        }

        self.assertIn("event_date >= toDate32('2010-01-01')", rules["row_count_nonzero"].issue_count_sql)
        self.assertIn("event_date >= toDate32('2010-01-01')", rules["dwd_single_open_version"].issue_count_sql)
        self.assertIn("event_date >= toDate32('2010-01-01')", rules["market_ohlc_consistency"].issue_count_sql)
        self.assertNotIn("2010-01-01", rules["required_columns_exist"].issue_count_sql)

    def test_dws_trade_rules_are_limited_to_trade_dates_since_2010(self):
        manager = QualityManager(settings=self._settings(), db_engine=DummyDB())

        rules = {
            rule.rule_id: rule
            for rule in manager.list_rules(
                layer="dws",
                table_name="dws_stock_factor_wide",
                target_table_name="dws_stock_factor_wide_tmp",
            )
        }

        self.assertIn("trade_date >= toDate32('2010-01-01')", rules["row_count_nonzero"].issue_count_sql)
        self.assertIn("trade_date >= toDate32('2010-01-01')", rules["dws_factor_wide_unique_key"].issue_count_sql)
        self.assertIn("trade_date >= toDate32('2010-01-01')", rules["dws_factor_wide_ohlc"].issue_count_sql)

    def test_non_trade_dwd_rules_are_not_date_limited(self):
        manager = QualityManager(settings=self._settings(), db_engine=DummyDB())

        rules = {
            rule.rule_id: rule
            for rule in manager.list_rules(
                layer="dwd",
                table_name="dwd_stock_income",
                target_table_name="dwd_stock_income_tmp",
            )
        }

        self.assertNotIn("2010-01-01", rules["financial_no_placeholder_dates"].issue_count_sql)

    def test_financial_statement_visibility_rule_uses_actual_announcement_date(self):
        manager = QualityManager(settings=self._settings(), db_engine=DummyDB())

        for table_name in (
            "dwd_stock_income",
            "dwd_stock_balance_sheet",
            "dwd_stock_cashflow",
        ):
            with self.subTest(table_name=table_name):
                rules = {
                    rule.rule_id: rule
                    for rule in manager.list_rules(
                        layer="dwd",
                        table_name=table_name,
                        target_table_name=f"{table_name}_tmp",
                    )
                }
                sql = rules["financial_no_same_day_pit_visibility"].issue_count_sql
                self.assertIn("nullIf(f_ann_date, toDate32('1970-01-01'))", sql)
                self.assertIn("greatest(", sql)

        # These sources have no f_ann_date and must retain the simpler rule.
        indicator_rules = {
            rule.rule_id: rule
            for rule in manager.list_rules(
                layer="dwd",
                table_name="dwd_stock_financial_indicator",
                target_table_name="dwd_stock_financial_indicator_tmp",
            )
        }
        indicator_sql = indicator_rules["financial_no_same_day_pit_visibility"].issue_count_sql
        self.assertIn("available_trade_date <= ann_date", indicator_sql)
        self.assertNotIn("f_ann_date", indicator_sql)

    def test_dwd_open_version_rule_uses_source_business_key(self):
        manager = QualityManager(settings=self._settings(), db_engine=DummyDB())

        income_rules = {
            rule.rule_id: rule
            for rule in manager.list_rules(
                layer="dwd",
                table_name="dwd_stock_income",
                target_table_name="dwd_stock_income_tmp",
            )
        }
        calendar_rules = {
            rule.rule_id: rule
            for rule in manager.list_rules(
                layer="dwd",
                table_name="dwd_trade_calendar",
                target_table_name="dwd_trade_calendar_tmp",
            )
        }

        self.assertIn("report_type", income_rules["dwd_single_open_version"].issue_count_sql)
        self.assertIn("update_flag", income_rules["dwd_single_open_version"].issue_count_sql)
        self.assertIn(
            "GROUP BY ts_code, ann_date, f_ann_date, end_date, report_type, update_flag",
            income_rules["dwd_single_open_version"].issue_count_sql,
        )
        self.assertIn(
            "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
            income_rules["dwd_no_overlapping_versions"].issue_count_sql,
        )
        self.assertIn("GROUP BY cal_date, exchange", calendar_rules["dwd_single_open_version"].issue_count_sql)
        self.assertNotIn("GROUP BY event_date", calendar_rules["dwd_single_open_version"].issue_count_sql)

    def test_dwd_version_sql_uses_full_window_frame(self):
        sql = DWDManager().render_sync_sql("dwd_stock_income")

        self.assertIn("ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", sql)

    def test_share_float_dwd_uses_complete_nullable_row_key(self):
        manager = DWDManager()
        spec = manager.load_spec("dwd_stock_share_float")
        schema = manager.build_schema(spec)
        columns = {column["name"]: column for column in schema["columns"]}
        sql = manager.render_sync_sql("dwd_stock_share_float")

        self.assertIn(
            "PARTITION BY `ts_code`, `ann_date`, `float_date`, "
            "`holder_name`, `share_type`, `float_share`, `float_ratio`",
            sql,
        )
        self.assertNotIn("src.`float_share` IS NOT NULL", sql)
        self.assertNotIn("src.`float_ratio` IS NOT NULL", sql)
        self.assertTrue(columns["float_share"]["nullable"])
        self.assertTrue(columns["float_ratio"]["nullable"])

        quality = QualityManager(settings=self._settings(), db_engine=DummyDB())
        rules = {
            rule.rule_id: rule
            for rule in quality.list_rules(
                layer="dwd",
                table_name="dwd_stock_share_float",
                target_table_name="dwd_stock_share_float_tmp",
            )
        }
        self.assertIn(
            "GROUP BY ts_code, ann_date, float_date, holder_name, share_type, float_share, float_ratio",
            rules["dwd_single_open_version"].issue_count_sql,
        )

    def test_research_report_dwd_preserves_nullable_identity_and_pit_visibility(self):
        manager = DWDManager()
        spec = manager.load_spec("dwd_stock_research_report")
        schema = manager.build_schema(spec)
        columns = {column["name"]: column for column in schema["columns"]}
        sql = manager.render_sync_sql("dwd_stock_research_report")

        self.assertIn(
            "PARTITION BY `ts_code`, `report_date`, `org_name`, `report_title`, "
            "`author_name`, `quarter`, `report_type`, `classify`, `create_time`",
            sql,
        )
        for column in ("report_title", "author_name", "quarter", "report_type"):
            self.assertNotIn(f"src.`{column}` IS NOT NULL", sql)
            self.assertTrue(columns[column]["nullable"])
        self.assertIn("FROM default.report_rc_raw src", sql)
        self.assertIn("greatest(src.report_date, toDate(src.create_time))", sql)
        self.assertIn("calendar_map.next_trade_date", sql)
        self.assertIn("forecast_period_end", columns)
        self.assertTrue(columns["forecast_period_end"]["nullable"])
        self.assertIn("'^[0-9]{4}Q[1-4]$'", sql)

        quality = QualityManager(settings=self._settings(), db_engine=DummyDB())
        rules = {
            rule.rule_id: rule
            for rule in quality.list_rules(
                layer="dwd",
                table_name="dwd_stock_research_report",
                target_table_name="dwd_stock_research_report_tmp",
            )
        }
        self.assertIn("research_report_no_placeholder_dates", rules)
        self.assertIn("research_report_strict_next_trade_visibility", rules)
        self.assertIn("research_report_target_price_range", rules)
        self.assertIn("research_report_quarter_format", rules)
        self.assertIn(
            "GROUP BY ts_code, report_date, org_name, report_title, author_name, quarter, "
            "report_type, classify, create_time",
            rules["dwd_single_open_version"].issue_count_sql,
        )
        self.assertEqual(rules["research_report_target_price_range"].severity, "WARN")
        self.assertEqual(rules["research_report_quarter_format"].severity, "WARN")

    def test_dwd_trade_date_source_rows_are_limited_since_2010(self):
        price_sql = DWDManager().render_sync_sql("dwd_stock_eod_price")
        income_sql = DWDManager().render_sync_sql("dwd_stock_income")

        self.assertIn("src.`trade_date` >= toDate32('2010-01-01')", price_sql)
        self.assertNotIn("src.`trade_date` >= toDate32('2010-01-01')", income_sql)

    def test_dqc_metadata_uses_generic_result_tables(self):
        manager = DqcManager(settings=self._settings(), db_engine=DummyDB())

        schemas = manager._metadata_table_schemas()

        self.assertIn("dq_dqc_run", schemas)
        self.assertIn("dq_dqc_metric", schemas)
        self.assertIn("layer", [column["name"] for column in schemas["dq_dqc_run"]["columns"]])
        self.assertIn("suite_name", [column["name"] for column in schemas["dq_dqc_result"]["columns"]])
        self.assertIn("issue_rate", [column["name"] for column in schemas["dq_dqc_result"]["columns"]])

    def test_dqc_suite_resolution_is_generic(self):
        manager = DqcManager(settings=self._settings(), db_engine=DummyDB())

        self.assertEqual(manager.resolve_suite("dws", None), "stock_factor_panel")
        self.assertEqual(
            manager.resolve_tables("dws", "stock_factor_panel"),
            [
                "dws_stock_factor_wide",
                "dws_stock_factor_wide_v2",
                "dws_stock_factor_wide_matrix",
            ],
        )

    def test_dqc_skip_records_bypass_without_running_suite(self):
        db = DummyDB()
        manager = DqcManager(
            settings=self._settings({"dqc_mode": "skip", "dqc_create_result_tables": False}),
            db_engine=db,
        )

        run = manager.run(layer="dws", suite_name="stock_factor_panel", table_name="dws_stock_factor_wide")

        self.assertEqual(run.status, "SKIPPED")
        self.assertEqual(db.inserts[0][0], "dq_dqc_run")

    def test_dqc_can_run_both_wide_tables_without_matrix(self):
        db = DummyDB()
        manager = DqcManager(settings=self._settings({"dqc_create_result_tables": False}), db_engine=db)
        tables = ["dws_stock_factor_wide", "dws_stock_factor_wide_v2"]
        with mock.patch.object(manager, "_run_dws_stock_factor_panel", return_value=([], [], [], [])) as suite:
            run = manager.run(table_name="dws_stock_factor_wide_v2, dws_stock_factor_wide")

        self.assertEqual(suite.call_args.kwargs["tables"], tables)
        self.assertFalse(suite.call_args.kwargs["include_consistency"])
        self.assertEqual(run.table_name, ",".join(tables))
        self.assertEqual(db.inserts[0][1]["table_name"].iloc[0], run.table_name)

    def test_dqc_result_insert_includes_run_id(self):
        db = DummyDB()
        manager = DqcManager(settings=self._settings({"dqc_create_result_tables": False}), db_engine=db)

        with mock.patch.object(
            manager,
            "_run_dws_stock_factor_panel",
            return_value=(
                [
                    manager._dqc_result(
                        domain="factor",
                        suite_name="stock_factor_panel",
                        table_name="dws_stock_factor_wide",
                        rule_id="demo_rule",
                        check_layer="semantic",
                        check_type="demo",
                        severity="BLOCKER",
                        issue_count=0,
                        checked_count=100,
                    )
                ],
                [],
                [],
                [],
            ),
        ):
            run = manager.run(layer="dws", suite_name="stock_factor_panel", table_name="dws_stock_factor_wide")

        result_insert = next(data for table_name, data in db.inserts if table_name == "dq_dqc_result")
        self.assertEqual(result_insert["run_id"].iloc[0], run.run_id)
        self.assertEqual(result_insert["issue_rate"].iloc[0], 0.0)

    def test_dqc_result_computes_issue_rate(self):
        manager = DqcManager(settings=self._settings(), db_engine=DummyDB())

        result = manager._dqc_result(
            domain="factor",
            suite_name="stock_factor_panel",
            table_name="dws_stock_factor_wide",
            rule_id="demo_rule",
            check_layer="semantic",
            check_type="demo",
            severity="WARN",
            issue_count=5,
            checked_count=100,
        )
        zero_checked_result = manager._dqc_result(
            domain="factor",
            suite_name="stock_factor_panel",
            table_name="dws_stock_factor_wide",
            rule_id="demo_rule_zero",
            check_layer="semantic",
            check_type="demo",
            severity="WARN",
            issue_count=0,
            checked_count=0,
        )

        self.assertEqual(result.issue_rate, 0.05)
        self.assertIsNone(zero_checked_result.issue_rate)

    def test_dqc_wide_semantic_sql_contains_expected_rules(self):
        db = DqcSqlDB()
        manager = DqcManager(settings=self._settings(), db_engine=db)

        manager._dws_table_results(
            domain="factor",
            suite_name="stock_factor_panel",
            table_name="dws_stock_factor_wide",
            as_of_date=pd.Timestamp("2026-05-26").date(),
        )
        rendered_sql = "\n".join(db.queries)

        self.assertIn("dwd_trade_calendar", rendered_sql)
        self.assertIn("high < low OR high < open OR high < close", rendered_sql)
        self.assertIn("countIf(available_trade_date < trade_date) AS issue_count", rendered_sql)
        self.assertIn("count() AS checked_count", rendered_sql)
        self.assertIn("available_trade_date < trade_date", rendered_sql)
        self.assertIn("dws_stock_income_quarter", rendered_sql)
        self.assertIn("dws_stock_cashflow_quarter", rendered_sql)
        self.assertIn("WHERE toQuarter(change.event_date) != 4", rendered_sql)
        self.assertIn("next_report.available_trade_date <= change.available_trade_date", rendered_sql)
        self.assertIn("own.instrument_id = '' AND previous.instrument_id = ''", rendered_sql)
        self.assertIn("src.report_type = '1'", rendered_sql)
        self.assertIn("src.ann_date >= src.event_date", rendered_sql)
        self.assertIn("src.update_flag DESC", rendered_sql)
        self.assertIn("curr.`revenue` - previous.`revenue`", rendered_sql)
        self.assertIn("tuple(src.`total_revenue`, src.`revenue`, src.`n_income`", rendered_sql)
        self.assertIn("countIf(toString(actual_values) != toString(expected_values))", rendered_sql)
        self.assertIn(
            "PARTITION BY src.instrument_id, src.event_date, src.available_trade_date",
            rendered_sql,
        )
        self.assertIn(
            "multiIf(src.report_type = '4', 2, src.report_type = '1', 1, 0) DESC",
            rendered_sql,
        )
        self.assertIn("ASOF therefore resolves only the latest availability date", rendered_sql)

    def test_dqc_financial_pit_rules_are_blockers(self):
        db = DqcSqlDB()
        manager = DqcManager(settings=self._settings(), db_engine=db)

        results = manager._dws_financial_pit_results(
            domain="factor",
            suite_name="stock_factor_panel",
            wide="default.dws_stock_factor_wide",
            target_trade_date_sql="toDate32('2026-05-25')",
        )

        self.assertEqual(len(results), 9)
        self.assertTrue(all(result.severity == "BLOCKER" for result in results))
        rule_ids = {result.rule_id for result in results}
        self.assertIn(
            "dqc_financial_quarter_state_causality.dws_stock_income_quarter",
            rule_ids,
        )
        self.assertIn(
            "dqc_financial_quarter_state_coverage.dws_stock_cashflow_quarter",
            rule_ids,
        )
        self.assertIn(
            "dqc_financial_direct_type1_consistency.dwd_stock_balance_sheet",
            rule_ids,
        )

    def test_dqc_v2_checks_fixed_period_and_missing_value_policies(self):
        db = DqcSqlDB()
        manager = DqcManager(settings=self._settings(), db_engine=db)

        results = manager._dws_factor_wide_v2_financial_results(
            domain="factor",
            suite_name="stock_factor_panel",
            wide="default.dws_stock_factor_wide_v2",
            target_trade_date_sql="toDate32('2026-05-25')",
        )
        rendered_sql = "\n".join(db.queries)

        self.assertEqual(len(results), 3)
        self.assertTrue(all(result.severity == "BLOCKER" for result in results))
        self.assertIn("toStartOfQuarter(addDays(available_trade_date, 1))", rendered_sql)
        self.assertIn("countIf(report_exists = 1) = 4", rendered_sql)
        self.assertIn("countIf(value IS NOT NULL) * 4", rendered_sql)
        self.assertIn("total_assets_ttm_0", rendered_sql)

    def test_dqc_matrix_semantic_sql_contains_factor_checks(self):
        db = DqcSqlDB()
        manager = DqcManager(settings=self._settings(), db_engine=db)

        manager._dws_table_results(
            domain="factor",
            suite_name="stock_factor_panel",
            table_name="dws_stock_factor_wide_matrix",
            as_of_date=pd.Timestamp("2026-05-26").date(),
        )
        rendered_sql = "\n".join(db.queries)

        self.assertIn("factor_count !=", rendered_sql)
        self.assertIn("countIf(factor_count !=", rendered_sql)
        self.assertIn("qb_rsi_14 < 0 OR qb_rsi_14 > 100", rendered_sql)
        self.assertIn("source_table != 'dws_stock_factor_wide'", rendered_sql)
        self.assertIn("JSONExtractKeys", rendered_sql)
        self.assertIn("ifNull(JSONExtractRaw(ifNull(factor_errors_json, '{}'), 'errors'), '{}')", rendered_sql)
        self.assertNotIn("factor_errors_json NOT IN", rendered_sql)

    def test_dqc_numeric_finite_check_batches_wide_tables(self):
        db = DqcSqlDB()
        manager = DqcManager(settings=self._settings(), db_engine=db)

        manager._dws_numeric_finite_result(
            domain="factor",
            suite_name="stock_factor_panel",
            table_name="dws_stock_factor_wide_matrix",
            qualified="default.dws_stock_factor_wide_matrix",
            target_trade_date_sql="toDate32('2026-05-25')",
            numeric_columns=[f"factor_{index}" for index in range(181)],
        )

        self.assertEqual(len(db.queries), 3)
        self.assertLessEqual(max(query.count("countIf(") for query in db.queries), 80)

    def test_dqc_column_stats_batches_wide_tables(self):
        db = DqcMetricDB()
        manager = DqcManager(settings=self._settings(), db_engine=db)

        with mock.patch.object(
            manager,
            "_dws_numeric_columns",
            return_value=[f"factor_{index}" for index in range(95)],
        ):
            manager._dws_table_metrics(
                domain="factor",
                suite_name="stock_factor_panel",
                table_name="dws_stock_factor_wide_matrix",
                as_of_date=pd.Timestamp("2026-05-25").date(),
            )

        stats_queries = [query for query in db.queries if "UNION ALL" in query]
        self.assertEqual(len(stats_queries), 3)
        self.assertLessEqual(max(query.count("UNION ALL") for query in stats_queries), 39)

    def test_dqc_column_stats_normalizes_mixed_numeric_extrema(self):
        for table_name in ["dws_stock_factor_wide_v2", "dws_stock_factor_wide_matrix"]:
            with self.subTest(table_name=table_name):
                db = DqcMetricDB()
                manager = DqcManager(settings=self._settings(), db_engine=db)
                with mock.patch.object(manager, "_dws_numeric_columns", return_value=["int_factor", "float_factor"]):
                    manager._dws_table_metrics(
                        domain="factor",
                        suite_name="stock_factor_panel",
                        table_name=table_name,
                        as_of_date=pd.Timestamp("2026-05-25").date(),
                    )
                stats_sql = db.queries[-1]
                for column in ["int_factor", "float_factor"]:
                    self.assertIn(f"toFloat64(min(`{column}`)) AS min", stats_sql)
                    self.assertIn(f"toFloat64(max(`{column}`)) AS max", stats_sql)
                    self.assertIn(f"count(`{column}`) AS non_null_count", stats_sql)
                    self.assertIn(f"avg(`{column}`) AS mean", stats_sql)

    def test_factor_reference_evaluator_recomputes_vsumn30(self):
        evaluator = _FactorExpressionReferenceEvaluator(
            "Sum(Greater(Ref($volume, 1)-$volume, 0), 30)/(Sum(Abs($volume-Ref($volume, 1)), 30)+1e-12)"
        )

        value = evaluator.evaluate(
            [
                {"volume": 10.0},
                {"volume": 8.0},
                {"volume": 11.0},
                {"volume": 7.0},
            ]
        )

        self.assertAlmostEqual(value, 6.0 / 9.0)

    def test_dqc_factor_business_cross_validation_records_mismatch_sample(self):
        db = DqcFactorCrossCheckDB()
        manager = DqcManager(
            settings=self._settings(
                {
                    "dqc_create_result_tables": False,
                    "dqc_factor_cross_check_samples": 1,
                    "dqc_factor_cross_check_history_rows": 30,
                }
            ),
            db_engine=db,
        )
        mapping = [
            {
                "factor_id": "a158_vsumn30",
                "factor_name": "Alpha158_成交量下跌占比30日",
                "expression": (
                    "Sum(Greater(Ref($volume, 1)-$volume, 0), 30)"
                    "/(Sum(Abs($volume-Ref($volume, 1)), 30)+1e-12)"
                ),
            }
        ]

        with mock.patch.object(manager, "_supported_factor_mapping", return_value=(mapping, 0)):
            results, samples = manager._dws_factor_business_cross_validation(
                domain="factor",
                suite_name="stock_factor_panel",
                as_of_date=pd.Timestamp("2026-05-25").date(),
            )

        cross_check = next(result for result in results if result.rule_id == "dqc_factor_business_cross_validation")
        self.assertEqual(cross_check.checked_count, 1)
        self.assertEqual(cross_check.issue_count, 1)
        self.assertEqual(cross_check.status, "FAIL")
        self.assertEqual(len(samples), 1)
        self.assertEqual(samples[0].entity_name, "a158_vsumn30")
        self.assertEqual(samples[0].sample_type, "factor_cross_check_failed")
        payload = json.loads(samples[0].sample_json)
        self.assertEqual(payload["actual_value"], 0.1)
        self.assertAlmostEqual(payload["expected_value"], 6.0 / 9.0)
        self.assertIn("factor_mapping_readable", cross_check.message)
        self.assertTrue(any("`vol` AS `volume`" in query for query in db.queries))

    def test_dqc_factor_business_cross_validation_records_passed_sample(self):
        db = DqcFactorCrossCheckDB(actual_value=6.0 / 9.0)
        manager = DqcManager(
            settings=self._settings(
                {
                    "dqc_create_result_tables": False,
                    "dqc_factor_cross_check_samples": 1,
                    "dqc_factor_cross_check_history_rows": 30,
                }
            ),
            db_engine=db,
        )
        mapping = [
            {
                "factor_id": "a158_vsumn30",
                "factor_name": "Alpha158_成交量下跌占比30日",
                "expression": (
                    "Sum(Greater(Ref($volume, 1)-$volume, 0), 30)"
                    "/(Sum(Abs($volume-Ref($volume, 1)), 30)+1e-12)"
                ),
            }
        ]

        with mock.patch.object(manager, "_supported_factor_mapping", return_value=(mapping, 0)):
            results, samples = manager._dws_factor_business_cross_validation(
                domain="factor",
                suite_name="stock_factor_panel",
                as_of_date=pd.Timestamp("2026-05-25").date(),
            )

        cross_check = next(result for result in results if result.rule_id == "dqc_factor_business_cross_validation")
        self.assertEqual(cross_check.checked_count, 1)
        self.assertEqual(cross_check.issue_count, 0)
        self.assertEqual(cross_check.status, "PASS")
        self.assertEqual(len(samples), 1)
        self.assertEqual(samples[0].sample_type, "factor_cross_check_passed")
        payload = json.loads(samples[0].sample_json)
        self.assertAlmostEqual(payload["actual_value"], 6.0 / 9.0)
        self.assertAlmostEqual(payload["expected_value"], 6.0 / 9.0)

    def test_dwd_dividend_sql_uses_source_key_and_announcement_visibility(self):
        sql = DWDManager().render_sync_sql("dwd_stock_dividend")
        availability_expr = (
            "coalesce(src.imp_ann_date, src.ann_date, src.record_date, "
            "src.ex_date, src.pay_date, src.div_listdate, src.end_date)"
        )

        self.assertIn("FROM default.dividend_raw src", sql)
        self.assertIn("PARTITION BY `ts_code`, `end_date`, `ann_date`, `div_proc`", sql)
        self.assertIn("lagInFrame(_record_hash)", sql)
        self.assertIn(availability_expr, sql)
        self.assertIn("coalesce(calendar_map.next_trade_date, src.imp_ann_date", sql)

    def test_dwd_dc_concept_sql_uses_theme_trade_key_and_no_instrument(self):
        manager = DWDManager()
        schema = manager.build_schema(manager.load_spec("dwd_dc_concept"))
        sql = manager.render_sync_sql("dwd_dc_concept")

        columns = {column["name"]: column for column in schema["columns"]}
        column_names = set(columns)
        self.assertNotIn("instrument_id", column_names)
        self.assertNotIn("nullable", columns["theme_code"])
        self.assertNotIn("nullable", columns["trade_date"])
        self.assertIn("FROM default.dc_concept_raw src", sql)
        self.assertIn("PARTITION BY `theme_code`, `trade_date`", sql)
        self.assertIn("lagInFrame(_record_hash)", sql)
        self.assertIn("coalesce(calendar_map.next_trade_date, src.trade_date)", sql)

    def test_dwd_dc_concept_cons_sql_uses_stock_theme_trade_key(self):
        manager = DWDManager()
        schema = manager.build_schema(manager.load_spec("dwd_dc_concept_cons"))
        columns = {column["name"]: column for column in schema["columns"]}
        sql = manager.render_sync_sql("dwd_dc_concept_cons")

        self.assertNotIn("nullable", columns["ts_code"])
        self.assertNotIn("nullable", columns["theme_code"])
        self.assertNotIn("nullable", columns["trade_date"])
        self.assertIn("FROM default.dc_concept_cons_raw src", sql)
        self.assertIn("concat('stock:', src.ts_code) AS `instrument_id`", sql)
        self.assertIn("PARTITION BY `ts_code`, `trade_date`, `theme_code`", sql)
        self.assertIn("lagInFrame(_record_hash)", sql)

    def test_dwd_dc_index_sql_uses_board_trade_key_and_no_instrument(self):
        manager = DWDManager()
        schema = manager.build_schema(manager.load_spec("dwd_dc_index"))
        sql = manager.render_sync_sql("dwd_dc_index")

        columns = {column["name"]: column for column in schema["columns"]}
        column_names = set(columns)
        self.assertNotIn("instrument_id", column_names)
        self.assertNotIn("nullable", columns["ts_code"])
        self.assertNotIn("nullable", columns["trade_date"])
        self.assertIn("FROM default.dc_index_raw src", sql)
        self.assertIn("PARTITION BY `ts_code`, `trade_date`", sql)
        self.assertIn("lagInFrame(_record_hash)", sql)
        self.assertIn("coalesce(calendar_map.next_trade_date, src.trade_date)", sql)

    def test_dwd_dc_member_sql_uses_stock_board_trade_key(self):
        manager = DWDManager()
        schema = manager.build_schema(manager.load_spec("dwd_dc_member"))
        columns = {column["name"]: column for column in schema["columns"]}
        sql = manager.render_sync_sql("dwd_dc_member")

        self.assertNotIn("nullable", columns["trade_date"])
        self.assertNotIn("nullable", columns["ts_code"])
        self.assertNotIn("nullable", columns["con_code"])
        self.assertIn("FROM default.dc_member_raw src", sql)
        self.assertIn("concat('stock:', src.con_code) AS `instrument_id`", sql)
        self.assertIn("PARTITION BY `trade_date`, `ts_code`, `con_code`", sql)
        self.assertIn("lagInFrame(_record_hash)", sql)

    def test_dwd_index_weight_sql_uses_index_stock_trade_key(self):
        manager = DWDManager()
        schema = manager.build_schema(manager.load_spec("dwd_index_weight"))
        columns = {column["name"]: column for column in schema["columns"]}
        sql = manager.render_sync_sql("dwd_index_weight")

        self.assertNotIn("nullable", columns["index_code"])
        self.assertNotIn("nullable", columns["con_code"])
        self.assertNotIn("nullable", columns["trade_date"])
        self.assertIn("FROM default.index_weight_raw src", sql)
        self.assertIn("concat('stock:', src.con_code) AS `instrument_id`", sql)
        self.assertIn("PARTITION BY `index_code`, `con_code`, `trade_date`", sql)
        self.assertIn("src.`trade_date` >= toDate32('2010-01-01')", sql)
        self.assertIn("coalesce(calendar_map.next_trade_date, src.trade_date)", sql)

    def test_dwd_index_classify_sql_uses_index_key_and_ingest_visibility(self):
        manager = DWDManager()
        schema = manager.build_schema(manager.load_spec("dwd_index_classify"))
        columns = {column["name"]: column for column in schema["columns"]}
        sql = manager.render_sync_sql("dwd_index_classify")

        self.assertNotIn("nullable", columns["index_code"])
        self.assertIn("nullable", columns["parent_code"])
        self.assertIn("FROM default.index_classify_raw raw", sql)
        self.assertIn("concat('index:', raw.index_code) AS `instrument_id`", sql)
        self.assertIn("PARTITION BY `index_code`", sql)
        self.assertIn("toDate(raw._ingest_time) AS `event_date`", sql)
        self.assertIn("coalesce(calendar_map.next_trade_date, toDate(raw._ingest_time))", sql)

    def test_dwd_index_weight_quality_rules_include_domain_checks(self):
        manager = QualityManager(settings=self._settings(), db_engine=DummyDB())

        rules = {
            rule.rule_id: rule
            for rule in manager.list_rules(
                layer="dwd",
                table_name="dwd_index_weight",
                target_table_name="dwd_index_weight_tmp",
            )
        }

        self.assertIn("index_weight_percent_range", rules)
        self.assertIn("index_weight_available_not_before_event", rules)
        self.assertIn("weight < 0 OR weight > 100", rules["index_weight_percent_range"].issue_count_sql)
        self.assertIn("event_date >= toDate32('2010-01-01')", rules["index_weight_percent_range"].issue_count_sql)

    def test_dwd_dividend_quality_rules_include_pit_and_domain_checks(self):
        manager = QualityManager(settings=self._settings(), db_engine=DummyDB())

        rules = {
            rule.rule_id: rule
            for rule in manager.list_rules(
                layer="dwd",
                table_name="dwd_stock_dividend",
                target_table_name="dwd_stock_dividend_tmp",
            )
        }

        self.assertIn("financial_no_placeholder_dates", rules)
        self.assertIn("dividend_nonnegative_values", rules)
        self.assertIn("dividend_action_dates_not_before_announcement", rules)
        self.assertIn(
            "GROUP BY ts_code, end_date, ann_date, div_proc",
            rules["dwd_single_open_version"].issue_count_sql,
        )
        self.assertIn("cash_div_tax < 0", rules["dividend_nonnegative_values"].issue_count_sql)


if __name__ == "__main__":
    unittest.main()
