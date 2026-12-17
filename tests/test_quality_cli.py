import json
import unittest
from dataclasses import replace
from datetime import date
from unittest import mock

import pandas as pd
from typer.testing import CliRunner

from tushare_integration import commands
from tushare_integration.quality import (
    DWD_EVENT_ROW_COUNT,
    VALIDATION_SYSTEM_ERROR,
    DqcResult,
    DqcRun,
    ValidationResult,
    ValidationRule,
    ValidationRun,
)


class FakeQualityManager:
    runs = []
    calls = []

    def validate_publish(self, **kwargs):
        self.calls.append(kwargs)
        run = ValidationRun(
            run_id=f"run_{kwargs['layer']}_{kwargs['table_name']}",
            layer=kwargs["layer"],
            stage=kwargs["stage"],
            table_name=kwargs["table_name"],
            target_table_name=kwargs["target_table_name"],
            mode=kwargs["mode"] or "warn_only",
            status="PASS",
            started_at="2026-05-14 00:00:00",
            finished_at="2026-05-14 00:00:00",
            results=[],
        )
        self.runs.append(run)
        return run

    def run_to_json(self, run):
        return run.run_id

    def checked_count(self, layer, table_name, target_table_name=None):
        return 100


class FailedQualityManager(FakeQualityManager):
    def validate_publish(self, **kwargs):
        run = super().validate_publish(**kwargs)
        return ValidationRun(
            run_id=run.run_id,
            layer=run.layer,
            stage=run.stage,
            table_name=run.table_name,
            target_table_name=run.target_table_name,
            mode=run.mode,
            status="FAIL",
            started_at=run.started_at,
            finished_at=run.finished_at,
            results=[
                ValidationResult(
                    rule_id="market_ohlc_consistency",
                    severity="BLOCKER",
                    status="FAIL",
                    issue_count=2,
                    description="bad ohlc",
                )
            ],
        )

    def list_rules(self, layer, table_name, target_table_name=None):
        return [
            ValidationRule(
                rule_id="market_ohlc_consistency",
                description="bad ohlc",
                severity="BLOCKER",
                issue_count_sql=f"""
                    SELECT count()
                    FROM {target_table_name or table_name}
                    WHERE high < low
                """,
            )
        ]


class FakeDqcManager:
    calls = []

    def run(self, **kwargs):
        self.calls.append(kwargs)
        return DqcRun(
            run_id="dqc_run",
            layer=kwargs["layer"],
            domain="factor",
            suite_name=kwargs["suite_name"] or "stock_factor_panel",
            table_name=kwargs["table_name"] or "all",
            as_of_date=kwargs["as_of_date"] or "2026-05-26",
            mode=kwargs["mode"] or "warn_only",
            status="PASS",
            started_at="2026-05-26 00:00:00",
            finished_at="2026-05-26 00:00:01",
            baseline_window_days=60,
            results=[],
            metrics=[],
            consistencies=[],
            samples=[],
        )


class QualityCliTest(unittest.TestCase):
    def setUp(self):
        FakeQualityManager.runs = []
        FakeQualityManager.calls = []
        FakeDqcManager.calls = []
        self.runner = CliRunner()

    def test_dwd_sync_event_row_options(self):
        with mock.patch.object(commands, "DWDManager") as manager:
            sync = manager.return_value.sync_table
            sync.return_value.results = [mock.Mock(rule_id=DWD_EVENT_ROW_COUNT, status="PASS")]
            result = self.runner.invoke(commands.dwd_app, [
                "sync", "dwd_stock_margin_trading", "--require-event-date", "2026-12-16",
                "--require-event-rows-over", "0",
            ])

        self.assertEqual(result.exit_code, 0, result.output)
        sync.assert_called_once_with(
            "dwd_stock_margin_trading", validation_mode=None, skip_validation=False,
            require_event_date=date(2026, 12, 16), require_event_rows_over=0,
        )
        self.assertEqual(json.loads(result.output), {"verified_target_date": "2026-12-16"})

    def test_dwd_sync_rejects_invalid_event_row_options(self):
        for args in (
            ["dwd_stock_margin_trading", "--require-event-rows-over", "0"],
            ["dwd_stock_margin_trading", "--require-event-rows-over", "-1", "--require-event-date", "2026-12-16"],
            ["all", "--require-event-rows-over", "0", "--require-event-date", "2026-12-16"],
        ):
            with self.subTest(args=args), mock.patch.object(commands, "DWDManager") as manager:
                result = self.runner.invoke(commands.dwd_app, ["sync", *args])
                self.assertEqual(result.exit_code, 2, result.output)
                manager.assert_not_called()

    def test_quality_run_all_cli_syntax(self):
        with (
            mock.patch.object(commands, "_list_quality_tables", return_value=["table_a"]),
            mock.patch.object(commands, "QualityManager", FakeQualityManager),
        ):
            result = self.runner.invoke(commands.quality_app, ["run", "all", "--mode", "warn_only"])

        self.assertEqual(result.exit_code, 0)
        output = json.loads(result.output)
        self.assertEqual(output["run_count"], 3)
        self.assertEqual(
            [(call["layer"], call["table_name"]) for call in FakeQualityManager.calls],
            [("ods", "table_a"), ("dwd", "table_a"), ("dws", "table_a")],
        )

    def test_quality_run_layer_all_cli_syntax(self):
        with (
            mock.patch.object(commands, "_list_quality_tables", return_value=["dwd_a"]),
            mock.patch.object(commands, "QualityManager", FakeQualityManager),
        ):
            result = self.runner.invoke(commands.quality_app, ["run", "--layer", "dwd", "--all"])

        self.assertEqual(result.exit_code, 0)
        output = json.loads(result.output)
        self.assertEqual(output["run_count"], 1)
        self.assertEqual(
            [(call["layer"], call["table_name"], call["stage"]) for call in FakeQualityManager.calls],
            [("dwd", "dwd_a", "manual_dwd_all")],
        )

    def test_quality_run_all_selector_expands_all_layers(self):
        with (
            mock.patch.object(commands, "_list_quality_tables") as list_quality_tables,
            mock.patch.object(commands, "QualityManager", FakeQualityManager),
            mock.patch.object(commands, "print"),
        ):
            list_quality_tables.side_effect = lambda layer: [f"{layer}_table"]

            commands.run_quality_rules(
                selector="all",
                layer=None,
                table_name=None,
                all_tables=False,
                target_table_name=None,
                mode="warn_only",
                include_sql=True,
            )

        self.assertEqual(
            [(call["layer"], call["table_name"]) for call in FakeQualityManager.calls],
            [("ods", "ods_table"), ("dwd", "dwd_table"), ("dws", "dws_table")],
        )

    def test_quality_run_all_option_scopes_to_layer(self):
        with (
            mock.patch.object(commands, "_list_quality_tables", return_value=["dwd_a", "dwd_b"]),
            mock.patch.object(commands, "QualityManager", FakeQualityManager),
            mock.patch.object(commands, "print"),
        ):
            commands.run_quality_rules(
                selector=None,
                layer="dwd",
                table_name=None,
                all_tables=True,
                target_table_name=None,
                mode="warn_only",
                include_sql=True,
            )

        self.assertEqual(
            [(call["layer"], call["table_name"], call["stage"]) for call in FakeQualityManager.calls],
            [("dwd", "dwd_a", "manual_dwd_all"), ("dwd", "dwd_b", "manual_dwd_all")],
        )

    def test_quality_run_single_table_still_supports_target_table(self):
        with (
            mock.patch.object(commands, "QualityManager", FakeQualityManager),
            mock.patch.object(commands, "print"),
        ):
            commands.run_quality_rules(
                selector=None,
                layer="dwd",
                table_name="dwd_stock_eod_price",
                all_tables=False,
                target_table_name="dwd_stock_eod_price_tmp",
                mode="strict",
                include_sql=True,
            )

        self.assertEqual(len(FakeQualityManager.calls), 1)
        self.assertEqual(FakeQualityManager.calls[0]["target_table_name"], "dwd_stock_eod_price_tmp")
        self.assertEqual(FakeQualityManager.calls[0]["mode"], "strict")

    def test_quality_run_all_rejects_target_table(self):
        with mock.patch.object(commands, "_list_quality_tables", return_value=["dwd_a"]):
            with self.assertRaises(Exception) as context:
                commands.run_quality_rules(
                    selector=None,
                    layer="dwd",
                    table_name=None,
                    all_tables=True,
                    target_table_name="dwd_tmp",
                    mode="warn_only",
                    include_sql=True,
                )

        self.assertIn("--target-table", str(context.exception))

    def test_quality_run_all_summary_includes_failed_rule_sql(self):
        with (
            mock.patch.object(commands, "_list_quality_tables", return_value=["dwd_a"]),
            mock.patch.object(commands, "QualityManager", FailedQualityManager),
        ):
            result = self.runner.invoke(commands.quality_app, ["run", "--layer", "dwd", "--all"])

        self.assertEqual(result.exit_code, 0)
        output = json.loads(result.output)
        failed_rule = output["runs"][0]["failed_rules"][0]
        self.assertEqual(failed_rule["rule_id"], "market_ohlc_consistency")
        self.assertEqual(output["runs"][0]["checked_count"], 100)
        self.assertEqual(failed_rule["checked_count"], 100)
        self.assertEqual(failed_rule["issue_rate"], 0.02)
        self.assertEqual(failed_rule["issue_count_sql"], "SELECT count() FROM dwd_a WHERE high < low")
        self.assertNotIn("\n", failed_rule["issue_count_sql"])
        self.assertNotIn("  ", failed_rule["issue_count_sql"])

    def test_quality_run_all_summary_can_omit_failed_rule_sql(self):
        with (
            mock.patch.object(commands, "_list_quality_tables", return_value=["dwd_a"]),
            mock.patch.object(commands, "QualityManager", FailedQualityManager),
        ):
            result = self.runner.invoke(commands.quality_app, ["run", "--layer", "dwd", "--all", "--no-sql"])

        self.assertEqual(result.exit_code, 0)
        output = json.loads(result.output)
        failed_rule = output["runs"][0]["failed_rules"][0]
        self.assertNotIn("issue_count_sql", failed_rule)

    def test_quality_dqc_cli_passes_generic_suite_arguments(self):
        with mock.patch.object(commands, "DqcManager", FakeDqcManager):
            result = self.runner.invoke(
                commands.quality_app,
                [
                    "dqc",
                    "--layer",
                    "dws",
                    "--suite",
                    "stock_factor_panel",
                    "--table",
                    "dws_stock_factor_wide",
                    "--as-of-date",
                    "2026-05-26",
                    "--mode",
                    "warn_only",
                ],
            )

        self.assertEqual(result.exit_code, 0)
        output = json.loads(result.output)
        self.assertEqual(output["run_id"], "dqc_run")
        self.assertEqual(
            FakeDqcManager.calls[0],
            {
                "layer": "dws",
                "suite_name": "stock_factor_panel",
                "table_name": "dws_stock_factor_wide",
                "as_of_date": "2026-05-26",
                "mode": "warn_only",
            },
        )

    def test_quality_dqc_all_clears_table_name(self):
        with mock.patch.object(commands, "DqcManager", FakeDqcManager):
            result = self.runner.invoke(commands.quality_app, ["dqc", "--layer", "dws", "--all"])

        self.assertEqual(result.exit_code, 0)
        self.assertIsNone(FakeDqcManager.calls[0]["table_name"])

    def test_quality_dqc_can_send_dingtalk_daily_report(self):
        with (
            mock.patch.object(commands, "DqcManager", FakeDqcManager),
            mock.patch.object(commands, "_send_dqc_dingtalk_report") as send_report,
        ):
            result = self.runner.invoke(
                commands.quality_app,
                ["dqc", "--layer", "dws", "--all", "--notify-dingtalk"],
            )

        self.assertEqual(result.exit_code, 0)
        send_report.assert_called_once()
        self.assertEqual(send_report.call_args.args[1].run_id, "dqc_run")

    def test_dqc_dingtalk_report_is_concise_and_includes_history(self):
        drift = DqcResult(
            rule_id="dqc_metric_drift",
            layer="dws",
            domain="factor",
            suite_name="stock_factor_panel",
            table_name="dws_stock_factor_wide",
            check_layer="statistical",
            check_type="drift",
            severity="WARN",
            status="FAIL",
            checked_count=200,
            issue_count=20,
            issue_rate=0.1,
        )
        run = FakeDqcManager().run(
            layer="dws",
            suite_name="stock_factor_panel",
            table_name=None,
            as_of_date="2026-11-04",
            mode="warn_only",
        )
        run = DqcRun(**{**run.__dict__, "status": "FAIL", "results": [drift]})

        subject, content = commands._dqc_dingtalk_report(
            run,
            [
                {
                    "as_of_date": "2026-11-04",
                    "issue_count": 20,
                    "checked_count": 200,
                    "issue_rate": 0.1,
                },
                {
                    "as_of_date": "2026-11-03",
                    "issue_count": 10,
                    "checked_count": 200,
                    "issue_rate": 0.05,
                },
            ],
        )

        self.assertIn("DWS DQC 日报 2026-11-04", subject)
        self.assertIn("漂移问题率：**10.00%**", content)
        self.assertIn("`2026-11-03`：5.00%", content)
        self.assertIn("dqc_metric_drift", content)
        self.assertNotIn("metric_count", content)

    def test_dqc_daily_drift_history_includes_missing_dates_and_system_errors(self):
        run = FakeDqcManager().run(
            layer="dws", suite_name="stock_factor_panel",
            table_name="dws_stock_factor_wide,dws_stock_factor_wide_v2",
            as_of_date="2026-12-03", mode="warn_only",
        )
        error = DqcResult(
            rule_id=VALIDATION_SYSTEM_ERROR, layer=run.layer, domain=run.domain,
            suite_name=run.suite_name, table_name=run.table_name, check_layer="system",
            check_type="system_error", severity="BLOCKER", status="FAIL",
            checked_count=1, issue_count=1,
            message="Code: 60. DB::Exception: Unknown table. (UNKNOWN_TABLE) (version 25.8.22.28)",
        )
        run = replace(run, results=[error], status="FAIL")
        manager = mock.Mock()
        manager.settings.database.db_name = "default"
        query = manager.get_db_engine.return_value.query_df
        query.return_value = pd.DataFrame([
            {"as_of_date": pd.Timestamp("2026-12-01"), "status": "FAIL", "system_errors": 1,
             "issue_count": 0, "checked_count": 0},
            {"as_of_date": pd.Timestamp("2026-11-30"), "status": "FAIL", "system_errors": 0,
             "issue_count": 8, "checked_count": 100},
        ])

        history = commands._dqc_daily_drift_history(manager, run)
        _, content = commands._dqc_dingtalk_report(run, history)

        self.assertEqual(len(history), 7)
        self.assertEqual(history[-1]["as_of_date"], "2026-11-27")
        self.assertIn(f"table_name = '{run.table_name}'", query.call_args.args[0])
        self.assertIn("漂移问题：**未计算**", content)
        self.assertIn("`2026-12-03`：系统异常，未计算", content)
        self.assertIn("`2026-12-02`：未运行该范围", content)
        self.assertIn("`2026-12-01`：系统异常，未计算", content)
        self.assertIn("`2026-11-30`：8.00%", content)
        self.assertIn("ClickHouse `UNKNOWN_TABLE`（60）", content)
        self.assertNotIn("1/1", content)
        self.assertNotIn("00:00:00", content)


if __name__ == "__main__":
    unittest.main()
