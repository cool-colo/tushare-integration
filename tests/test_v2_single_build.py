from dataclasses import dataclass
from copy import deepcopy
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import jinja2
import pandas as pd

from tushare_integration.db_engine import ClickhouseEngine
from tushare_integration.dws import DWSManager
from tushare_integration.v2_build import (
    BATCH_MEMORY_LIMIT, HOST_MEMORY_LIMIT, _only_compaction, _run_guarded_batch, _stock_batches, execute_build,
)


@dataclass
class Validation:
    mode: str = "warn_only"
    status: str = "PASS"


class V2CandidateTest(unittest.TestCase):
    def setUp(self):
        self.manager = DWSManager()
        self.engine = mock.Mock()
        self.manager.db_engine = self.engine
        self.engine.templates = {"create": jinja2.Template("CREATE TABLE IF NOT EXISTS {{ db_name }}.{{ table_name }} (id Int64) ENGINE=Memory")}
        self.engine.query_df.side_effect = lambda sql: pd.DataFrame([
            {"only_candidate": 0, "only_price": 0} if "AS only_candidate" in sql else {"rows": 2, "keys": 2}
        ])
        self.patches = [
            mock.patch.object(self.manager, "_clickhouse_table_exists", return_value=False),
            mock.patch.object(self.manager, "ensure_source_tables"),
            mock.patch.object(self.manager, "render_sync_sql", return_value="INSERT INTO candidate SELECT 1"),
            mock.patch("tushare_integration.v2_build.source_inventory", return_value={"parts": []}),
            mock.patch("tushare_integration.v2_build.collect_query_metrics", return_value=[]),
            mock.patch("tushare_integration.v2_build.QualityManager.validate_publish", return_value=Validation()),
        ]
        for p in self.patches:
            p.start()
            self.addCleanup(p.stop)

    def test_isolated_full_market_creates_once_inserts_once_never_publishes(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = execute_build(self.manager, report_path=Path(tmp)/"report.json")
            report = json.loads((Path(tmp)/"report.json").read_text())
        self.assertEqual(report["status"], "validated")
        self.assertTrue(result["target"].startswith("dws_stock_factor_wide_v2_tmp_"))
        self.assertIsNone(report["publication"])
        self.assertEqual(self.engine.query.call_count, 2)
        self.assertTrue(self.engine.query.call_args_list[0].args[0].startswith("CREATE TABLE default."))
        self.assertEqual(self.engine.query.call_args_list[1].args[0], "INSERT INTO candidate SELECT 1")
        self.manager.render_sync_sql.assert_called_once_with("dws_stock_factor_wide_v2", target_table_name=result["target"], instrument_ids=None)

    def test_existing_and_reserved_targets_do_not_write(self):
        for target in ("dws_stock_factor_wide_v2", "dws_stock_factor_wide_v2_tmp", "v2_stage_old_price", "bad;name"):
            with self.subTest(target=target), self.assertRaises(ValueError):
                execute_build(self.manager, target)
        with mock.patch.object(self.manager, "_clickhouse_table_exists", return_value=True), self.assertRaisesRegex(ValueError, "already exists"):
            execute_build(self.manager, "existing_candidate")
        self.engine.query.assert_not_called()

    def test_failed_insert_preserves_candidate_and_report(self):
        self.engine.query.side_effect = [None, RuntimeError("memory limit")]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/"report.json"
            with self.assertRaisesRegex(RuntimeError, "memory limit"):
                execute_build(self.manager, "candidate", report_path=path)
            report = json.loads(path.read_text())
        self.assertEqual(report["status"], "failed")
        self.assertEqual(self.engine.query.call_count, 2)

    def test_source_change_is_reported_without_blocking_candidate(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch("tushare_integration.v2_build.source_inventory", side_effect=[{"parts": [1]}, {"parts": [2]}]):
            path = Path(tmp)/"report.json"
            execute_build(self.manager, "candidate", report_path=path)
            report = json.loads(path.read_text())
        self.assertFalse(report["sources_unchanged"])
        self.assertEqual(report["status"], "validated")
        self.assertIsNone(report["publication"])
        self.assertEqual(self.engine.query.call_count, 2)

    def test_four_contiguous_batches_balance_stock_day_counts(self):
        stocks = [{"instrument_id": f"{i:04d}", "rows": i + 1} for i in reversed(range(5861))]
        batches = _stock_batches(stocks, 4)
        self.assertEqual(len(batches), 4)
        self.assertEqual([stock for batch, _ in batches for stock in batch], sorted(r["instrument_id"] for r in stocks))
        weights = [rows for _, rows in batches]
        self.assertEqual(sum(weights), sum(r["rows"] for r in stocks))
        self.assertLessEqual(max(weights) - min(weights), 5861)
        self.assertEqual(_stock_batches(stocks[-1:], 4), [(["0000"], 1)])

    def test_batches_share_global_bounds_and_stop_after_a_failed_insert(self):
        dates = {"first_day": "2010-01-01"}
        plan = [(["a"], 2), (["b"], 2), (["c"], 2)]
        with (tempfile.TemporaryDirectory() as tmp,
              mock.patch.object(self.manager.settings.database, "host", "localhost"),
              mock.patch("tushare_integration.v2_build._stock_plan", return_value=(dates, plan)),
              mock.patch("tushare_integration.v2_build._host_used_bytes", return_value=0),
              mock.patch("tushare_integration.v2_build.ClickhouseEngine", wraps=ClickhouseEngine) as engine_type,
              mock.patch("tushare_integration.v2_build._build_timeout", return_value=mock.MagicMock()),
              mock.patch("tushare_integration.v2_build._run_guarded_batch", side_effect=[None, RuntimeError("OOM")]) as run):
            engine_type.return_value = mock.Mock()
            path = Path(tmp) / "report.json"
            with self.assertRaisesRegex(RuntimeError, "OOM"):
                execute_build(self.manager, "candidate", report_path=path, batch_count=3, monitor_resources=True)
            report = json.loads(path.read_text())
        self.assertEqual([row["status"] for row in report["batches"]], ["built", "failed", "pending"])
        self.assertEqual(report["batch_count"], 3)
        engine_type.assert_called_once_with(self.manager.settings, send_receive_timeout=3, autogenerate_session_id=False)
        self.assertEqual(run.call_count, 2)
        self.assertEqual(run.call_args.args[3]["max_memory_usage"], 360 * (1 << 30))
        for call, stock in zip(self.manager.render_sync_sql.call_args_list, ("a", "b"), strict=True):
            self.assertEqual(call.kwargs, {"target_table_name": "candidate", "instrument_ids": [stock],
                                           "fixed_dates": dates, "build_time_ms": report["build_time_ms"]})

    def test_daily_batch_build_runs_without_resource_polling_or_host_stop(self):
        dates = {"first_day": "2010-01-01"}
        plan = [([stock], 2) for stock in ("a", "b", "c", "d")]
        with (tempfile.TemporaryDirectory() as tmp,
              mock.patch.object(self.manager.settings.database, "host", "clickhouse.internal"),
              mock.patch("tushare_integration.v2_build._stock_plan", return_value=(dates, plan)),
              mock.patch("tushare_integration.v2_build._host_used_bytes", return_value=HOST_MEMORY_LIMIT) as host_memory,
              mock.patch("tushare_integration.v2_build._run_guarded_batch") as guarded):
            result = execute_build(self.manager, "candidate", report_path=Path(tmp) / "report.json", batch_count=4)
        self.assertEqual(result["status"], "validated")
        self.assertEqual([batch["status"] for batch in result["batches"]], ["built"] * 4)
        self.assertNotIn("host_peak_bytes", result)
        self.assertNotIn("query_metrics", result)
        host_memory.assert_not_called()
        guarded.assert_not_called()
        calls = self.engine.query.call_args_list
        self.assertEqual(len(calls), 5)
        for call, batch in zip(calls[1:], result["batches"], strict=True):
            self.assertEqual(call.kwargs["settings"]["max_memory_usage"], BATCH_MEMORY_LIMIT)
            self.assertEqual(call.kwargs["settings"]["query_id"], batch["query_id"])

    def test_host_guard_cancels_only_current_batch_at_limit(self):
        monitor = mock.Mock()
        batch = {"number": 1, "query_id": "abc"}
        with mock.patch("tushare_integration.v2_build._host_used_bytes", side_effect=[0, HOST_MEMORY_LIMIT]):
            with self.assertRaisesRegex(RuntimeError, "800 GiB"):
                _run_guarded_batch(self.engine, monitor, "INSERT", {"max_memory_usage": BATCH_MEMORY_LIMIT}, batch, {})
        monitor.query.assert_called_once_with("KILL QUERY WHERE query_id='abc' SYNC")
        self.engine.query.assert_called_once_with("INSERT", settings={"max_memory_usage": BATCH_MEMORY_LIMIT, "query_id": "abc"})

    def test_poll_error_does_not_override_a_completed_insert(self):
        monitor = mock.Mock()
        monitor.query.side_effect = RuntimeError("poll timed out")
        batch = {"number": 1, "query_id": "abc"}
        with (mock.patch("tushare_integration.v2_build._host_used_bytes", return_value=0),
              mock.patch("tushare_integration.v2_build.ThreadPoolExecutor") as executor):
            future = executor.return_value.__enter__.return_value.submit.return_value
            future.done.return_value = True
            _run_guarded_batch(self.engine, monitor, "INSERT", {"max_memory_usage": BATCH_MEMORY_LIMIT}, batch, {})
        future.result.assert_called_once_with()
        monitor.query.assert_called_once()
        self.assertEqual(batch["monitor_error_count"], 1)

    def test_source_inventory_accepts_plain_merge_but_rejects_mutation_or_new_rows(self):
        def part(first, last, level, rows):
            return {"table": "dwd_stock_limit", "partition_id": "2019", "name": f"2019_{first}_{last}_{level}",
                    "min_block_number": first, "max_block_number": last, "level": level,
                    "rows": rows, "bytes_on_disk": rows * 10, "data_version": first}

        before = {"tables": [{"name": "dwd_stock_limit", "engine": "MergeTree", "create_table_query": "ENGINE = MergeTree"}],
                  "columns": [], "parts": [part(214, 214, 0, 100), part(230, 230, 0, 150)]}
        after = {**before, "parts": [part(214, 230, 1, 250)]}
        self.assertTrue(_only_compaction(before, after))
        for field, value in (("rows", 251), ("data_version", 231), ("level", 0), ("max_block_number", 231)):
            with self.subTest(field=field):
                changed = deepcopy(after)
                changed["parts"][0][field] = value
                self.assertFalse(_only_compaction(before, changed))
        self.assertFalse(_only_compaction(before, {**after, "parts": [*after["parts"], part(231, 231, 0, 1)]}))
