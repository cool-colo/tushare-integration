from datetime import date
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest import mock

import yaml

from tushare_integration.manager import CrawlManager


class JobUpdateTypeTest(unittest.TestCase):
    def test_update_type_aliases(self):
        self.assertEqual(CrawlManager.normalize_update_type("daily"), "incremental")
        self.assertEqual(CrawlManager.normalize_update_type("incremental"), "incremental")
        self.assertEqual(CrawlManager.normalize_update_type("fully"), "full")
        self.assertEqual(CrawlManager.normalize_update_type("full"), "full")
        self.assertIsNone(CrawlManager.normalize_update_type(None))

    def test_filter_job_spiders_by_update_type_defaults_to_incremental(self):
        job = {
            "name": "stock/example",
            "spiders": [
                {"name": "stock/example/daily_spider"},
                {"name": "stock/example/full_spider", "update_type": "full"},
                {"name": "stock/example/both_spider", "update_types": ["incremental", "full"]},
                {"name": "stock/example/disabled_spider", "enabled": False},
            ],
        }

        self.assertEqual(
            [spider["name"] for spider in CrawlManager.filter_job_spiders_by_update_type(job, None)],
            [
                "stock/example/daily_spider",
                "stock/example/full_spider",
                "stock/example/both_spider",
            ],
        )
        self.assertEqual(
            [spider["name"] for spider in CrawlManager.filter_job_spiders_by_update_type(job, "incremental")],
            [
                "stock/example/daily_spider",
                "stock/example/both_spider",
            ],
        )
        self.assertEqual(
            [spider["name"] for spider in CrawlManager.filter_job_spiders_by_update_type(job, "full")],
            [
                "stock/example/full_spider",
                "stock/example/both_spider",
            ],
        )

    def test_stock_market_job_skips_disabled_legacy_apis(self):
        jobs_path = Path(__file__).resolve().parents[1] / "jobs.yaml"
        jobs = yaml.safe_load(jobs_path.read_text(encoding="utf-8"))
        stock_market_job = next(job for job in jobs["cronjob"] if job["name"] == "stock/market")

        full_spiders = [
            spider["name"]
            for spider in CrawlManager.filter_job_spiders_by_update_type(stock_market_job, "full")
        ]
        incremental_spiders = [
            spider["name"]
            for spider in CrawlManager.filter_job_spiders_by_update_type(stock_market_job, "incremental")
        ]

        self.assertNotIn("stock/market/concept", full_spiders)
        self.assertNotIn("stock/market/concept_detail", full_spiders)
        self.assertNotIn("stock/market/stk_account_old", full_spiders)
        self.assertNotIn("stock/market/concept", incremental_spiders)
        self.assertNotIn("stock/market/concept_detail", incremental_spiders)
        self.assertIn("stock/market/dc_concept", incremental_spiders)
        self.assertIn("stock/market/dc_concept_cons", incremental_spiders)

    def test_stock_quotes_job_skips_disabled_legacy_apis(self):
        jobs_path = Path(__file__).resolve().parents[1] / "jobs.yaml"
        jobs = yaml.safe_load(jobs_path.read_text(encoding="utf-8"))
        stock_quotes_job = next(job for job in jobs["cronjob"] if job["name"] == "stock/quotes")

        all_spiders = [
            spider["name"]
            for spider in CrawlManager.filter_job_spiders_by_update_type(stock_quotes_job, None)
        ]
        full_spiders = [
            spider["name"]
            for spider in CrawlManager.filter_job_spiders_by_update_type(stock_quotes_job, "full")
        ]

        self.assertNotIn("stock/quotes/ggt_monthly", all_spiders)
        self.assertNotIn("stock/quotes/ggt_monthly", full_spiders)

    def test_price_pre_batch_spiders_are_not_in_default_jobs(self):
        jobs_path = Path(__file__).resolve().parents[1] / "jobs.yaml"
        jobs = yaml.safe_load(jobs_path.read_text(encoding="utf-8"))
        configured_spiders = {
            spider["name"]
            for job in jobs["cronjob"]
            for spider in job["spiders"]
        }

        self.assertFalse(
            configured_spiders
            & {
                "stock/basic/stock_basic",
                "stock/basic/trade_cal",
                "stock/quotes/daily",
            }
        )

    def test_price_pre_batch_declares_ordered_incremental_spiders(self):
        jobs_path = Path(__file__).resolve().parents[1] / "pre_job.yaml"
        jobs = yaml.safe_load(jobs_path.read_text(encoding="utf-8"))
        pre_job = next(job for job in jobs["cronjob"] if job["name"] == "pre/stock-eod-price")

        self.assertEqual(
            [spider["name"] for spider in pre_job["spiders"]],
            [
                "stock/basic/stock_basic",
                "stock/basic/trade_cal",
                "stock/quotes/daily",
            ],
        )
        self.assertEqual(
            [spider["name"] for spider in CrawlManager.filter_job_spiders_by_update_type(pre_job, "incremental")],
            [
                "stock/basic/stock_basic",
                "stock/basic/trade_cal",
                "stock/quotes/daily",
            ],
        )

    def test_filter_job_spiders_rejects_unknown_update_type(self):
        with self.assertRaisesRegex(ValueError, "Unsupported update_type"):
            CrawlManager.normalize_update_type("nightly")

    def test_index_daily_job_is_incremental(self):
        jobs_path = Path(__file__).resolve().parents[1] / "jobs.yaml"
        jobs = yaml.safe_load(jobs_path.read_text(encoding="utf-8"))
        index_quotes_job = next(job for job in jobs["cronjob"] if job["name"] == "index/quotes")

        incremental_spiders = [
            spider["name"]
            for spider in CrawlManager.filter_job_spiders_by_update_type(index_quotes_job, "incremental")
        ]
        full_spiders = [
            spider["name"]
            for spider in CrawlManager.filter_job_spiders_by_update_type(index_quotes_job, "full")
        ]

        self.assertIn("index/quotes/index_daily", incremental_spiders)
        self.assertIn("index/quotes/index_daily", full_spiders)
        self.assertIn("index/quotes/index_weight", full_spiders)

    def test_run_sequence_passes_update_type_to_each_spider(self):
        manager = object.__new__(CrawlManager)
        manager.process = mock.Mock()
        manager.run_spiders_in_sequence(["first", "second"], update_type="incremental")
        manager.process.crawl.assert_called_once_with("first", job_update_type="incremental")
        callback = manager.process.crawl.return_value.addCallback.call_args.args[0]
        callback(None)
        self.assertEqual(manager.process.crawl.call_args, mock.call("second", job_update_type="incremental"))

    def test_scheduler_job_runs_one_spider_and_requires_target_in_raw_and_latest(self):
        manager = object.__new__(CrawlManager)
        manager.settings = SimpleNamespace(database=SimpleNamespace(db_name="market"))
        manager.process = mock.Mock()
        manager.get_spiders_by_job = mock.Mock(return_value=["stock/margin/margin_detail"])
        manager.get_all_spiders = mock.Mock()
        manager.run_spiders_in_sequence = mock.Mock()
        manager.report = mock.Mock()
        manager.raise_for_signal = mock.Mock()
        from tushare_integration.spiders.stock.margin import MarginDetailSpider

        manager.process.spider_loader.load.return_value = MarginDetailSpider
        target = date(2026, 12, 11)
        with mock.patch("tushare_integration.manager.DatabaseEngineFactory.create") as engine:
            query = engine.return_value.query_df
            query.side_effect = [SimpleNamespace(empty=False), SimpleNamespace(empty=True)]
            with self.assertRaisesRegex(RuntimeError, "2026-12-11 in margin_detail_raw"):
                manager.run_job("airflow", "incremental", through_date=target,
                                no_dependencies=True, require_coverage=True)
            self.assertIn("`trade_date` = '2026-12-11'", query.call_args.args[0])
        manager.get_all_spiders.assert_not_called()
        manager.run_spiders_in_sequence.assert_called_once_with(
            ["stock/margin/margin_detail"], update_type="incremental", through_date=target,
        )

    def test_scheduler_job_fails_when_no_spiders_match(self):
        manager = object.__new__(CrawlManager)
        manager.get_spiders_by_job = mock.Mock(return_value=[])
        manager.run_spiders_in_sequence = mock.Mock()
        with self.assertRaisesRegex(ValueError, "No spiders matched job=airflow"):
            manager.run_job("airflow", "incremental", no_dependencies=True)
        manager.run_spiders_in_sequence.assert_not_called()
