"""Exercise real query selection and durable state across separate spider runs."""

import datetime
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

import pandas as pd
from jinja2 import Template
from scrapy.http import TextResponse

from tushare_integration.cyq_chips_progress import CyqChipsProgressStore
from tushare_integration.spiders.stock.special import CyqChipsSpider
from tushare_integration.spiders.tushare import DailySpider


class StateDB:
    def __init__(self, stocks):
        self.conn = sqlite3.connect(":memory:")
        self.queries = []
        self.fail_table = None
        self.conn.executescript("""
            CREATE TABLE stock_basic(ts_code TEXT, list_date TEXT, delist_date TEXT);
            CREATE TABLE daily(ts_code TEXT, trade_date TEXT);
            CREATE TABLE cyq_chips(ts_code TEXT, trade_date TEXT, price REAL, percent REAL);
            CREATE TABLE cyq_chips_started_windows(ts_code TEXT, start_date TEXT, end_date TEXT, started_at TEXT);
            CREATE TABLE cyq_chips_completed_windows(ts_code TEXT, start_date TEXT, end_date TEXT, completed_at TEXT);
        """)
        for code in stocks:
            self.conn.execute("INSERT INTO stock_basic VALUES (?, ?, NULL)", (code, "1991-04-03"))
            self.add_daily(code, "2026-11-05")
        self.conn.commit()

    def add_daily(self, code, date):
        self.conn.execute("INSERT INTO daily VALUES (?, ?)", (code, date))
        self.conn.commit()

    def add_bucket(self, code, date, price=10.):
        self.conn.execute("INSERT INTO cyq_chips VALUES (?, ?, ?, 1.)", (code, date, price))
        self.conn.commit()

    def query_df(self, sql):
        self.queries.append(sql)
        return pd.read_sql_query(sql.replace("default.", ""), self.conn)

    def upsert(self, table, schema, data):
        if table == self.fail_table:
            raise RuntimeError(f"injected write failure: {table}")
        for row in data.to_dict("records"):
            values = [
                value.isoformat() if isinstance(value, (datetime.date, datetime.datetime)) else value
                for value in row.values()
            ]
            self.conn.execute(
                f"INSERT INTO {table} ({','.join(row)}) VALUES ({','.join('?' for _ in row)})", values
            )
        self.conn.commit()

    def persist(self, item):
        for row in item["data"].to_dict("records"):
            self.add_bucket(row["ts_code"], DailySpider.parse_date_value(row["trade_date"]).isoformat(), row["price"])

    def count(self, table):
        return self.conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


class CyqChipsRecoveryTest(unittest.TestCase):
    def setUp(self):
        self.db = StateDB(["000001.SZ"])
        self.addCleanup(lambda: self.db.conn.close())

    def spider(self, *, cap=0, backfill=False, update_type="full"):
        spider = CyqChipsSpider(job_update_type=update_type)
        spider.spider_settings = SimpleNamespace(
            tushare_url="https://api.tushare.pro", tushare_token="test",
            database=SimpleNamespace(db_name="default", db_type="clickhouse"),
            cyq_chips_max_requests_per_run=cap, cyq_chips_request_chunk_trade_days=1,
        )
        spider.custom_settings = spider.custom_settings | {"BACKFILL_GAPS": backfill}
        spider.db_engine = self.db
        spider.progress_store = CyqChipsProgressStore(spider.spider_settings)
        return spider

    @staticmethod
    def params(request):
        return json.loads(request.body)["params"]

    def response(self, request, *, empty=False, price=10.):
        params = self.params(request)
        rows = [] if empty else [[params["ts_code"], params["start_date"], price, 1.]]
        return TextResponse(url=request.url, request=request, encoding="utf-8", body=json.dumps({
            "code": 0, "data": {"fields": ["ts_code", "trade_date", "price", "percent"], "items": rows},
        }).encode())

    def first_page(self, spider):
        request = list(spider.start_requests())[0]
        response = self.response(request)
        outputs = list(spider.parse(response))
        return request, response, outputs

    def assert_retry_date(self, *, backfill=False):
        retry = self.spider(backfill=backfill)
        requests = list(retry.start_requests())
        self.assertEqual(len(requests), 1)
        self.assertEqual(self.params(requests[0])["start_date"], "20261105")
        self.assertEqual(self.params(requests[0])["offset"], 0)

    def test_persisted_first_page_does_not_hide_unfinished_window(self):
        first = self.spider()
        request, response, outputs = self.first_page(first)
        self.assertEqual(self.db.count("cyq_chips_started_windows"), 1)
        self.db.persist(outputs[0])
        first.on_item_scraped(outputs[0], response, first)
        self.assertEqual(self.db.count("cyq_chips_completed_windows"), 0)
        self.assert_retry_date()
        self.assert_retry_date(backfill=True)

    def test_restart_before_any_response_retries_registered_window(self):
        list(self.spider().start_requests())
        self.assertEqual(self.db.count("cyq_chips"), 0)
        self.assert_retry_date()

    def test_started_record_must_be_stored_before_request_is_emitted(self):
        self.db.fail_table = "cyq_chips_started_windows"
        spider = self.spider()
        with self.assertRaisesRegex(RuntimeError, "injected write failure"):
            list(spider.start_requests())
        self.assertEqual(spider.request_count, 0)
        self.assertEqual(self.db.count("cyq_chips_started_windows"), 0)

    def test_failed_pipeline_leaves_window_pending_after_terminal_page(self):
        first = self.spider()
        request, response, outputs = self.first_page(first)
        self.db.persist(outputs[0])
        list(first.parse(self.response(outputs[1], empty=True)))
        # A later pipeline fails after business insertion, so no item_scraped signal fires.
        self.assertEqual(self.db.count("cyq_chips_completed_windows"), 0)
        self.assert_retry_date()

    def test_recovery_keeps_original_window_when_chunk_size_changes(self):
        self.db.add_daily("000001.SZ", "2026-11-06")
        first = self.spider()
        first.spider_settings.cyq_chips_request_chunk_trade_days = 2
        request = list(first.start_requests())[0]
        response = self.response(request).replace(body=json.dumps({
            "code": 0,
            "data": {"fields": ["ts_code", "trade_date", "price", "percent"],
                     "items": [["000001.SZ", "20261106", 10., 1.]]},
        }).encode())
        outputs = list(first.parse(response))
        self.db.persist(outputs[0])
        first.on_item_scraped(outputs[0], response, first)
        retry = self.spider()
        replay = list(retry.start_requests())[0]
        self.assertEqual(self.params(replay)["start_date"], "20261105")
        self.assertEqual(self.params(replay)["end_date"], "20261106")
        self.assertEqual(self.params(replay)["offset"], 0)

    def test_failed_completion_write_retries_despite_persisted_business_data(self):
        first = self.spider()
        request, response, outputs = self.first_page(first)
        self.db.persist(outputs[0])
        first.on_item_scraped(outputs[0], response, first)
        self.db.fail_table = "cyq_chips_completed_windows"
        with self.assertRaisesRegex(RuntimeError, "injected write failure"):
            list(first.parse(self.response(outputs[1], empty=True)))
        self.db.fail_table = None
        self.assert_retry_date()

    def test_confirmed_window_is_not_retried_in_default_or_gap_mode(self):
        first = self.spider()
        request, response, outputs = self.first_page(first)
        self.db.persist(outputs[0])
        first.on_item_scraped(outputs[0], response, first)
        list(first.parse(self.response(outputs[1], empty=True)))
        self.assertEqual(self.db.count("cyq_chips_completed_windows"), 1)
        self.assertEqual(list(self.spider().start_requests()), [])
        self.assertEqual(list(self.spider(backfill=True).start_requests()), [])

    def test_empty_window_does_not_repeat_and_second_stock_advances_with_cap_one(self):
        for backfill in (False, True):
            with self.subTest(backfill=backfill):
                self.db.conn.close()
                self.db = StateDB(["000001.SZ", "000002.SZ"])
                seen = []
                for _ in range(2):
                    spider = self.spider(cap=1, backfill=backfill)
                    request = list(spider.start_requests())[0]
                    seen.append(self.params(request)["ts_code"])
                    self.assertEqual(list(spider.parse(self.response(request, empty=True))), [])
                    self.assertEqual(spider.request_count, 1)
                self.assertEqual(seen, ["000001.SZ", "000002.SZ"])
                self.assertEqual(list(self.spider(backfill=backfill).start_requests()), [])

    def test_backlog_is_rotated_between_stocks_within_run(self):
        self.db.conn.close()
        self.db = StateDB(["000001.SZ", "000002.SZ"])
        self.db.add_daily("000001.SZ", "2026-11-06")
        spider = self.spider(cap=2)
        request = list(spider.start_requests())[0]
        next_request = list(spider.parse(self.response(request, empty=True)))[0]
        self.assertEqual(self.params(next_request)["ts_code"], "000002.SZ")
        self.assertEqual(list(spider.parse(self.response(next_request, empty=True))), [])

    def test_failed_first_stock_does_not_starve_other_stock_on_next_run(self):
        self.db.conn.close()
        self.db = StateDB(["000001.SZ", "000002.SZ"])
        first = self.spider(cap=1)
        request = list(first.start_requests())[0]
        response = self.response(request).replace(body=json.dumps({"code": -2001, "msg": "bad parameters"}).encode())
        with self.assertRaisesRegex(RuntimeError, "request failed"):
            list(first.parse(response))
        second = self.spider(cap=1)
        next_request = list(second.start_requests())[0]
        self.assertEqual(self.params(next_request)["ts_code"], "000002.SZ")
        list(second.parse(self.response(next_request, empty=True)))
        self.assert_retry_date()

    def test_request_cap_mid_pagination_keeps_retryable_window(self):
        first = self.spider(cap=2)
        request, response, outputs = self.first_page(first)
        self.db.persist(outputs[0])
        first.on_item_scraped(outputs[0], response, first)
        next_response = self.response(outputs[1], price=11.)
        final_outputs = list(first.parse(next_response))
        self.assertEqual(len(final_outputs), 1)
        self.db.persist(final_outputs[0])
        first.on_item_scraped(final_outputs[0], next_response, first)
        self.assertEqual(first.request_count, 2)
        self.assertEqual(self.db.count("cyq_chips_completed_windows"), 0)
        self.assert_retry_date()

    def test_recovered_empty_window_is_not_duplicated_by_normal_query_in_same_run(self):
        list(self.spider(cap=1).start_requests())
        self.db.add_daily("000001.SZ", "2026-11-06")
        retry = self.spider()
        request = list(retry.start_requests())[0]
        self.assertEqual(self.params(request)["start_date"], "20261105")
        next_request = list(retry.parse(self.response(request, empty=True)))[0]
        self.assertEqual(self.params(next_request)["start_date"], "20261106")

    def test_full_job_with_old_business_rows_does_not_request_old_history(self):
        self.db.add_daily("000001.SZ", "2020-01-02")
        self.db.add_bucket("000001.SZ", "2026-11-04")
        requests = list(self.spider(update_type="full").start_requests())
        self.assertEqual([self.params(request)["start_date"] for request in requests], ["20261105"])
        self.assertEqual(self.db.count("cyq_chips_started_windows"), 1)
        self.assertTrue(any("trade_date > '2026-11-04'" in query for query in self.db.queries))

    def test_legacy_partial_rows_without_started_record_are_not_historically_rescanned(self):
        self.db.add_daily("000001.SZ", "2020-01-02")
        self.db.add_bucket("000001.SZ", "2026-11-05")
        self.assertEqual(list(self.spider(update_type="full").start_requests()), [])
        self.assertEqual(self.db.count("cyq_chips_started_windows"), 0)


@unittest.skipUnless(shutil.which("clickhouse-local"), "clickhouse-local is required")
class CyqChipsClickHouseSQLTest(unittest.TestCase):
    def test_schema_pending_selection_and_recent_boundary_execute_on_clickhouse(self):
        settings = SimpleNamespace(database=SimpleNamespace(db_name="default"))
        store = CyqChipsProgressStore(settings)
        conn = mock.Mock()
        conn.query_df.return_value = pd.DataFrame(columns=["start_date", "end_date"])
        store.get_pending_windows(conn, "000001.SZ")
        pending_sql = conn.query_df.call_args.args[0]
        store.get_last_attempts(conn)
        attempts_sql = conn.query_df.call_args.args[0]
        spider = CyqChipsSpider(job_update_type="full")
        spider.spider_settings = settings
        conn.query_df.side_effect = [
            pd.DataFrame({"latest_trade_date": [pd.Timestamp("2026-11-05")]}),
            pd.DataFrame(columns=["trade_date"]),
        ]
        spider.get_missing_trade_dates(conn, "000001.SZ", excluded_windows=[])
        normal_sql = conn.query_df.call_args.args[0]

        root = Path(__file__).resolve().parents[1]
        template = Template((root / "tushare_integration/schema/template/clickhouse/table.jinja2").read_text())
        sql = []
        for table, schema in (
            (store.STARTED_TABLE_NAME, store.started_schema),
            (store.WINDOWS_TABLE_NAME, store.windows_schema),
        ):
            sql.append(template.render(db_name="default", table_name=table, template_params={}, **schema) + ";")
        sql += [
            "CREATE TABLE daily (ts_code String, trade_date Date32) ENGINE=Memory;",
            "INSERT INTO daily VALUES ('000001.SZ','2020-01-02'),('000001.SZ','2026-11-05'),('000001.SZ','2026-11-06');",
            "INSERT INTO cyq_chips_started_windows VALUES "
            "('000001.SZ','2026-11-05','2026-11-05','2026-11-05 09:10:00'),"
            "('000001.SZ','2026-11-05','2026-11-05','2026-11-05 09:20:00');",
            f"SELECT count() AS pending_before FROM ({pending_sql}) FORMAT JSONEachRow;",
            normal_sql + " FORMAT JSONEachRow;",
            attempts_sql + " FORMAT JSONEachRow;",
            "INSERT INTO cyq_chips_completed_windows VALUES ('000001.SZ','2026-11-05','2026-11-05',now());",
            f"SELECT count() AS pending_after FROM ({pending_sql}) FORMAT JSONEachRow;",
        ]
        with tempfile.TemporaryDirectory(prefix="cyq-recovery-sql-") as tmp:
            query_file = Path(tmp) / "test.sql"
            query_file.write_text("\n".join(sql))
            result = subprocess.run(
                ["clickhouse-local", "--multiquery", "--max_threads", "2", "--path", str(Path(tmp) / "db"),
                 "--queries-file", str(query_file)],
                capture_output=True, text=True, timeout=30,
            )
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
        self.assertEqual(rows[0], {"pending_before": 1})
        self.assertEqual(rows[1], {"trade_date": "2026-11-06"})
        self.assertEqual(rows[2]["last_attempt_at"], "2026-11-05 09:20:00.000")
        self.assertEqual(rows[3], {"pending_after": 0})

