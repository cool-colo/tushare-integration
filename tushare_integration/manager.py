from datetime import date
import json
import logging
import re
import signal
import uuid

import scrapy.crawler
import scrapy.signals
import yaml
from scrapy.signalmanager import dispatcher

from tushare_integration.db_engine import DatabaseEngineFactory
from tushare_integration.reporters import ReporterLoader
from tushare_integration.replay import DateReplayPlan, make_date_replay_spider
from tushare_integration.settings import TushareIntegrationSettings


TUSHARE_RATE_LIMIT_MESSAGE_FRAGMENTS = (
    "频率超限",
    "rate limit",
)

DEFAULT_UPDATE_TYPE = "incremental"
UPDATE_TYPE_ALIASES = {
    "daily": "incremental",
    "incremental": "incremental",
    "full": "full",
    "fully": "full",
}
VALID_UPDATE_TYPES = set(UPDATE_TYPE_ALIASES.values())


class _CriticalErrorLogHandler(logging.Handler):
    """记录CRITICAL级别日志，用于捕获Scrapy/Twisted未处理的致命错误。

    这些错误(如下载器/引擎加载失败)不会触发spider_error信号，若不捕获，
    爬虫会崩溃但进程仍以退出码0结束，导致下游误判为成功。
    """

    def __init__(self, sink: list[str]):
        super().__init__(level=logging.CRITICAL)
        self._sink = sink

    def emit(self, record: logging.LogRecord) -> None:
        try:
            self._sink.append(self.format(record))
        except Exception:  # pragma: no cover - 记录失败不应影响主流程
            pass


class CrawlManager(object):
    def __init__(self):
        self.batch_id = uuid.uuid1().hex
        self.settings = TushareIntegrationSettings.model_validate(
            yaml.safe_load(open('config.yaml', 'r', encoding='utf8').read())
        )

        self.process = scrapy.crawler.CrawlerProcess(self.get_settings())

        signal.signal(signal.SIGINT, self.stop)
        signal.signal(signal.SIGTERM, self.stop)

        self.signals = []
        dispatcher.connect(self.append_signal, signal=scrapy.signals.item_error)
        dispatcher.connect(self.append_signal, signal=scrapy.signals.spider_error)

        # 捕获引擎启动失败/未处理的Deferred错误等不会触发spider_error信号的致命错误
        # (例如依赖版本不兼容导致下载器加载失败)，避免爬虫崩溃却以退出码0"假成功"
        self.critical_errors: list[str] = []
        self._critical_log_handler = _CriticalErrorLogHandler(self.critical_errors)
        logging.getLogger().addHandler(self._critical_log_handler)

    def list_spiders(self, spider: str | None = None) -> list[str]:
        """
        列出所有spider
        :param spider: 通配符
        :return: spider列表
        """
        # 获取spiders列表
        spiders = self.process.spider_loader.list()
        # 过滤
        if spider:
            spiders = [s for s in spiders if re.fullmatch(spider, s)]
        return spiders

    @staticmethod
    def get_signal_name(scrapy_signal):
        if scrapy_signal == scrapy.signals.item_error:
            return "item_error"
        if scrapy_signal == scrapy.signals.spider_error:
            return "spider_error"
        return str(scrapy_signal)

    @staticmethod
    def get_failure_message(failure):
        if failure is None:
            return ""
        if getattr(failure, "value", None) is not None:
            return repr(failure.value)
        if hasattr(failure, "getErrorMessage"):
            return failure.getErrorMessage()
        return str(failure)

    @classmethod
    def describe_signal(cls, scrapy_signal):
        response = scrapy_signal.get("response")
        response_url = getattr(response, "url", "")
        response_params = getattr(response, "meta", {}).get("params", {}) if response else {}
        spider = scrapy_signal.get("spider")
        spider_name = getattr(spider, "name", "")
        failure_message = cls.get_failure_message(scrapy_signal.get("failure"))

        parts = [f"signal={cls.get_signal_name(scrapy_signal.get('signal'))}"]
        if spider_name:
            parts.append(f"spider={spider_name}")
        if response_url:
            parts.append(f"response={response_url}")
        if response_params:
            parts.append(f"params={response_params}")
        if failure_message:
            parts.append(f"error={failure_message}")
        return " ".join(parts)

    @classmethod
    def is_rate_limit_signal(cls, scrapy_signal) -> bool:
        failure_message = cls.get_failure_message(scrapy_signal.get("failure"))
        if any(fragment in failure_message for fragment in TUSHARE_RATE_LIMIT_MESSAGE_FRAGMENTS):
            return True

        response = scrapy_signal.get("response")
        response_text = getattr(response, "text", None)
        if not response_text:
            return False

        try:
            payload = json.loads(response_text)
            code = int(payload.get("code", 0))
        except (json.JSONDecodeError, TypeError, ValueError):
            return False
        return code // 100 == 402

    def append_signal(self, signal, sender=None, item=None, response=None, spider=None, failure=None, **kwargs):
        if not any(
            [
                s['signal'] == signal
                and s['spider'] == spider
                and self.get_failure_message(s.get('failure')) == self.get_failure_message(failure)
                for s in self.signals
            ]
        ):
            self.signals.append(
                {
                    'signal': signal,
                    'sender': sender,
                    'item': item,
                    'response': response,
                    'spider': spider,
                    'failure': failure,
                }
            )

    def get_settings(self):
        settings = self.settings.get_settings()
        settings['LOG_LEVEL'] = 'INFO'
        settings['BATCH_ID'] = self.batch_id
        return settings

    @staticmethod
    def get_dependencies(spiders: list[str]) -> list[str]:
        dependencies = []
        for spider in spiders:
            with open(f"tushare_integration/schema/{spider}.yaml", 'r', encoding='utf8') as f:
                schema = yaml.safe_load(f.read())
            dependencies.extend(schema.get('dependencies', []))
        return list(set(dependencies))

    @staticmethod
    def normalize_update_type(update_type: str | None) -> str | None:
        if update_type is None:
            return None

        normalized = UPDATE_TYPE_ALIASES.get(update_type.strip().lower())
        if normalized is None:
            valid_values = ", ".join(sorted(VALID_UPDATE_TYPES | set(UPDATE_TYPE_ALIASES.keys())))
            raise ValueError(f"Unsupported update_type {update_type!r}; expected one of: {valid_values}")
        return normalized

    @classmethod
    def get_job_spider_update_types(cls, job: dict, spider: dict) -> set[str]:
        update_types = spider.get("update_types", spider.get("update_type", job.get("update_type", DEFAULT_UPDATE_TYPE)))
        if isinstance(update_types, str):
            update_types = [update_types]

        return {cls.normalize_update_type(update_type) for update_type in update_types}

    @classmethod
    def spider_matches_update_type(cls, job: dict, spider: dict, update_type: str | None) -> bool:
        if spider.get("enabled", True) is False:
            return False

        normalized_update_type = cls.normalize_update_type(update_type)
        if normalized_update_type is None:
            return True
        return normalized_update_type in cls.get_job_spider_update_types(job, spider)

    @classmethod
    def filter_job_spiders_by_update_type(cls, job: dict, update_type: str | None) -> list[dict]:
        return [
            spider
            for spider in job.get("spiders", [])
            if cls.spider_matches_update_type(job, spider, update_type)
        ]

    def get_spiders_by_job(self, job_name: str, update_type: str | None = None) -> list[str]:
        with open("jobs.yaml", 'r', encoding='utf8') as f:
            jobs = yaml.safe_load(f.read())
        for job in jobs['cronjob']:
            if job['name'] == job_name:
                selected_spiders = []
                for spider in self.filter_job_spiders_by_update_type(job, update_type):
                    for spider_name in self.list_spiders(spider['name']):
                        if spider_name not in selected_spiders:
                            selected_spiders.append(spider_name)
                return selected_spiders
        raise ValueError(f"Job {job_name} not found")

    def run_spiders_in_sequence(self, spiders: list[str], update_type: str | None = None,
                                *, through_date: date | None = None):
        logging.error(spiders)

        if len(spiders) == 0:
            return

        crawl_kwargs = {"job_update_type": update_type} if update_type is not None else {}
        if through_date is not None:
            crawl_kwargs["job_through_date"] = through_date
        deferred = self.process.crawl(spiders[0], **crawl_kwargs)
        deferred.addErrback(self._record_crawl_failure, spiders[0])
        if len(spiders) > 1:
            date_options = {"through_date": through_date} if through_date is not None else {}
            deferred.addCallback(lambda _: self.run_spiders_in_sequence(
                spiders[1:], update_type=update_type, **date_options
            ))

    def _record_crawl_failure(self, failure, spider_name):
        # 引擎/下载器启动阶段的失败不会触发spider_error信号，在此显式记录
        detail = failure.getTraceback() if hasattr(failure, "getTraceback") else str(failure)
        logging.error("Crawl bootstrap failed for spider %s:\n%s", spider_name, detail)
        self.critical_errors.append(f"spider={spider_name}\n{detail}")

    def run_job(self, job_name: str, update_type: str | None = None, *,
                through_date: date | None = None, require_coverage: bool = False,
                no_dependencies: bool = False):
        normalized_update_type = self.normalize_update_type(update_type)
        spiders = self.get_spiders_by_job(job_name, update_type=normalized_update_type)
        if no_dependencies and not spiders:
            raise ValueError(f"No spiders matched job={job_name} update_type={update_type}")
        all_spiders = spiders if no_dependencies else self.get_all_spiders(spiders)
        if require_coverage and (through_date is None or len(spiders) != 1):
            raise ValueError("Date coverage requires one selected spider and an explicit cutoff")

        if len(all_spiders) == 0:
            logging.info("No spiders matched job=%s update_type=%s; skipping crawl.", job_name, update_type)
            return

        date_options = {"through_date": through_date} if through_date is not None else {}
        self.run_spiders_in_sequence(all_spiders, update_type=normalized_update_type, **date_options)
        self.process.start()

        self.report()
        # 如果有异常就抛出
        self.raise_for_signal()
        if require_coverage:
            from tushare_integration.spiders.tushare import DailySpider

            spider = self.process.spider_loader.load(spiders[0])()
            if not isinstance(spider, DailySpider):
                raise ValueError(f"Date coverage is unsupported for {spiders[0]}")
            db = self.settings.database.db_name
            engine = DatabaseEngineFactory.create(self.settings)
            for table in (spider.get_latest_table_name(), spider.get_raw_table_name()):
                rows = engine.query_df(
                    f"SELECT 1 FROM {db}.{table} WHERE `{spider.get_trade_date_field()}` = '{through_date}' LIMIT 1"
                )
                if rows.empty:
                    raise RuntimeError(f"{spiders[0]} has no stored coverage for {through_date} in {table}")

    def run_spider(self, spider: str):
        spiders = self.list_spiders(spider)
        all_spiders = self.get_all_spiders(spiders)

        self.run_spiders_in_sequence(all_spiders)
        self.process.start()

        self.report()
        # 如果有异常就抛出
        self.raise_for_signal()

    def run_date_replay(self, plan: DateReplayPlan) -> dict:
        crawler = self.process.create_crawler(make_date_replay_spider(plan))
        deferred = self.process.crawl(crawler)
        deferred.addErrback(self._record_crawl_failure, plan.spider_class.name)
        self.process.start()
        self.raise_for_signal()

        stats = crawler.stats.get_stats()
        completed = stats.get('item_scraped_count', 0) + stats.get('replay/empty_dates', 0)
        if completed != len(plan.trade_dates):
            raise RuntimeError(
                f'Replay incomplete: {completed}/{len(plan.trade_dates)} dates written. '
                'Some dates may already have been written; retry the requested dates after resolving the failure.'
            )
        return plan.describe() | {
            'batch_id': self.batch_id,
            'completed_dates': completed,
            'rows_received': stats.get('replay/rows_received', 0),
        }

    def get_all_spiders(self, spiders):
        dependencies = [spiders]
        # 采集服务不是并发安全的，开启依赖解析的情况下可能会导致数据出现重复等问题
        if not self.settings.parallel_mode:
            while self.get_dependencies(dependencies[-1]):
                dependencies.append(self.get_dependencies(dependencies[-1]))
        all_spiders = []
        # 从列表最后一个开始，因为最后一个是最底层的依赖
        for dependency in reversed(dependencies):
            for spider in dependency:
                if spider not in all_spiders:
                    all_spiders.append(spider)
        return all_spiders

    def raise_for_signal(self):
        # 致命错误：引擎启动失败/未处理的Deferred等(不会触发spider_error信号)
        critical_errors = getattr(self, "critical_errors", [])
        if critical_errors:
            error_details = "\n".join(critical_errors)
            raise RuntimeError(f"Critical errors captured:\n{error_details}")

        fatal_signals = [scrapy_signal for scrapy_signal in self.signals if not self.is_rate_limit_signal(scrapy_signal)]
        if fatal_signals:
            signal_details = "\n".join([self.describe_signal(scrapy_signal) for scrapy_signal in fatal_signals])
            raise RuntimeError(f"Scrapy signals captured:\n{signal_details}")

        for scrapy_signal in self.signals:
            logging.warning("Non-fatal Scrapy signal captured: %s", self.describe_signal(scrapy_signal))

    def get_report_content(self):
        content = f"批次ID：{self.batch_id}\n"

        critical_errors = getattr(self, "critical_errors", [])
        if critical_errors:
            content += "严重错误(采集失败)：\n"
            for error in critical_errors:
                # 只取首行摘要，避免钉钉消息过长
                content += f"- {error.splitlines()[0] if error.splitlines() else error}\n"

        db_engine = DatabaseEngineFactory.create(self.settings)

        for index, row in db_engine.query_df(
            f"select description,count from {self.settings.database.db_name}.tushare_integration_log "
            f"where batch_id = '{self.batch_id}'"
        ).iterrows():
            content += f"爬虫名称:{row['description']}  数据数量:{row['count']}\n"

        if self.signals:
            content += "警告信息：\n"
            for scrapy_signal in self.signals:
                if scrapy_signal['signal'] == scrapy.signals.item_error:
                    content += f"爬虫名称:{scrapy_signal['spider'].name} 警告信息:{self.describe_signal(scrapy_signal)}\n"
                elif scrapy_signal['signal'] == scrapy.signals.spider_error:
                    content += f"爬虫名称:{scrapy_signal['spider'].name} 警告信息:{self.describe_signal(scrapy_signal)}\n"
        return content

    def report(self):
        reporter_loader = ReporterLoader(self.get_settings())

        for reporter in reporter_loader.get_reporters():
            reporter.send_report(subject='数据更新通知', content=self.get_report_content())

    def stop(self, signum, frame):
        logging.info("caught stop signal, stopping...")
        self.process.stop()
