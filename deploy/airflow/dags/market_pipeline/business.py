"""Translate scheduler tasks to the existing business container commands."""

from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import date, time
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import tempfile
from typing import Literal

import yaml

from market_pipeline.catalog import read_yaml

APP = "/code/app"
DQC_TABLES = "dws_stock_factor_wide,dws_stock_factor_wide_v2"
DEFAULT_RICEQUANT_READY_TIME = "18:00"
TUSHARE_REPLAY = {
    "stock/quotes/daily",
    "stock/quotes/adj_factor",
    "stock/quotes/daily_basic",
    "stock/quotes/stk_limit",
    "stock/quotes/suspend_d",
    "fund/quotes/fund_daily",
    "fund/quotes/fund_adj",
    "stock/special/stk_factor",
}
RICEQUANT_DAILY_PROOF = {
    "index_daily", "index_components", "index_weights_ex", "option_daily",
    "option_contract_property", "stock_daily", "stock_open_auction", "stock_minute", "tick",
    "stock_performance_forecast", "stock_current_performance",
    "stock_connect_holding_details",
    "stock_connect", "stock_securities_margin",
}
RICEQUANT_CONSENSUS = {"stock_consensus_indicator", "stock_consensus_comp_indicators"}
TUSHARE_PREVIOUS_DWD = {"dwd_stock_margin_trading", "dwd_stock_northbound_holding"}
COMPLETE_WITHOUT_DATE_PROOF = "complete_without_date_proof"
TUSHARE_REGISTERED_NAMES = {
    f"stock/special/{name}": f"stock/limit/{name}"
    for name in ("limit_list_d", "hm_list", "hm_detail")
}


class BusinessError(RuntimeError):
    pass


class BusinessPaused(BusinessError):
    pass


@dataclass(frozen=True)
class Invocation:
    image_key: str
    args: tuple[str, ...]
    table: str | None = None
    generated_job: dict | None = None
    ready_time: str | None = None
    needs_logs: bool = False
    verifies_target: bool = False
    expected_target_date: date | None = None
    report_target_date: date | None = None


@dataclass(frozen=True)
class BusinessResult:
    status: str
    target_rows: int | Literal["not_applicable", "unavailable"] | None = None


def ricequant_ready_time(config, publication):
    configured = time.fromisoformat(
        str(config.get("daily_data_ready_time", DEFAULT_RICEQUANT_READY_TIME))
    )
    release = time.fromisoformat(publication)
    if configured == time.fromisoformat(DEFAULT_RICEQUANT_READY_TIME):
        return release
    return max(configured, release)


def invocation(spec, day, target, *, historical=False):
    table = spec.business_name or spec.name.removesuffix("__morning")
    common = ("python", "main.py")
    if spec.action == "tushare_crawl":
        spider = spec.business_name or spec.name.removesuffix("__late")
        spider = TUSHARE_REGISTERED_NAMES.get(spider, spider)
        if historical or spider == "stock/quotes/suspend_d":
            if spider not in TUSHARE_REPLAY or spec.full:
                raise BusinessError(
                    f"{spec.task_id} has no explicit historical crawl entry point"
                )
            return Invocation(
                "TUSHARE_BASIC_IMAGE",
                (*common, "run", "replay", spider, "--trade-date", target.isoformat()),
                verifies_target=spider != "stock/quotes/suspend_d",
            )
        job = {
            "cronjob": [
                {
                    "name": "airflow",
                    "cron_expr": "UnSupported",
                    "spiders": [
                        {
                            "name": spider,
                            **(
                                {"update_type": spec.job_type}
                                if spec.job_type != "all"
                                else {}
                            ),
                        },
                    ],
                }
            ]
        }
        args = (*common, "run", "job", "airflow", "--no-dependencies")
        if spec.job_type != "all":
            args += ("--update-type", spec.job_type)
        if not spec.full:
            args += ("--through-date", target.isoformat())
        verifies_target = not spec.full and (
            spec.rule == "previous_session" or spec.requires_target_coverage
        )
        if verifies_target:
            args += ("--require-coverage",)
        basic = spider.startswith("stock/basic/") or (
            not spec.full
            and spec.name in {"stock/quotes/daily", "stock/quotes/adj_factor"}
        )
        return Invocation(
            "TUSHARE_BASIC_IMAGE" if basic else "TUSHARE_IMAGE", args,
            generated_job=job, verifies_target=verifies_target,
        )
    if spec.action == "ricequant_crawl":
        if historical and spec.append_kind != "dated":
            raise BusinessError(f"{spec.task_id} uses the actual observation date")
        args = (
            "python",
            "-m",
            "ricequant_integration",
            "--config",
            f"{APP}/ricequant.yaml",
            "incremental",
            "--dataset",
            spec.name,
            "--report-target-date",
            target.isoformat(),
        )
        args += ("--end", target.isoformat())
        if not historical and spec.name == "stock_dividend_info":
            args += ("--resume-dividend-refresh",)
        if not historical and spec.name in RICEQUANT_CONSENSUS:
            args += ("--resume-consensus-refresh",)
        if historical:
            args += ("--start", target.isoformat())
        verifies_target = historical or spec.name in RICEQUANT_DAILY_PROOF
        if verifies_target:
            args += ("--require-covered-date", target.isoformat())
        else:
            args += ("--require-data-through", target.isoformat())
        # The per-dataset publication time also governs the scoped CLI config.
        ready = spec.time_of_day[:5] if target == day and spec.time_of_day else None
        return Invocation(
            "RICEQUANT_IMAGE", args, ready_time=ready, verifies_target=verifies_target,
            report_target_date=target,
        )
    if spec.action == "disclosure":
        return Invocation(
            "TUSHARE_DWD_IMAGE",
            (*common, "dwd", "sync-disclosure", table, "--as-of-date", target.isoformat()),
            table,
            needs_logs=True,
        )
    if spec.action in {"dwd", "dws"}:
        image_key = (
            "RICEQUANT_DWD_IMAGE"
            if spec.source == "ricequant"
            else f"TUSHARE_{spec.stage.upper()}_IMAGE"
        )
        verifies_target = spec.require_event_rows_over is not None or (
            spec.source == "tushare"
            and (spec.requires_target_coverage or (not spec.full and table in TUSHARE_PREVIOUS_DWD))
        )
        args = (*common, spec.stage, "sync", table)
        report_target = target if spec.source == "ricequant" and spec.action == "dwd" else None
        if report_target is not None:
            args += ("--report-target-date", report_target.isoformat())
        if verifies_target:
            args += ("--require-event-date", target.isoformat())
        if spec.require_event_rows_over is not None:
            args += ("--require-event-rows-over", str(spec.require_event_rows_over))
        return Invocation(
            image_key,
            args,
            table,
            needs_logs=table == "dws_stock_factor_wide_v2",
            verifies_target=verifies_target,
            expected_target_date=target if verifies_target else None,
            report_target_date=report_target,
        )
    if spec.action == "dqc":
        return Invocation(
            "TUSHARE_DQC_IMAGE",
            (
                *common,
                "quality",
                "dqc",
                "--layer",
                "dws",
                "--table",
                DQC_TABLES,
                "--as-of-date",
                day.isoformat(),
                "--notify-dingtalk",
            ),
        )
    raise ValueError(f"unrecognized action {spec.action}")


def _last_json_record(tail, *fields):
    for line in reversed(tail.splitlines()):
        try:
            candidate = json.loads(line)
        except ValueError:
            continue
        if isinstance(candidate, dict) and all(field in candidate for field in fields):
            return candidate
    return None


def evaluate_status(spec, exit_code, tail, *, expected_target_date: date | None = None):
    if spec.action == "ricequant_crawl":
        summary = _last_json_record(tail, "run_id", "status")
        if summary and summary["status"] == "quota_paused":
            raise BusinessPaused("米筐配额暂停，保留业务覆盖记录，恢复后清除该任务重跑")
        if exit_code == 0:
            if summary is None or summary["status"] not in {
                "complete",
                "complete_with_gaps",
            }:
                raise BusinessError("米筐 CLI 未返回预期完成状态")
            return summary["status"]
    if exit_code != 0:
        raise BusinessError(f"业务容器退出码 {exit_code}")
    if spec.action == "dwd" and spec.require_event_rows_over is not None:
        proof = _last_json_record(tail, "verified_target_date")
        if (
            expected_target_date is None
            or proof is None
            or proof["verified_target_date"] != expected_target_date.isoformat()
        ):
            return COMPLETE_WITHOUT_DATE_PROOF
    return "complete"


def evaluate_result(spec, exit_code, tail, request):
    status = evaluate_status(spec, exit_code, tail, expected_target_date=request.expected_target_date)
    if request.report_target_date is None:
        return BusinessResult(status)
    record = _last_json_record(tail, "target_row_count")
    count = record["target_row_count"] if record else None
    if isinstance(count, dict) and count.get("date") == request.report_target_date.isoformat():
        if count.get("status") == "not_applicable":
            return BusinessResult(status, "not_applicable")
        rows = count.get("rows")
        if count.get("status") == "counted" and type(rows) is int and rows >= 0:
            return BusinessResult(status, rows)
    return BusinessResult(status, "unavailable")


def _mount(host, container, read_only=True):
    return {
        "source": str(host),
        "target": container,
        "type": "bind",
        "read_only": read_only,
    }


@contextmanager
def named_lock(directory, key):
    if not key:
        yield
        return
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / f"{key}.lock").open("a") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        yield


class DockerBusiness:
    def __init__(self, log):
        self.log = log
        self.container = None

    def stop(self):
        if self.container is not None:
            self._stop_and_confirm(self.container)

    def run(self, spec, request, run_id):
        import docker

        runtime = Path(os.environ["MARKET_RUNTIME_DIR"])
        host_business = Path(os.environ["MARKET_HOST_BUSINESS_DIR"])
        local_business = Path(os.environ["MARKET_LOCAL_BUSINESS_DIR"])
        image = os.environ[request.image_key]
        if not runtime.is_absolute() or not host_business.is_absolute() or not image:
            raise BusinessError("真实模式需要绝对路径和已配置的业务镜像")
        runtime.mkdir(parents=True, exist_ok=True)
        digest = sha256(f"{runtime}/{run_id}/{spec.task_id}".encode()).hexdigest()[:24]
        container_name = f"airflow-market-{digest}"
        with (
            named_lock(runtime / "locks", request.table),
            tempfile.TemporaryDirectory(dir=runtime) as directory,
        ):
            mounts, env = self._inputs(
                spec, request, host_business, local_business, Path(directory), runtime
            )
            with closing(docker.from_env(timeout=300)) as client:
                status, tail = self._execute(
                    client, spec, request, image, mounts, env, container_name, runtime
                )
        return evaluate_result(spec, status, tail, request)

    @staticmethod
    def _inputs(spec, request, host_business, local_business, generated, runtime):
        env = {"TZ": "Asia/Shanghai"}
        mounts = []
        if spec.action == "ricequant_crawl":
            config = host_business / "ricequant.yaml"
            if request.ready_time or spec.indexes:
                data = read_yaml(local_business / "ricequant.yaml")
            if spec.indexes and (
                unknown := set(data.get("indexes") or ()) - set(spec.indexes)
            ):
                raise BusinessError(
                    f"请先确认自定义米筐指数的整组发布时间: {sorted(unknown)}"
                )
            if request.ready_time:
                ready = ricequant_ready_time(data, request.ready_time)
                data["daily_data_ready_time"] = ready.isoformat(timespec="minutes")
                config = generated / "ricequant.yaml"
                config.write_text(
                    yaml.safe_dump(data, allow_unicode=True), encoding="utf-8"
                )
            mounts.append(_mount(config, f"{APP}/ricequant.yaml"))
            for line in (
                (local_business / "ricequant.env")
                .read_text(encoding="utf-8")
                .splitlines()
            ):
                if not line.strip() or line.lstrip().startswith("#"):
                    continue
                key, separator, value = line.partition("=")
                if not separator or not key.strip().isidentifier():
                    raise BusinessError("ricequant.env 应使用 NAME=value 格式")
                env[key.strip()] = value
            if not env.get("RQDATA_TOKEN"):
                raise BusinessError("ricequant.env 缺少 RQDATA_TOKEN")
        else:
            mounts.append(_mount(host_business / "config.yaml", f"{APP}/config.yaml"))
        if request.generated_job:
            job_file = generated / "jobs.yaml"
            job_file.write_text(yaml.safe_dump(request.generated_job), encoding="utf-8")
            mounts.append(_mount(job_file, f"{APP}/jobs.yaml"))
        if request.needs_logs:
            logs = runtime / "business-logs"
            logs.mkdir(exist_ok=True)
            mounts.append(_mount(logs, f"{APP}/logs", read_only=False))
        return mounts, env

    @staticmethod
    def _remove_created(container):
        from docker.errors import APIError, NotFound

        try:
            container.remove()
        except NotFound:
            pass
        except APIError as error:
            if error.status_code == 409:
                return False
            raise
        return True

    @staticmethod
    def _stop_and_confirm(container):
        from docker.errors import NotFound

        try:
            container.reload()
            if container.status == "created" and DockerBusiness._remove_created(container):
                return
            if container.status not in {"dead", "exited"}:
                container.stop(timeout=15)
                container.wait(timeout=30)
                container.reload()
            if container.status not in {"dead", "exited"}:
                raise BusinessError(f"未确认业务容器退出: {container.name}")
        except NotFound:
            return

    def _cleanup_failed_create(self, client, name, labels):
        from docker.errors import NotFound

        try:
            candidate = client.containers.get(name)
            if candidate.status == "created" and all(
                candidate.labels.get(key) == value for key, value in labels.items()
            ):
                self._remove_created(candidate)
        except NotFound:
            pass
        except Exception:
            self.log.warning("无法清理创建失败的业务容器 %s", name, exc_info=True)

    @staticmethod
    def _check_capacity(client, spec, request, labels):
        runtime_label = f"market-airflow-runtime={labels['market-airflow-runtime']}"
        active = []
        for item in client.containers.list(all=True, filters={"label": runtime_label}):
            if item.status in {"dead", "exited"}:
                continue
            # Admission holds the same lock as create/start. An unstarted
            # container can be removed without forcing a concurrent start to stop.
            if (
                item.status == "created"
                and item.name.startswith("airflow-market-")
                and item.labels.get("market-airflow-runtime") == labels["market-airflow-runtime"]
                and DockerBusiness._remove_created(item)
            ):
                continue
            active.append(item)
        source = labels.get("market-airflow-source-lock")
        if source and any(item.labels.get("market-airflow-source-lock") == source for item in active):
            raise BusinessError(f"已有业务容器占用 {source} 采集资源")
        if request.table and any(item.labels.get("market-airflow-table") == request.table for item in active):
            raise BusinessError(f"已有业务容器正在写入 {request.table}")
        if spec.pool == "market_sync":
            occupied = sum(
                int(item.labels["market-airflow-slots"]) for item in active
                if item.labels.get("market-airflow-pool") == spec.pool
            )
            if occupied + spec.slots > int(os.environ.get("MARKET_SYNC_SLOTS", "2")):
                raise BusinessError("运行中的业务容器占满 ClickHouse 同步槽位")

    def _execute(self, client, spec, request, image, mounts, env, name, runtime):
        from docker.errors import ImageNotFound, NotFound
        from docker.types import Mount

        labels = {
            "market-airflow-task": spec.task_id,
            "market-airflow-runtime": sha256(str(runtime).encode()).hexdigest(),
            "market-airflow-pool": spec.pool,
            "market-airflow-slots": str(spec.slots),
        }
        if spec.stage == "ods" or spec.action == "disclosure":
            labels["market-airflow-source-lock"] = spec.source
        if request.table:
            labels["market-airflow-table"] = request.table
        try:
            with named_lock(runtime / "locks", "docker-admission"):
                try:
                    self.container = client.containers.get(name)
                except NotFound:
                    self.container = None
                if self.container is not None and self.container.status in {"created", "dead", "exited"}:
                    status = self.container.attrs.get("State", {}).get("ExitCode")
                    if self.container.status == "exited" and status in {0, 75}:
                        tail = self.container.logs(tail=50).decode(errors="replace")
                        self.container.remove()
                        self.container = None
                        return status, tail
                    self.container.remove()
                    self.container = None
                if self.container is None:
                    self._check_capacity(client, spec, request, labels)
                    create_options = {
                        "name": name,
                        "network_mode": "host",
                        "mounts": [Mount(**mount) for mount in mounts],
                        "environment": env,
                        "labels": labels,
                    }
                    command = list(request.args)
                    try:
                        try:
                            self.container = client.containers.create(image, command, **create_options)
                        except ImageNotFound:
                            client.images.pull(image)
                            self.container = client.containers.create(image, command, **create_options)
                    except BaseException:
                        self._cleanup_failed_create(client, name, labels)
                        raise
                    self.container.start()
            for chunk in self.container.logs(stream=True, follow=True):
                self.log.info("%s", chunk.decode(errors="replace").rstrip())
            status = self.container.wait()["StatusCode"]
            tail = self.container.logs(tail=50).decode(errors="replace")
            return status, tail
        except BaseException:
            if self.container is not None:
                self._stop_and_confirm(self.container)
            raise
        finally:
            if self.container is not None:
                try:
                    self.container.reload()
                    if self.container.status in {"dead", "exited"}:
                        self.container.remove()
                except NotFound:
                    pass
                self.container = None
