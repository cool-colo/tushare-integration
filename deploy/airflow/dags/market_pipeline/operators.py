"""Airflow task wrappers. Only the business adapter can start a business container."""

from datetime import date, datetime, timedelta
from functools import cached_property
import os
from pathlib import Path

from airflow.providers.standard.triggers.temporal import DateTimeTrigger
from airflow.sdk import BaseOperator
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException, AirflowTaskTimeout

from market_pipeline.business import (
    COMPLETE_WITHOUT_DATE_PROOF,
    BusinessError,
    BusinessPaused,
    BusinessResult,
    DockerBusiness,
    TUSHARE_PREVIOUS_DWD,
    invocation,
    named_lock,
    ricequant_ready_time,
)
from market_pipeline.catalog import SHANGHAI, build_catalog, load_calendar, read_yaml, switch
from market_pipeline.history import History, append_run_id, append_worker, verify_append
from market_pipeline.notifications import notify_ricequant


def batch_day(context):
    raw = (context["dag_run"].conf or {}).get("batch_date")
    if raw:
        return date.fromisoformat(raw)
    logical = context.get("logical_date")
    if logical is None:
        raise AirflowFailException("手动运行须明确提供 batch_date")
    return logical.astimezone(SHANGHAI).date()


def is_historical_run(dag_run, day):
    if dag_run.run_type == "scheduled":
        return False
    conf = dag_run.conf or {}
    if "replay" in conf:
        if type(conf["replay"]) is not bool:
            raise AirflowFailException("replay 必须是布尔值")
        return conf["replay"]
    return day < dag_run.run_after.astimezone(SHANGHAI).date()


def pipeline_branch(**context):
    conf = context["dag_run"].conf or {}
    mode = conf.get("mode", "daily")
    day = batch_day(context)
    if day > datetime.now(SHANGHAI).date():
        raise AirflowFailException("批次日期不能在未来")
    if mode in {"daily", "full"}:
        if mode == "daily":
            if day.weekday() >= 5:
                raise AirflowFailException("日常批次只接受工作日")
            try:
                load_calendar().session(day)
            except ValueError as error:
                raise AirflowFailException(str(error)) from error
        return f"start_{mode}"
    if mode == "append":
        spec = build_catalog().get(conf.get("task_id"))
        if spec is None or spec.full or not conf.get("batch_run_id"):
            raise AirflowFailException(
                "追加须提供已存在的日常任务 ID 和已结束的 batch_run_id"
            )
        if context["run_id"] != append_run_id(conf["batch_run_id"], spec.task_id):
            raise AirflowFailException(
                "追加 Run ID 须使用 market_pipeline.history 生成"
            )
        return append_worker(spec)
    raise AirflowFailException(f"未知运行模式: {mode}")


class MarketTask(BaseOperator):
    def __init__(self, *, spec_id, **kwargs):
        super().__init__(**kwargs)
        self.spec_id = spec_id
        self.business = None

    @cached_property
    def specs(self):
        return build_catalog()

    def _select_spec(self, context, day):
        if self.spec_id is not None:
            spec = self.specs.get(self.spec_id)
            if spec is None:
                raise AirflowSkipException(f"节点已禁用: {self.spec_id}")
            return spec, None
        conf = context["dag_run"].conf or {}
        if conf.get("mode") != "append":
            raise AirflowFailException("追加节点要求 mode=append")
        spec = self.specs.get(conf["task_id"])
        if spec is None:
            raise AirflowFailException(f"追加节点未启用: {conf['task_id']}")
        if self.task_id != append_worker(spec):
            raise AirflowFailException("追加节点与业务并发池不匹配")
        try:
            history = History.from_environment(context["dag"].dag_id)
            matches = verify_append(
                history, self.specs, spec, conf["batch_run_id"], day
            )
        except ValueError as error:
            raise AirflowFailException(str(error)) from error
        return spec, lambda upstream: history.receipt(*matches[upstream])

    def execute(self, context):
        return self._dispatch(context)

    def execute_complete(self, context, event=None):
        return self._dispatch(context)

    def _dispatch(self, context):
        day = batch_day(context)
        spec, receipt_for = self._select_spec(context, day)
        calendar = load_calendar()
        target = spec.target(day, calendar)
        if target is None:
            raise AirflowSkipException(f"{spec.rule}: {day} 无需运行")
        real = switch("AIRFLOW_EXECUTE_BUSINESS")
        notify = real and spec.source == "ricequant"
        try:
            deadline, target = self._prepare(context, spec, day, target, calendar, real, receipt_for)
            if notify:
                notify_ricequant(self.log, context, spec.task_id, day, target, "开始")
            result, request = self._run_task(context, spec, day, target, real, deadline)
        except BusinessPaused as error:
            if notify:
                notify_ricequant(
                    self.log, context, spec.task_id, day, target, "配额暂停", str(error)
                )
            raise AirflowFailException(str(error)) from error
        except AirflowSkipException:
            raise
        except (Exception, AirflowTaskTimeout) as error:
            if notify:
                detail = (
                    str(error) if isinstance(error, (BusinessError, AirflowFailException))
                    else type(error).__name__
                )
                notify_ricequant(self.log, context, spec.task_id, day, target, "失败", detail)
            raise
        status = result.status
        if notify:
            outcome = "完成（存在数据缺口）" if status == "complete_with_gaps" else "完成"
            notify_ricequant(self.log, context, spec.task_id, day, target, outcome, target_rows=result.target_rows)
        return {
            "task_id": spec.task_id,
            "target_date": target.isoformat(),
            "batch_date": day.isoformat(),
            "mode": "real" if real else "preview",
            "status": "complete" if status == COMPLETE_WITHOUT_DATE_PROOF else status,
            "verified_target_date": target.isoformat()
            if real and status == "complete" and request.verifies_target
            else None,
        }

    def _prepare(self, context, spec, day, target, calendar, real, receipt_for):
        deadline = None
        if spec.time_of_day:
            deadline = spec.deadline(day)
            if real and spec.action == "ricequant_crawl" and target == day:
                config_path = Path(os.environ["MARKET_LOCAL_BUSINESS_DIR"]) / "ricequant.yaml"
                ready = ricequant_ready_time(read_yaml(config_path), spec.time_of_day)
                deadline = datetime.combine(day, ready, SHANGHAI)
            if datetime.now(SHANGHAI) < deadline:
                self.defer(
                    trigger=DateTimeTrigger(moment=deadline),
                    method_name="execute_complete",
                )

        if receipt_for is None:

            def receipt_for(upstream):
                return context["ti"].xcom_pull(task_ids=upstream)

        if spec.action == "dwd" and spec.inputs:
            # Carry the data date from a next-session ODS into its DWD receipt.
            for upstream in spec.dependencies:
                if self.specs[upstream].source == spec.source and self.specs[
                    upstream
                ].rule in {"previous_session", "previous_calendar_day"}:
                    receipt = receipt_for(upstream)
                    expected = self.specs[upstream].target(day, calendar)
                    if real and spec.source == "tushare" and (
                        expected is None
                        or not receipt
                        or receipt.get("verified_target_date") != expected.isoformat()
                        or receipt.get("target_date") != expected.isoformat()
                        or receipt.get("status") != "complete"
                    ):
                        raise AirflowFailException(f"上游 {upstream} 未证明数据覆盖 {expected}")
                    if spec.require_event_rows_over is not None:
                        if expected is None:
                            raise AirflowSkipException(f"上游 {upstream} 在 {day} 无目标日期")
                        target = expected
                    elif receipt and "target_date" in receipt:
                        target = date.fromisoformat(receipt["target_date"])
                    break
        for upstream in spec.same_date_dependencies:
            receipt = receipt_for(upstream)
            upstream_spec = self.specs[upstream]
            requires_proof = real and (
                upstream_spec.require_event_rows_over is not None
                or (
                    upstream_spec.source == "tushare"
                    and (upstream_spec.rule == "previous_session" or upstream_spec.name in TUSHARE_PREVIOUS_DWD)
                )
            )
            if (
                not receipt
                or receipt.get("target_date") != target.isoformat()
                or receipt.get("status") not in {"complete", "preview"}
                or (requires_proof and receipt.get("verified_target_date") != target.isoformat())
            ):
                raise AirflowFailException(
                    f"跨源上游 {upstream} 没有 {target} 的完整成功记录"
                )
        return deadline, target

    def _run_task(self, context, spec, day, target, real, deadline):
        historical = not spec.full and is_historical_run(context["dag_run"], day)
        try:
            request = invocation(spec, day, target, historical=historical)
        except BusinessError as error:
            if real or self.spec_id is None:
                raise AirflowFailException(str(error)) from error
            # Replay a historical date to exercise the schedule in preview.
            request = invocation(spec, day, target)
        self.log.info(
            "%s %s batch=%s target=%s release=%s (%s) argv=%s",
            "LIVE" if real else "PREVIEW",
            spec.task_id,
            day,
            target,
            deadline.strftime("%H:%M") if deadline else "dependencies",
            spec.timing,
            " ".join(request.args),
        )
        if request.generated_job:
            self.log.info(
                "Tushare spider=%s update_type=%s", spec.api, spec.job_type
            )
        if spec.existing_inputs:
            self.log.info(
                "Pre-existing inputs: %s", ", ".join(spec.existing_inputs)
            )
        result = BusinessResult("preview")
        # Disclosure combines a source fetch with a ClickHouse sync. The
        # shared lock lets it use the ClickHouse pool and still serialize
        # with the rest of the Tushare crawler.
        lock_dir = Path(os.environ["MARKET_LOCK_DIR"])
        source_lock = (
            "tushare-crawl"
            if spec.action in {"tushare_crawl", "disclosure"}
            else None
        )
        with named_lock(lock_dir, source_lock):
            if real:
                self.business = DockerBusiness(self.log)
                result = self.business.run(spec, request, context["run_id"])
                self.business = None
        return result, request

    def on_kill(self):
        if self.business:
            self.business.stop()


RETRY_DELAY = timedelta(minutes=5)
