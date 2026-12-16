"""Tushare and RiceQuant daily orchestration for the local Airflow instance."""

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.sdk import DAG, TaskGroup
from airflow.timetables.trigger import CronTriggerTimetable

from market_pipeline.catalog import build_catalog
from market_pipeline.operators import MarketTask, RETRY_DELAY, pipeline_branch

specs = build_catalog()

with DAG(
    dag_id="market_daily",
    description="Tushare and RiceQuant daily ingestion and ClickHouse builds",
    schedule=CronTriggerTimetable("45 5 * * 1-5", timezone="Asia/Shanghai"),
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Shanghai"),
    catchup=False,
    max_active_runs=2,
    max_active_tasks=8,
    tags=["market-data"],
) as dag:
    route = BranchPythonOperator(task_id="route", python_callable=pipeline_branch)
    starts = {
        full: EmptyOperator(task_id="start_full" if full else "start_daily")
        for full in (False, True)
    }
    route >> list(starts.values())
    stage_groups = {}
    groups = {}
    tasks = {}
    for spec in specs.values():
        source_group = spec.task_id.split(".")[0]
        if source_group not in groups:
            groups[source_group] = TaskGroup(group_id=source_group)
        key = (source_group, spec.stage)
        if key not in stage_groups:
            stage_groups[key] = TaskGroup(
                group_id=spec.stage, parent_group=groups[source_group]
            )
        task = MarketTask(
            spec_id=spec.task_id,
            task_id=spec.task_id.split(".")[-1],
            task_group=stage_groups[key],
            pool=spec.pool,
            pool_slots=spec.slots,
            priority_weight=spec.priority,
            weight_rule="absolute",
            max_active_tis_per_dag=1,
            retries=1,
            retry_delay=RETRY_DELAY,
            execution_timeout=timedelta(hours=12),
            doc_md=f"{spec.api or spec.action} {spec.time_of_day} {spec.timing}",
        )
        tasks[spec.task_id] = task
        starts[spec.full] >> task
    for spec in specs.values():
        for upstream in spec.dependencies:
            tasks[upstream] >> tasks[spec.task_id]
    for pool, slots, name in (
        ("tushare_crawl", 1, "append_tushare_crawl"),
        ("ricequant_crawl", 1, "append_ricequant_crawl"),
        ("market_sync", 1, "append_sync_1"),
        ("market_sync", 2, "append_sync_2"),
    ):
        route >> MarketTask(
            spec_id=None,
            task_id=name,
            pool=pool,
            pool_slots=slots,
            max_active_tis_per_dag=1,
            execution_timeout=timedelta(hours=12),
        )
