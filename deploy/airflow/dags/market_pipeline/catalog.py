"""Build the Airflow inventory from the existing job definitions and scheduling policy."""

from dataclasses import dataclass, replace
from datetime import date, datetime, time, timedelta
from graphlib import TopologicalSorter
import os
from pathlib import Path
from zoneinfo import ZoneInfo

from yaml import load

try:
    from yaml import CSafeLoader as SafeLoader
except ImportError:
    from yaml import SafeLoader

SHANGHAI = ZoneInfo("Asia/Shanghai")
HERE = Path(__file__).resolve().parent
PROJECT = Path(os.environ.get("MARKET_PROJECT_DIR", HERE.parents[3]))
RICEQUANT_BULK_ORDER = ("stock_minute", "stock_capital_flow_minute", "tick")
RESEARCH_REPORT = "dwd_stock_research_report"


def read_yaml(path):
    with Path(path).open(encoding="utf-8") as stream:
        return load(stream, Loader=SafeLoader)


def switch(name, default="0"):
    value = os.environ.get(name, default)
    if value not in {"0", "1"}:
        raise ValueError(f"{name} must be 0 or 1")
    return value == "1"


@dataclass(frozen=True)
class MarketCalendar:
    first: date
    last: date
    closed: tuple

    def session(self, day):
        if not self.first <= day <= self.last:
            raise ValueError(f"{day} is outside the configured exchange calendar")
        return day.weekday() < 5 and not any(
            start <= day <= end for start, end in self.closed
        )

    def previous(self, day):
        day -= timedelta(days=1)
        while not self.session(day):
            day -= timedelta(days=1)
        return day


def load_calendar():
    data = read_yaml(os.environ.get("MARKET_CALENDAR", HERE / "calendar.yaml"))
    return MarketCalendar(data["first"], data["last"], tuple(data["closed"]))


@dataclass(frozen=True)
class TaskSpec:
    source: str
    stage: str
    name: str
    action: str
    time_of_day: str = ""
    rule: str = "weekday"
    timing: str = ""
    api: str = ""
    job_type: str = ""
    dependencies: tuple[str, ...] = ()
    inputs: tuple[str, ...] = ()
    existing_inputs: tuple[str, ...] = ()
    same_date_dependencies: tuple[str, ...] = ()
    append_kind: str = "current"
    full: bool = False
    indexes: tuple[str, ...] = ()
    requires_target_coverage: bool = False
    require_event_rows_over: int | None = None

    @property
    def task_id(self):
        group = "tushare_full" if self.full else self.source
        return f"{group}.{self.stage}.{self.name.replace('/', '__')}"

    @property
    def pool(self):
        if self.stage == "ods":
            return f"{self.source}_crawl"
        return "market_sync"

    @property
    def slots(self):
        return 2 if self.name == "dws_stock_factor_wide_v2" else 1

    @property
    def priority(self):
        return 1 if self.source == "ricequant" and self.name in RICEQUANT_BULK_ORDER else 10

    def target(self, day, calendar):
        if self.rule in {"session", "previous_session"} and not calendar.session(day):
            return None
        if self.rule == "friday" and day.weekday() != 4:
            return None
        if self.rule == "previous_session":
            return calendar.previous(day)
        if self.rule == "previous_calendar_day":
            return day - timedelta(days=1)
        return day

    def deadline(self, day):
        return datetime.combine(day, time.fromisoformat(self.time_of_day), SHANGHAI)


def _spiders(job, update_type):
    for spider in job["spiders"]:
        types = spider.get(
            "update_types",
            spider.get("update_type", job.get("update_type", "incremental")),
        )
        types = [types] if isinstance(types, str) else types
        aliases = {"daily": "incremental", "fully": "full"}
        types = {aliases.get(kind, kind) for kind in types}
        if spider.get("enabled", True) and (
            update_type == "all" or update_type in types
        ):
            yield spider["name"]


def _dwd_inputs(schema):
    if schema.get("builder") == "security_master":
        return (
            "stock/basic/stock_basic",
            "index/basic/index_basic",
            "future/basic/fut_basic",
            "fund/basic/etf_basic",
            "stock/basic/trade_cal",
        )
    source = schema["source"]["schema_name"]
    if schema.get("calendar_date_expr") or schema.get("builder") == "business_interval":
        return tuple(dict.fromkeys((source, "stock/basic/trade_cal")))
    return (source,)


def _dws_inputs(value):
    return tuple(
        name for item in value for name in (item if isinstance(item, list) else [item])
    )


def _select_tasks(tasks, selectors):
    if not isinstance(selectors, list) or any(not isinstance(item, str) for item in selectors):
        raise ValueError("enabled_tasks must be a list of task IDs or task groups")
    enabled = set()
    for selector in selectors:
        matches = {
            name for name in tasks if name == selector or name.startswith(selector + ".")
        }
        if not matches:
            raise ValueError(f"Unknown enabled_tasks selector: {selector}")
        enabled.update(matches)
    missing = [
        f"{name}: {', '.join(sorted(set(spec.dependencies) - enabled))}"
        for name, spec in tasks.items()
        if name in enabled and set(spec.dependencies) - enabled
    ]
    if missing:
        raise ValueError("enabled_tasks is missing upstream tasks:\n" + "\n".join(missing))
    return {name: spec for name, spec in tasks.items() if name in enabled}


def _order_ricequant_bulk_tasks(tasks, *, stock_minute_before_core=False):
    bulk_ids = tuple(
        task_id for name in RICEQUANT_BULK_ORDER
        if (task_id := f"ricequant.ods.{name}") in tasks
        and not (name == "stock_minute" and stock_minute_before_core)
    )
    upstreams = tuple(
        task_id for task_id, spec in tasks.items()
        if spec.source == "ricequant" and task_id not in bulk_ids
    )
    for task_id in bulk_ids:
        spec = tasks[task_id]
        tasks[task_id] = replace(
            spec, dependencies=tuple(dict.fromkeys((*spec.dependencies, *upstreams)))
        )
        upstreams = (task_id,)


def build_catalog(project=PROJECT, schedule_path=None):
    schedule = read_yaml(
        schedule_path or os.environ.get("MARKET_SCHEDULE", HERE / "schedule.yaml")
    )
    schemas = project / "tushare_integration" / "schema"
    ts, rq = schedule["tushare"], schedule["ricequant"]
    research_refresh = ts.get("research_report_refresh")
    crawl_dependencies = ts.get(
        "crawl_dependencies", {
            "stock/special/hk_hold": ["stock/basic/trade_cal"],
            "stock/special/hm_detail": ["stock/basic/trade_cal"],
        }
    )
    jobs = {job["name"]: job for job in read_yaml(project / "jobs.yaml")["cronjob"]}
    required_coverage = set(ts.get("require_target_coverage", ()))
    slots = {}
    for block in ts["slots"]:
        for name in block["tasks"]:
            if name in slots:
                raise ValueError(f"duplicate timing for {name}")
            slots[name] = (block["time"], block["rule"], block["source"])
    tasks = {}

    def add(spec):
        if spec.task_id in tasks:
            raise ValueError(f"duplicate task: {spec.task_id}")
        tasks[spec.task_id] = spec
        return spec.task_id

    for full in (False, True):
        ods = {}
        built = {}
        if not full:
            for filename, name in ts.get("daily_only_jobs", ts.get("pre_batches", {})).items():
                job = next(
                    job
                    for job in read_yaml(project / filename)["cronjob"]
                    if job["name"] == name
                )
                ods.update(dict.fromkeys(_spiders(job, "incremental"), "incremental"))
        batches = ts["batches"] | (ts["full_only"] if full else {})
        for name, kind in batches.items():
            if full and kind == "incremental":
                kind = "full"
            for spider in _spiders(jobs[name], kind):
                ods[spider] = kind
        if full:
            for spider in ts.get("full_prerequisites", ("stock/basic/stock_basic", "stock/basic/trade_cal")):
                ods.setdefault(spider, "incremental")
        elif missing := required_coverage - ods.keys():
            raise ValueError(f"Unknown Tushare spiders in require_target_coverage: {sorted(missing)}")

        ods_ids = {}
        for spider, kind in ods.items():
            clock, rule, timing = (
                ("", "weekday", "manual full")
                if full
                else slots.get(spider, ts["default"])
            )
            ods_ids[spider] = TaskSpec(
                "tushare",
                "ods",
                spider,
                "tushare_crawl",
                clock,
                rule,
                timing,
                spider.rsplit("/", 1)[-1],
                kind,
                full=full,
                requires_target_coverage=not full and spider in required_coverage,
            )
        for spider, spec in ods_ids.items():
            dependencies = dict.fromkeys([
                *read_yaml(schemas / f"{spider}.yaml").get("dependencies", []),
                *crawl_dependencies.get(spider, ()),
            ])
            if missing := dependencies.keys() - ods_ids.keys():
                raise ValueError(f"Missing Tushare crawl dependencies for {spec.task_id}: {sorted(missing)}")
            add(
                replace(
                    spec,
                    dependencies=tuple(
                        ods_ids[name].task_id
                        for name in dependencies
                    ),
                )
            )

        adj = "stock/quotes/adj_factor"
        late = None
        if not full and ts.get("adj_factor_evening_rescan", True):
            late = replace(
                tasks[ods_ids[adj].task_id],
                name=adj + "__late",
                time_of_day=ts["default"][0],
                rule="session",
                timing="existing evening rescan",
            )
            add(late)

        for table in ts["dwd"]:
            schema = read_yaml(schemas / "dwd" / f"{table}.yaml")
            inputs = _dwd_inputs(schema)
            disclosure = not full and table in ts["disclosure"]
            verifies_target = (
                not full and not disclosure
                and schema.get("source", {}).get("schema_name") in required_coverage
            )
            edges = tuple(ods_ids[name].task_id for name in inputs if name in ods_ids)
            existing = tuple(
                name
                for name in inputs
                if name not in ods_ids
                and not (
                    disclosure and name == schema.get("source", {}).get("schema_name")
                )
            )
            if late is not None and table == "dwd_stock_adj_factor":
                early = TaskSpec(
                    "tushare",
                    "dwd",
                    table + "__morning",
                    "dwd",
                    rule="session",
                    dependencies=edges,
                    inputs=inputs,
                    append_kind="rebuild",
                    requires_target_coverage=verifies_target,
                )
                add(early)
                edges = tuple(
                    late.task_id if edge == ods_ids[adj].task_id else edge
                    for edge in edges
                )
            if disclosure:
                clock, rule, timing = slots.get(
                    schema.get("source", {}).get("schema_name"), ts["default"]
                )
                rule = "weekday"
                if table == RESEARCH_REPORT and research_refresh is not None:
                    clock, rule, timing = research_refresh["evening"], "session", "Tushare 21:15 update"
            else:
                clock, rule, timing = "", "weekday", ""
            spec = TaskSpec(
                "tushare",
                "dwd",
                table,
                "disclosure" if disclosure else "dwd",
                clock,
                rule,
                timing,
                dependencies=edges,
                inputs=inputs,
                existing_inputs=existing,
                append_kind="dated" if disclosure else "rebuild",
                full=full,
                requires_target_coverage=verifies_target,
            )
            built[table] = add(spec)
            if disclosure and table == RESEARCH_REPORT and research_refresh is not None:
                add(replace(
                    spec,
                    name=table + "__morning",
                    time_of_day=research_refresh["morning"],
                    rule="previous_session",
                    timing="Tushare 09:15 follow-up",
                ))

        for table, value in ts["dws"].items():
            inputs = _dws_inputs(value)
            resolve = (
                built | {"trade_cal": ods_ids["stock/basic/trade_cal"].task_id}
                if "stock/basic/trade_cal" in ods_ids
                else built
            )
            edges = tuple(resolve[name] for name in inputs if name in resolve)
            existing = tuple(name for name in inputs if name not in resolve)
            built[table] = add(
                TaskSpec(
                    "tushare",
                    "dws",
                    table,
                    "dws",
                    dependencies=edges,
                    inputs=inputs,
                    existing_inputs=existing,
                    append_kind="rebuild",
                    full=full,
                )
            )
        add(
            TaskSpec(
                "tushare",
                "dqc",
                "factor_wide",
                "dqc",
                dependencies=tuple(
                    built[name]
                    for name in ("dws_stock_factor_wide", "dws_stock_factor_wide_v2")
                ),
                full=full,
            )
        )

    rq_ids = {}
    for name, (api, clock, rule, timing, *flag) in rq["datasets"].items():
        if flag and not switch(flag[0], "1" if name == "tick" else "0"):
            continue
        edges = tuple(
            f"ricequant.ods.{key}" for key in rq["outer_dependencies"].get(name, [])
        )
        rq_ids[name] = add(
            TaskSpec(
                "ricequant",
                "ods",
                name,
                "ricequant_crawl",
                clock,
                rule,
                timing,
                api,
                dependencies=edges,
                indexes=tuple(rq["verified_index_ids"])
                if name
                in {
                    "index_daily",
                    "index_components",
                }
                else (),
                append_kind="current"
                if name
                in {
                    "financial_income",
                    "financial_balance",
                    "financial_cashflow",
                    "financial_metric",
                    "concept_snapshot",
                    "industry_snapshot",
                    "sector_snapshot",
                    "option_instruments",
                }
                else "dated",
            )
        )
    for table, dataset in rq["dwd"].items():
        if dataset in rq_ids:
            add(
                TaskSpec(
                    "ricequant",
                    "dwd",
                    table,
                    "dwd",
                    dependencies=(rq_ids[dataset],),
                    inputs=(dataset,),
                    append_kind="rebuild",
                )
            )

    for task_id, upstreams in schedule.get("dependencies", {}).items():
        task = tasks[task_id]
        additions = []
        for upstream in upstreams:
            members = (
                [upstream]
                if upstream in tasks
                else [key for key in tasks if key.rsplit(".", 1)[0] == upstream]
            )
            if not members or any(
                tasks[key].source != task.source or tasks[key].full != task.full
                for key in members
            ):
                raise ValueError(
                    f"expected a task or stage in the same daily/full source: {upstream} -> {task_id}"
                )
            additions.extend(members)
        tasks[task_id] = replace(
            task, dependencies=tuple(dict.fromkeys((*task.dependencies, *additions)))
        )

    for task_id, upstreams in schedule.get("cross_source_dependencies", {}).items():
        task = tasks[task_id]
        for upstream in upstreams:
            if (
                tasks[upstream].source == task.source
                or tasks[upstream].full
                or task.full
            ):
                raise ValueError(
                    f"expected a daily cross-source dependency: {upstream} -> {task_id}"
                )
        tasks[task_id] = replace(
            task,
            dependencies=task.dependencies + tuple(upstreams),
            same_date_dependencies=tuple(upstreams),
        )
    thresholds = schedule.get("dwd_require_event_rows_over", {})
    if not isinstance(thresholds, dict):
        raise ValueError("dwd_require_event_rows_over must map DWD task IDs to nonnegative integers")
    for task_id, rows_over in thresholds.items():
        if task_id not in tasks or tasks[task_id].action != "dwd":
            raise ValueError(f"dwd_require_event_rows_over requires a DWD sync task: {task_id}")
        if type(rows_over) is not int or rows_over < 0:
            raise ValueError(f"dwd_require_event_rows_over for {task_id} must be a nonnegative integer")
        tasks[task_id] = replace(tasks[task_id], require_event_rows_over=rows_over)
    for spec in tasks.values():
        if spec.time_of_day:
            time.fromisoformat(spec.time_of_day)
            if not spec.timing:
                raise ValueError(f"missing timing evidence for {spec.task_id}")
        if missing := set(spec.dependencies) - tasks.keys():
            raise ValueError(
                f"unknown dependencies for {spec.task_id}: {sorted(missing)}"
            )
    if "enabled_tasks" in schedule:
        tasks = _select_tasks(tasks, schedule["enabled_tasks"])
    if rq.get("bulk_after_core", False):
        _order_ricequant_bulk_tasks(tasks, stock_minute_before_core=rq.get("stock_minute_before_core", False))
    tuple(
        TopologicalSorter(
            {name: spec.dependencies for name, spec in tasks.items()}
        ).static_order()
    )
    return tasks


if __name__ == "__main__":
    for task_id, spec in sorted(build_catalog().items()):
        upstreams = ", ".join(spec.dependencies)
        print(f"{task_id} <- {upstreams}" if upstreams else task_id)
