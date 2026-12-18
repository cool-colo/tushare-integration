import datetime as dt
import json
import logging
import re
from pathlib import Path

import typer
import yaml

from tushare_integration.dwd import DWDManager
from tushare_integration.dws import DWSManager
from tushare_integration.manager import CrawlManager
from tushare_integration.quality import (
    DWD_EVENT_ROW_COUNT,
    VALIDATION_SYSTEM_ERROR,
    DqcManager,
    DqcValidationError,
    QualityManager,
    QualityValidationError,
    ValidationMode,
)
from tushare_integration.reporters import DingTalkWebHookReporter
from tushare_integration.replay import build_date_replay_plan

try:
    from rich import print
except ImportError:
    pass

crawl_app = typer.Typer(name='CrawlManager', help='CrawlManager help', no_args_is_help=True)

query_app = typer.Typer(
    name='QueryManager',
    help='QueryManager help',
    no_args_is_help=True,
)

dwd_app = typer.Typer(
    name='DWDManager',
    help='DWDManager help',
    no_args_is_help=True,
)

dws_app = typer.Typer(
    name='DWSManager',
    help='DWSManager help',
    no_args_is_help=True,
)

quality_app = typer.Typer(
    name='QualityManager',
    help='QualityManager help',
    no_args_is_help=True,
)

ROOT_DIR = Path(__file__).resolve().parent.parent
SCHEMA_DIR = ROOT_DIR / "tushare_integration" / "schema"
QUALITY_LAYERS = ("ods", "dwd", "dws")


def _resolve_validation_mode(skip_validation: bool, validation_mode: str | None) -> ValidationMode | None:
    if skip_validation:
        return "skip"
    if validation_mode is None:
        return None
    if validation_mode not in {"strict", "warn_only", "skip"}:
        raise typer.BadParameter("validation mode must be one of: strict, warn_only, skip")
    return validation_mode  # type: ignore[return-value]


def _load_yaml(path: Path) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f.read())


def _list_ods_quality_tables() -> list[str]:
    table_names: set[str] = set()
    excluded_schema_dirs = {"dwd", "dws", "template"}
    for path in sorted(SCHEMA_DIR.glob("**/*.yaml")):
        relative_parts = path.relative_to(SCHEMA_DIR).parts
        if relative_parts[0] in excluded_schema_dirs:
            continue
        schema = _load_yaml(path)
        if schema.get("name") and schema.get("columns"):
            table_names.add(schema["name"])
    return sorted(table_names)


def _list_quality_tables(layer: str) -> list[str]:
    if layer == "ods":
        return _list_ods_quality_tables()
    if layer == "dwd":
        return DWDManager().list_tables()
    if layer == "dws":
        return DWSManager().list_tables()
    raise typer.BadParameter("validation layer must be one of: ods, dwd, dws")


def _resolve_quality_run_targets(
    selector: str | None,
    layer: str | None,
    table_name: str | None,
    all_tables: bool,
) -> list[tuple[str, str]]:
    if layer is not None and layer not in QUALITY_LAYERS:
        raise typer.BadParameter("validation layer must be one of: ods, dwd, dws")

    selected_table = table_name
    if selector and selector != "all":
        if selected_table and selected_table != selector:
            raise typer.BadParameter("provide a table either as positional argument or --table, not both")
        selected_table = selector

    run_all = all_tables or selector == "all" or selected_table == "all"
    if run_all:
        layers = [layer] if layer else list(QUALITY_LAYERS)
        return [(selected_layer, table) for selected_layer in layers for table in _list_quality_tables(selected_layer)]

    if not layer:
        raise typer.BadParameter("--layer is required when validating a single table")
    if not selected_table:
        raise typer.BadParameter("--table is required unless using all or --all")
    return [(layer, selected_table)]


def _compact_sql(sql: str) -> str:
    return re.sub(r"\s+", " ", sql).strip()


def _issue_rate(issue_count: int, checked_count: int | None) -> float | None:
    if not checked_count:
        return None
    return issue_count / checked_count


def _failed_rule_summaries(
    manager: QualityManager,
    run,
    include_sql: bool,
    checked_count: int | None,
) -> list[dict]:
    failed_results = [result for result in run.results if result.status == "FAIL"]
    if not failed_results:
        return []

    rule_sql_by_id = {}
    if include_sql:
        rule_sql_by_id = {
            rule.rule_id: _compact_sql(rule.issue_count_sql)
            for rule in manager.list_rules(
                layer=run.layer,
                table_name=run.table_name,
                target_table_name=run.target_table_name,
            )
        }

    failed_rules = []
    for result in failed_results:
        failed_rule = {
            "rule_id": result.rule_id,
            "severity": result.severity,
            "issue_count": result.issue_count,
            "checked_count": checked_count,
            "issue_rate": _issue_rate(result.issue_count, checked_count),
        }
        if include_sql and result.rule_id in rule_sql_by_id:
            failed_rule["issue_count_sql"] = rule_sql_by_id[result.rule_id]
        failed_rules.append(failed_rule)
    return failed_rules


def _checked_count_by_run(manager: QualityManager, runs) -> dict[str, int | None]:
    checked_counts = {}
    for run in runs:
        key = run.run_id
        try:
            checked_counts[key] = manager.checked_count(
                layer=run.layer,
                table_name=run.table_name,
                target_table_name=run.target_table_name,
            )
        except Exception:
            checked_counts[key] = None
    return checked_counts


def _quality_run_summary(manager: QualityManager, runs, include_sql: bool) -> dict:
    checked_counts = _checked_count_by_run(manager, runs)
    return {
        "status": "FAIL" if any(run.status == "FAIL" for run in runs) else "PASS",
        "run_count": len(runs),
        "runs": [
            {
                "run_id": run.run_id,
                "layer": run.layer,
                "table_name": run.table_name,
                "target_table_name": run.target_table_name,
                "mode": run.mode,
                "status": run.status,
                "checked_count": checked_counts[run.run_id],
                "failed_rules": _failed_rule_summaries(manager, run, include_sql, checked_counts[run.run_id]),
            }
            for run in runs
        ],
    }


def _dqc_run_summary(run) -> dict:
    return {
        "run_id": run.run_id,
        "layer": run.layer,
        "domain": run.domain,
        "suite_name": run.suite_name,
        "table_name": run.table_name,
        "as_of_date": str(run.as_of_date),
        "mode": run.mode,
        "status": run.status,
        "result_count": len(run.results),
        "metric_count": len(run.metrics),
        "consistency_count": len(run.consistencies),
        "sample_count": len(run.samples),
        "failed_results": [
            {
                "rule_id": result.rule_id,
                "table_name": result.table_name,
                "severity": result.severity,
                "issue_count": result.issue_count,
                "message": result.message,
            }
            for result in run.results
            if result.status == "FAIL"
        ],
    }


def _dqc_drift_summary(results) -> dict[str, int | float | None]:
    drift_results = [result for result in results if result.rule_id == "dqc_metric_drift"]
    issue_count = sum(result.issue_count for result in drift_results)
    checked_count = sum(result.checked_count for result in drift_results)
    return {
        "issue_count": issue_count,
        "checked_count": checked_count,
        "issue_rate": issue_count / checked_count if checked_count else None,
    }


def _dqc_daily_drift_history(manager: DqcManager, run, days: int = 7) -> list[dict]:
    report_date = DqcManager._parse_date(run.as_of_date)
    first_date = report_date - dt.timedelta(days=days - 1)
    sql_string = DqcManager._sql_string
    history: dict[str, dict] = {}
    try:
        db_name = manager.settings.database.db_name
        history_df = manager.get_db_engine().query_df(
            f"""
            WITH latest_daily_runs AS (
                SELECT
                    as_of_date,
                    argMax(run_id, tuple(started_at, run_id)) AS selected_run_id,
                    argMax(status, tuple(started_at, run_id)) AS run_status
                FROM {db_name}.dq_dqc_run
                WHERE layer = {sql_string(run.layer)}
                  AND suite_name = {sql_string(run.suite_name)}
                  AND table_name = {sql_string(run.table_name)}
                  AND as_of_date BETWEEN toDate('{first_date}') AND toDate('{report_date}')
                GROUP BY as_of_date
            )
            SELECT
                toString(daily.as_of_date) AS as_of_date,
                daily.run_status AS status,
                countIf(result.rule_id = '{VALIDATION_SYSTEM_ERROR}') AS system_errors,
                sumIf(result.issue_count, result.rule_id = 'dqc_metric_drift') AS issue_count,
                sumIf(result.checked_count, result.rule_id = 'dqc_metric_drift') AS checked_count
            FROM latest_daily_runs daily
            LEFT JOIN {db_name}.dq_dqc_result result
                ON result.run_id = daily.selected_run_id
            GROUP BY daily.as_of_date, daily.run_status
            """
        )
        for row in history_df.to_dict("records"):
            date = DqcManager._date_iso(row["as_of_date"])
            issue_count = int(row.get("issue_count") or 0)
            checked_count = int(row.get("checked_count") or 0)
            history[date] = {
                "as_of_date": date,
                "status": "SYSTEM_ERROR" if row["system_errors"] else row["status"],
                "issue_count": issue_count,
                "checked_count": checked_count,
                "issue_rate": issue_count / checked_count if checked_count else None,
            }
    except Exception:
        logging.exception("Failed to load DQC daily drift history for run %s", run.run_id)
        missing_status = "HISTORY_UNAVAILABLE"
    else:
        missing_status = "NOT_RUN"

    system_error = any(result.rule_id == VALIDATION_SYSTEM_ERROR for result in run.results)
    history[report_date.isoformat()] = {
        "as_of_date": report_date.isoformat(),
        "status": "SYSTEM_ERROR" if system_error else run.status,
        **_dqc_drift_summary(run.results),
    }
    dates = [(report_date - dt.timedelta(days=offset)).isoformat() for offset in range(days)]
    return [
        history.get(date, {"as_of_date": date, "status": missing_status, "issue_rate": None})
        for date in dates
    ]


def _format_issue_rate(value: float | None) -> str:
    return "-" if value is None else f"{value:.2%}"


def _dqc_dingtalk_report(run, history: list[dict]) -> tuple[str, str]:
    drift = _dqc_drift_summary(run.results)
    failed_results = [result for result in run.results if result.status == "FAIL"]
    drift_count = f"{drift['issue_count']} / {drift['checked_count']}" if drift["checked_count"] else "未计算"
    drift_rate = _format_issue_rate(drift["issue_rate"]) if drift["checked_count"] else "未计算"
    status_icon = "✅" if run.status == "PASS" else "⚠️"
    subject = f"{status_icon} DWS DQC 日报 {run.as_of_date}"
    lines = [
        f"**状态：{run.status}**",
        "",
        f"- 检查日期：`{run.as_of_date}`",
        f"- 检查范围：`{run.table_name}`",
        f"- 漂移问题：**{drift_count}**",
        f"- 漂移问题率：**{drift_rate}**",
        f"- 失败规则：**{len(failed_results)}**",
        "",
        f"#### 最近 {len(history)} 个自然日的漂移问题率",
    ]
    unavailable_statuses = {
        "SYSTEM_ERROR": "系统异常，未计算",
        "NOT_RUN": "未运行该范围",
        "HISTORY_UNAVAILABLE": "历史读取失败",
        "SKIPPED": "已跳过",
    }
    for row in history:
        if row["issue_rate"] is None:
            detail = unavailable_statuses.get(row.get("status"), "未计算")
        else:
            detail = f"{_format_issue_rate(row['issue_rate'])} （{row['issue_count']}/{row['checked_count']}）"
        lines.append(f"- `{row['as_of_date']}`：{detail}")
    if failed_results:
        lines.extend(["", "#### 失败规则"])
        for result in failed_results:
            if result.rule_id == VALIDATION_SYSTEM_ERROR:
                clickhouse_error = re.search(
                    r"\bCode: (\d+)\..*?\(([A-Z][A-Z0-9_]+)\) \(version ", result.message, re.DOTALL
                )
                detail = "系统异常，详情见运行日志"
                if clickhouse_error:
                    code, name = clickhouse_error.groups()
                    detail = f"ClickHouse `{name}`（{code}），详情见运行日志"
            else:
                detail = f"{result.issue_count}/{result.checked_count} （{_format_issue_rate(result.issue_rate)}）"
            lines.append(f"- **[{result.severity}]** `{result.table_name}` / `{result.rule_id}`：{detail}")
    lines.extend(["", f"> run_id: `{run.run_id}`"])
    return subject, "\n".join(lines)


def _send_dqc_dingtalk_report(manager: DqcManager, run) -> None:
    try:
        history = _dqc_daily_drift_history(manager, run)
        subject, content = _dqc_dingtalk_report(run, history)
        DingTalkWebHookReporter(manager.settings.dingtalk_webhook).send_report(subject, content)
    except Exception:
        logging.exception("Failed to send DQC DingTalk report for run %s", run.run_id)


@query_app.command('list', help="List spiders")
def list_spiders():
    manager = CrawlManager()
    print(manager.list_spiders())


@dwd_app.command('list', help="List DWD tables")
def list_dwd_tables():
    manager = DWDManager()
    print(manager.list_tables())


@dwd_app.command('create', help="Create a DWD table", no_args_is_help=True)
def create_dwd_table(
    table_name: str = typer.Argument(..., help="DWD table name, e.g. dwd_stock_eod_price"),
):
    manager = DWDManager()
    manager.create_table(table_name)


@dwd_app.command('sync', help="Sync ODS raw tables to DWD", no_args_is_help=True)
def sync_dwd_table(
    table_name: str = typer.Argument(..., help="DWD table name or all"),
    skip_validation: bool = typer.Option(False, "--skip-validation", help="Temporarily skip validation"),
    validation_mode: str | None = typer.Option(
        None,
        "--validation-mode",
        help="Override validation mode: strict, warn_only, or skip",
    ),
    require_event_date: str | None = typer.Option(None, "--require-event-date"),
    require_event_rows_over: int | None = typer.Option(
        None, "--require-event-rows-over", min=0,
        help="Require more open rows than this threshold on --require-event-date",
    ),
    report_target_date: str | None = typer.Option(None, "--report-target-date"),
):
    try:
        required_date = dt.date.fromisoformat(require_event_date) if require_event_date else None
    except ValueError as error:
        raise typer.BadParameter("Expected YYYY-MM-DD", param_hint="--require-event-date") from error
    try:
        report_target = dt.date.fromisoformat(report_target_date) if report_target_date else None
    except ValueError as error:
        raise typer.BadParameter("Expected YYYY-MM-DD", param_hint="--report-target-date") from error
    if require_event_rows_over is not None and required_date is None:
        raise typer.BadParameter("Requires --require-event-date", param_hint="--require-event-rows-over")
    resolved_mode = _resolve_validation_mode(skip_validation, validation_mode)
    if table_name == 'all':
        if required_date:
            raise typer.BadParameter("Requires a single DWD table", param_hint="--require-event-date")
        if report_target:
            raise typer.BadParameter("Requires a single DWD table", param_hint="--report-target-date")
        DWDManager().sync_all(validation_mode=resolved_mode, skip_validation=skip_validation)
        return
    manager = DWDManager()
    run = manager.sync_table(
        table_name, validation_mode=resolved_mode, skip_validation=skip_validation,
        require_event_date=required_date, require_event_rows_over=require_event_rows_over,
    )
    receipt = {}
    if require_event_rows_over is not None and required_date is not None:
        verified = any(result.rule_id == DWD_EVENT_ROW_COUNT and result.status == "PASS" for result in run.results)
        receipt["verified_target_date"] = required_date.isoformat() if verified else None
    if report_target:
        row_count = {"date": report_target.isoformat()}
        try:
            rows = manager.count_target_rows(table_name, report_target)
        except Exception as error:
            logging.warning("DWD target row count unavailable for %s on %s (%s)", table_name, report_target, type(error).__name__)
            row_count["status"] = "unavailable"
        else:
            row_count.update({"status": "not_applicable"} if rows is None else {"status": "counted", "rows": rows})
        receipt["target_row_count"] = row_count
    if receipt:
        typer.echo(json.dumps(receipt))


@dwd_app.command('sync-disclosure', help="Collect a weekday disclosure window, then sync its DWD")
def sync_disclosure(
    table_name: str,
    as_of_date: str | None = typer.Option(None, "--as-of-date"),
    state_dir: Path = typer.Option(Path("logs/disclosure-incremental"), "--state-dir"),
):
    from tushare_integration.disclosure_incremental import BEIJING, FUND_TABLE, ISOLATED_FAILURE, PULLS, sync_incremental

    if table_name not in PULLS:
        raise typer.BadParameter(f"Unsupported disclosure table: {table_name}")
    manager = DWDManager()
    if table_name == FUND_TABLE and not manager.settings.disclosure_incremental.fund_codes:
        print("Weekday fund holdings skipped. Configure important funds to collect it.")
        return

    today = dt.datetime.now(BEIJING).date()
    try:
        as_of = dt.date.fromisoformat(as_of_date) if as_of_date else today
    except ValueError as exc:
        raise typer.BadParameter("as-of date must be YYYY-MM-DD") from exc
    if as_of > today:
        raise typer.BadParameter("as-of date cannot be in the future")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        sync_incremental(manager, table_name, as_of, state_dir)
    except Exception:
        logging.exception("Weekday disclosure failed for %s as_of=%s", table_name, as_of)
        raise typer.Exit(ISOLATED_FAILURE) from None


@dwd_app.command('sql', help="Render DWD sync SQL", no_args_is_help=True)
def render_dwd_sql(
    table_name: str = typer.Argument(..., help="DWD table name, e.g. dwd_stock_eod_price"),
):
    manager = DWDManager()
    print(manager.render_sync_sql(table_name))


@dws_app.command('list', help="List DWS tables")
def list_dws_tables():
    manager = DWSManager()
    print(manager.list_tables())


@dws_app.command('create', help="Create a DWS table", no_args_is_help=True)
def create_dws_table(
    table_name: str = typer.Argument(..., help="DWS table name, e.g. dws_stock_factor_wide"),
):
    manager = DWSManager()
    manager.create_table(table_name)


@dws_app.command('sync', help="Sync DWD tables to DWS", no_args_is_help=True)
def sync_dws_table(
    table_name: str = typer.Argument(..., help="DWS table name or all"),
    skip_validation: bool = typer.Option(False, "--skip-validation", help="Temporarily skip validation"),
    validation_mode: str | None = typer.Option(
        None,
        "--validation-mode",
        help="Override validation mode: strict, warn_only, or skip",
    ),
):
    manager = DWSManager()
    resolved_mode = _resolve_validation_mode(skip_validation, validation_mode)
    if table_name == 'all':
        manager.sync_all(validation_mode=resolved_mode, skip_validation=skip_validation)
        return
    manager.sync_table(table_name, validation_mode=resolved_mode, skip_validation=skip_validation)


@dws_app.command('sql', help="Render DWS sync SQL", no_args_is_help=True)
def render_dws_sql(
    table_name: str = typer.Argument(..., help="DWS table name, e.g. dws_stock_factor_wide"),
):
    manager = DWSManager()
    print(manager.render_sync_sql(table_name))


@quality_app.command('list', help="List validation rules", no_args_is_help=True)
def list_quality_rules(
    layer: str = typer.Argument(..., help="Validation layer: ods, dwd, or dws"),
    table_name: str = typer.Argument(..., help="Logical table name"),
):
    manager = QualityManager()
    for rule in manager.list_rules(layer=layer, table_name=table_name):
        print(f"{rule.severity} {rule.rule_id}: {rule.description}")


@quality_app.command('run', help="Run validation rules", no_args_is_help=True)
def run_quality_rules(
    selector: str | None = typer.Argument(
        None,
        help="Logical table name or all. Use `all` to validate every table, optionally scoped by --layer.",
    ),
    layer: str | None = typer.Option(None, "--layer", help="Validation layer: ods, dwd, or dws"),
    table_name: str | None = typer.Option(None, "--table", help="Comma-separated logical table names, or all"),
    all_tables: bool = typer.Option(False, "--all", help="Validate all tables, optionally scoped by --layer"),
    target_table_name: str | None = typer.Option(
        None,
        "--target-table",
        help="Physical table to validate; valid only for single-table checks; defaults to --table",
    ),
    mode: str | None = typer.Option(None, "--mode", help="Override validation mode: strict, warn_only, or skip"),
    include_sql: bool = typer.Option(
        True,
        "--include-sql/--no-sql",
        help="Include failed rule issue-count SQL in all-table summaries",
    ),
):
    is_all_request = all_tables or selector == "all" or table_name == "all"
    targets = _resolve_quality_run_targets(selector, layer, table_name, all_tables)
    if target_table_name is not None and is_all_request:
        raise typer.BadParameter("--target-table can only be used when validating a single table")

    manager = QualityManager()
    resolved_mode = _resolve_validation_mode(False, mode)
    runs = []
    blocked = False
    for target_layer, target_table in targets:
        try:
            run = manager.validate_publish(
                layer=target_layer,
                table_name=target_table,
                target_table_name=target_table_name or target_table,
                stage=f"manual_{target_layer}_all" if is_all_request else f"manual_{target_layer}",
                mode=resolved_mode,
            )
        except QualityValidationError as exc:
            run = exc.run
            blocked = True
        runs.append(run)

    if len(runs) == 1 and not is_all_request:
        print(manager.run_to_json(runs[0]))
    else:
        print(
            json.dumps(
                _quality_run_summary(manager, runs, include_sql),
                ensure_ascii=False,
                indent=2,
                default=str,
            )
        )
    if blocked:
        raise typer.Exit(1)


@quality_app.command('report', help="Show validation report", no_args_is_help=True)
def report_quality_run(
    run_id: str = typer.Argument(..., help="Validation run id"),
):
    manager = QualityManager()
    print(manager.report_run(run_id))


@quality_app.command('dqc', help="Run systematic DQC checks", no_args_is_help=True)
def run_dqc(
    layer: str = typer.Option("dws", "--layer", help="DQC layer"),
    suite_name: str | None = typer.Option(None, "--suite", help="DQC suite name"),
    table_name: str | None = typer.Option(None, "--table", help="Logical table name or all"),
    all_tables: bool = typer.Option(False, "--all", help="Run the suite for all supported tables"),
    as_of_date: str | None = typer.Option(None, "--as-of-date", help="DQC as-of date, YYYY-MM-DD"),
    mode: str | None = typer.Option(None, "--mode", help="Override DQC mode: strict, warn_only, or skip"),
    notify_dingtalk: bool = typer.Option(
        False,
        "--notify-dingtalk/--no-notify-dingtalk",
        help="Send a concise DQC daily report to the configured DingTalk webhook",
    ),
):
    if all_tables:
        table_name = None
    resolved_mode = _resolve_validation_mode(False, mode)
    manager = DqcManager()
    try:
        run = manager.run(
            layer=layer,
            suite_name=suite_name,
            table_name=table_name,
            as_of_date=as_of_date,
            mode=resolved_mode,
        )
    except DqcValidationError as exc:
        if notify_dingtalk:
            _send_dqc_dingtalk_report(manager, exc.run)
        print(json.dumps(_dqc_run_summary(exc.run), ensure_ascii=False, indent=2, default=str))
        raise typer.Exit(1)
    if notify_dingtalk:
        _send_dqc_dingtalk_report(manager, run)
    print(json.dumps(_dqc_run_summary(run), ensure_ascii=False, indent=2, default=str))


@crawl_app.command('job', help="Run a job", no_args_is_help=True)
def run_job(
    job_name: str = typer.Argument(..., help="Name of the job to run"),
    update_type: str | None = typer.Option(
        None,
        "--update-type",
        "-u",
        help="Optional update dimension to run: incremental/daily or full/fully.",
    ),
    through_date: str | None = typer.Option(None, "--through-date", help="Cap date-aware requests at YYYY-MM-DD."),
    require_coverage: bool = typer.Option(False, "--require-coverage", help="Require stored data for --through-date."),
    no_dependencies: bool = typer.Option(False, "--no-dependencies", help="Run only the spiders listed in the job."),
):
    try:
        end = dt.date.fromisoformat(through_date) if through_date else None
    except ValueError as error:
        raise typer.BadParameter("Expected YYYY-MM-DD", param_hint="--through-date") from error
    if require_coverage and end is None:
        raise typer.BadParameter("Requires --through-date", param_hint="--require-coverage")
    manager = CrawlManager()
    manager.run_job(job_name, update_type=update_type, through_date=end,
                    require_coverage=require_coverage, no_dependencies=no_dependencies)


@crawl_app.command('spider', help="Run spiders", no_args_is_help=True)
def run_spider(
    spider: str = typer.Argument(
        ...,
        help="Wildcard of the spider to run",
    )
):
    manager = CrawlManager()
    manager.run_spider(spider)


@crawl_app.command('replay', help='Re-ingest explicit dates for a standard daily spider', no_args_is_help=True)
def replay_dates(
    spider: str = typer.Argument(..., help='Exact spider name, e.g. stock/quotes/adj_factor'),
    trade_dates: list[str] = typer.Option(..., '--trade-date', help='YYYY-MM-DD or YYYYMMDD; repeat for multiple dates'),
    ts_code: str | None = typer.Option(None, '--ts-code', help='Optional single security, e.g. 688585.SH'),
    dry_run: bool = typer.Option(False, '--dry-run', help='Print the request plan without network or database access'),
):
    try:
        plan = build_date_replay_plan(spider, trade_dates, ts_code)
    except ValueError as error:
        raise typer.BadParameter(str(error)) from error
    if dry_run:
        typer.echo(json.dumps(plan.describe() | {'dry_run': True}, ensure_ascii=False, indent=2))
        return
    result = CrawlManager().run_date_replay(plan)
    typer.echo(json.dumps(result, ensure_ascii=False, indent=2))
