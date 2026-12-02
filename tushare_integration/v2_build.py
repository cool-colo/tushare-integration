"""Isolated V2 candidates. Construction and failure never remove tables."""
from __future__ import annotations

from bisect import bisect_left
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from contextlib import contextmanager
from dataclasses import asdict
import hashlib
from itertools import accumulate, groupby
import json
from pathlib import Path
import re
import time
import uuid

from urllib3.util import Timeout

from tushare_integration.db_engine import ClickhouseEngine
from tushare_integration.dwd import FAR_FUTURE_TS_SQL, MIN_LAYER_TRADE_DATE_SQL
from tushare_integration.quality import QualityManager, QualityValidationError

V2_TABLE = "dws_stock_factor_wide_v2"
READ_SETTINGS = " SETTINGS max_local_read_bandwidth=104857600"
DEFAULT_BATCH_COUNT = 4
GIB = 1 << 30
BATCH_MEMORY_LIMIT = 360 * GIB
HOST_MEMORY_LIMIT = 800 * GIB
BOUND_NAMES = ("first_cutoff", "last_cutoff", "first_day", "last_day")
PRICE_FILTER = f"sys_to={FAR_FUTURE_TS_SQL} AND event_date>={MIN_LAYER_TRADE_DATE_SQL}"


def save_report(path: Path, report: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    temporary.replace(path)


def _records(engine, sql: str) -> list[dict]:
    return engine.query_df(sql + READ_SETTINGS).to_dict("records")


def source_inventory(engine, database: str, source_tables: list[str]) -> dict:
    names = ",".join(ClickhouseEngine.quote_string(n) for n in sorted(set(source_tables)))
    db = ClickhouseEngine.quote_string(database)
    # Record physical parts for diagnostics, including background merges.
    return {
        "tables": _records(engine, f"SELECT name,uuid,engine,create_table_query FROM system.tables WHERE database={db} AND name IN ({names}) ORDER BY name"),
        "columns": _records(engine, f"SELECT table,name,type,default_kind,default_expression FROM system.columns WHERE database={db} AND table IN ({names}) ORDER BY table,position"),
        "parts": _records(engine, f"""SELECT table,name,partition_id,min_block_number,max_block_number,level,
            rows,bytes_on_disk,data_version FROM system.parts
            WHERE active AND database={db} AND table IN ({names}) ORDER BY table,name"""),
    }


def _only_compaction(before: dict, after: dict) -> bool:
    if before == after:
        return True
    if before["tables"] != after["tables"] or before["columns"] != after["columns"]:
        return False
    mergeable = {t["name"] for t in before["tables"] if t["engine"] == "MergeTree"
                 and not re.search(r"\bTTL\b", t["create_table_query"], re.IGNORECASE)}
    old = {(p["table"], p["name"]): p for p in before["parts"]}
    new = {(p["table"], p["name"]): p for p in after["parts"]}
    if any(old[key] != new[key] for key in old.keys() & new.keys()):
        return False

    def partition(part):
        return part["table"], part["partition_id"]

    def changed_parts(left, right):
        parts = sorted((left[key] for key in left.keys() - right.keys()),
                       key=lambda p: (*partition(p), p["min_block_number"]))
        return {key: list(group) for key, group in groupby(parts, key=partition)}

    removed = changed_parts(old, new)
    added = changed_parts(new, old)
    if removed.keys() != added.keys():
        return False
    for key, prior in removed.items():
        if key[0] not in mergeable:
            return False
        offset = 0
        for part in added[key]:
            end = offset
            while end < len(prior) and prior[end]["max_block_number"] <= part["max_block_number"]:
                end += 1
            merged = prior[offset:end]
            if (len(merged) < 2 or merged[0]["min_block_number"] != part["min_block_number"]
                    or merged[-1]["max_block_number"] != part["max_block_number"]
                    or sum(p["rows"] for p in merged) != part["rows"]
                    or any(p["level"] >= part["level"] for p in merged)
                    or any(p["data_version"] != p["min_block_number"] for p in (*merged, part))):
                return False
            offset = end
        if offset != len(prior):
            return False
    return True


def collect_query_metrics(engine, run_id: str) -> list[dict]:
    comment = ClickhouseEngine.quote_string(f"v2_single:{run_id}")
    return _records(engine, f"""SELECT query_id,type,query_duration_ms,memory_usage,
        read_rows,read_bytes,written_rows,written_bytes,ProfileEvents,exception_code,exception
        FROM system.query_log WHERE log_comment={comment}
        AND type IN ('QueryFinish','ExceptionBeforeStart','ExceptionWhileProcessing')
        ORDER BY event_time_microseconds,query_id""")


@contextmanager
def _build_timeout(engine, *, retry_queries: bool = True):
    """Allow long V2 requests without changing other queries or server limits."""
    if not isinstance(engine, ClickhouseEngine):
        yield
        return
    original = engine.client.timeout
    original_retries = engine.client.query_retries
    engine.client.timeout = Timeout(connect=original.connect_timeout, read=12 * 3600)
    if not retry_queries:
        engine.client.query_retries = 0
    try:
        yield
    finally:
        engine.client.timeout = original
        engine.client.query_retries = original_retries


def _stock_batches(stocks: list[dict], batch_count: int) -> list[tuple[list[str], int]]:
    if not stocks:
        return []
    # Keep primary-key ranges together and put cuts near equal stock-day totals.
    ordered = sorted(stocks, key=lambda stock: stock["instrument_id"])
    prefix = list(accumulate((int(stock["rows"]) for stock in ordered), initial=0))
    count = min(batch_count, len(ordered))
    cuts = [0]
    for i in range(1, count):
        low = cuts[-1] + 1
        high = len(ordered) - (count - i)
        target = prefix[-1] * i / count
        cut = min(bisect_left(prefix, target, low, high + 1), high)
        if cut > low and abs(prefix[cut - 1] - target) <= abs(prefix[cut] - target):
            cut -= 1
        cuts.append(cut)
    cuts.append(len(ordered))
    return [([stock["instrument_id"] for stock in ordered[start:end]], prefix[end] - prefix[start])
            for start, end in zip(cuts, cuts[1:])]


def _stock_plan(
    engine, db: str, instrument_ids: list[str] | None, batch_count: int,
) -> tuple[dict[str, str], list[tuple[list[str], int]]]:
    stocks = _records(engine, f"""SELECT instrument_id, count() AS rows,
        toString(min(available_trade_date)) AS first_cutoff, toString(max(available_trade_date)) AS last_cutoff,
        toString(min(event_date)) AS first_day, toString(max(event_date)) AS last_day
        FROM {ClickhouseEngine.quote_identifier(db)}.dwd_stock_eod_price WHERE {PRICE_FILTER}
        GROUP BY instrument_id""")
    if not stocks:
        raise RuntimeError("V2 source price panel is empty")
    bounds = {name: (min if name.startswith("first") else max)(row[name] for row in stocks)
              for name in BOUND_NAMES}
    if instrument_ids is not None:
        selected = set(instrument_ids)
        stocks = [row for row in stocks if row["instrument_id"] in selected]
        if selected != {row["instrument_id"] for row in stocks} or not stocks:
            raise ValueError("Each requested stock must exist in the V2 source price panel")
    return bounds, _stock_batches(stocks, batch_count)


def _host_used_bytes() -> int:
    with Path("/proc/meminfo").open() as stream:
        fields = {name: int(value.split()[0]) * 1024 for name, _, value in
                  (line.partition(":") for line in stream) if name in {"MemTotal", "MemAvailable"}}
    return fields["MemTotal"] - fields["MemAvailable"]


def _candidate_parts(engine, database: str, target: str) -> dict:
    q = ClickhouseEngine.quote_string
    return _records(engine, f"""SELECT sum(rows) AS rows, sum(bytes_on_disk) AS bytes_on_disk, count() AS parts
        FROM system.parts WHERE active AND database={q(database)} AND table={q(target)}""")[0]


def _run_guarded_batch(engine, monitor, sql: str, settings: dict, batch: dict, report: dict) -> None:
    query_id = batch["query_id"]
    used = _host_used_bytes()
    report["host_peak_bytes"] = max(report.get("host_peak_bytes", 0), used)
    if used >= HOST_MEMORY_LIMIT:
        raise RuntimeError(f"Host memory reached the 800 GiB stop limit before batch {batch['number']}")
    batch["sampled_query_peak_bytes"] = 0
    batch["host_peak_bytes"] = used
    batch["memory_limit_bytes"] = BATCH_MEMORY_LIMIT
    kill = f"KILL QUERY WHERE query_id='{query_id}' SYNC"
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(engine.query, sql, settings={**settings, "query_id": query_id})
        errors = 0
        try:
            while True:
                used = _host_used_bytes()
                batch["host_peak_bytes"] = max(batch["host_peak_bytes"], used)
                report["host_peak_bytes"] = max(report["host_peak_bytes"], used)
                if used >= HOST_MEMORY_LIMIT:
                    raise RuntimeError(f"Host memory reached the 800 GiB stop limit during batch {batch['number']}")
                try:
                    result = monitor.query(f"""SELECT peak_memory_usage, elapsed, read_rows, written_rows
                        FROM system.processes WHERE query_id='{query_id}'""")
                    if result.result_rows:
                        peak, elapsed, read, written = result.result_rows[0]
                        batch["sampled_query_peak_bytes"] = max(batch["sampled_query_peak_bytes"], peak)
                        if read:
                            batch.setdefault("first_sampled_read_seconds", elapsed)
                        if written:
                            batch.setdefault("first_sampled_write_seconds", elapsed)
                    errors = 0
                except Exception as error:
                    batch["monitor_error_count"] = batch.get("monitor_error_count", 0) + 1
                    batch["last_monitor_error"] = repr(error)
                    errors += 1
                    if future.done():
                        future.result()
                        return
                    if errors >= 3:
                        raise
                try:
                    future.result(timeout=1)
                    return
                except TimeoutError:
                    if future.done():
                        future.result()
        except BaseException:
            # Repeat cancellation if the query was still starting when the first KILL arrived.
            failures = 0
            while True:
                try:
                    monitor.query(kill)
                    failures = 0
                except Exception as error:
                    failures += 1
                    batch["cancellation_error"] = repr(error)
                if future.done() and (not failures or failures >= 3):
                    break
                time.sleep(1)
            raise


def execute_build(manager, target_table: str | None = None, *, instrument_ids: list[str] | None = None,
                  report_path: Path | None = None, validation_mode: str = "warn_only",
                  batch_count: int | None = None, monitor_resources: bool = False) -> dict:
    if manager.settings.database.db_type != "clickhouse":
        raise ValueError("V2 candidates require ClickHouse")
    if validation_mode not in {"strict", "warn_only"}:
        raise ValueError("V2 build requires validation in strict or warn_only mode")
    if batch_count is not None:
        if batch_count < 1:
            raise ValueError("V2 batch count must be positive")
    if monitor_resources:
        if batch_count is None:
            raise ValueError("V2 resource monitoring requires a batch count")
        if manager.settings.database.host not in {"localhost", "127.0.0.1", "::1"}:
            raise ValueError("Run the guarded V2 build on the ClickHouse server with a loopback DB_HOST")
    run_id = uuid.uuid4().hex
    target = target_table or f"{V2_TABLE}_tmp_{run_id}"
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", target) or target in {V2_TABLE, f"{V2_TABLE}_tmp"} or target.startswith("v2_stage_"):
        raise ValueError("Expected a new isolated candidate table")
    engine = manager.get_db_engine()
    if manager._clickhouse_table_exists(target):
        raise ValueError(f"Candidate already exists; retained unchanged: {target}")
    spec = manager.load_spec(V2_TABLE)
    manager.ensure_source_tables(spec)
    db = manager.settings.database.db_name
    path = Path(report_path) if report_path else Path("logs") / f"v2-single-{run_id}.json"
    report = {"run_id": run_id, "database": db, "target": target, "instrument_ids": instrument_ids,
              "execution": "single_insert_select", "status": "preparing", "report_path": str(path),
              "validation_mode": validation_mode, "publication": None}
    started = time.monotonic()
    q = ClickhouseEngine.quote_identifier
    monitor = None
    try:
        report["disks_before"] = _records(engine, "SELECT name,free_space,unreserved_space FROM system.disks")
        report["sources_before"] = source_inventory(engine, db, manager.get_required_source_tables(spec))
        schema = manager.build_schema(spec)
        if batch_count is None:
            sql = manager.render_sync_sql(V2_TABLE, target_table_name=target, instrument_ids=instrument_ids)
            report["sql_sha256"] = hashlib.sha256(sql.encode()).hexdigest()
            save_report(path, report)
            path.with_suffix(".sql").write_text(sql + ";\n", encoding="utf-8")
        else:
            report.update(execution="serial_stock_batches", requested_batch_count=batch_count)
            if monitor_resources:
                used = _host_used_bytes()
                report.update(host_limit_bytes=HOST_MEMORY_LIMIT, host_peak_bytes=used)
                if used >= HOST_MEMORY_LIMIT:
                    raise RuntimeError("Host memory reached the 800 GiB stop limit before planning")
            plan_started = time.monotonic()
            bounds, plan = _stock_plan(engine, db, instrument_ids, batch_count)
            report["batch_count"] = len(plan)
            report["batch_planning_seconds"] = time.monotonic() - plan_started
            report["global_bounds"] = bounds
            report["batches"] = [
                {"number": i, "instrument_ids": stocks, "expected_rows": rows, "status": "pending"}
                for i, (stocks, rows) in enumerate(plan, 1)
            ]
            report["query_settings"] = {
                "max_memory_usage": BATCH_MEMORY_LIMIT, "max_threads": 16, "max_block_size": 8192,
                "max_joined_block_size_rows": 8192, "max_expanded_ast_elements": 1_200_000,
            }
            if monitor_resources:
                # A timed-out poll can still hold a server-side HTTP session lock.
                monitor = ClickhouseEngine(manager.settings, send_receive_timeout=3, autogenerate_session_id=False)
        create = engine.templates["create"].render(db_name=db, table_name=target, **schema,
                                                   template_params=manager.settings.database.template_params)
        # Fail atomically on an existing name, even if created after the check above.
        engine.query(create.replace("CREATE TABLE IF NOT EXISTS", "CREATE TABLE", 1))
        report["status"] = "building"
        save_report(path, report)
        print(f"V2 {run_id}: build started; candidate={target}", flush=True)
        build_started = time.monotonic()
        with _build_timeout(engine, retry_queries=batch_count is None):
            settings = {"log_comment": f"v2_single:{run_id}"}
            if batch_count is None:
                result = engine.query(sql, settings=settings)
                report["query_id"] = getattr(result, "query_id", None)
            else:
                settings.update(report["query_settings"])
                report["build_time_ms"] = time.time_ns() // 1_000_000
                for batch in report["batches"]:
                    sql = manager.render_sync_sql(V2_TABLE, target_table_name=target,
                                                  instrument_ids=batch["instrument_ids"], fixed_dates=bounds,
                                                  build_time_ms=report["build_time_ms"])
                    sql_path = path.with_suffix(f".batch-{batch['number']:03d}.sql")
                    sql_path.write_text(sql + ";\n", encoding="utf-8")
                    batch.update(query_id=uuid.uuid4().hex, sql_path=str(sql_path),
                                 sql_sha256=hashlib.sha256(sql.encode()).hexdigest(), status="building")
                    save_report(path, report)
                    print(f"V2 batch {batch['number']}/{len(plan)}: {len(batch['instrument_ids'])} stocks, "
                          f"query_id={batch['query_id']}", flush=True)
                    batch_started = time.monotonic()
                    try:
                        if monitor is None:
                            engine.query(sql, settings={**settings, "query_id": batch["query_id"]})
                        else:
                            _run_guarded_batch(engine, monitor, sql, settings, batch, report)
                        batch["candidate_parts"] = _candidate_parts(engine, db, target)
                        batch["status"] = "built"
                    except BaseException:
                        batch["status"] = "failed"
                        raise
                    finally:
                        batch["wall_seconds"] = time.monotonic() - batch_started
                        save_report(path, report)
        report["build_seconds"] = time.monotonic() - build_started
        report["status"] = "validating"
        save_report(path, report)
        validation_started = time.monotonic()
        try:
            validation = QualityManager(settings=manager.settings, db_engine=engine).validate_publish(
                layer="dws", table_name=V2_TABLE, target_table_name=target,
                stage="pre_dws_publish", mode=validation_mode, skip_validation=False,
            )
        except QualityValidationError as exc:
            report["validation"] = asdict(exc.run)
            raise
        finally:
            report["validation_seconds"] = time.monotonic() - validation_started
        report["validation"] = asdict(validation)
        report["panel"] = _records(engine, f"SELECT count() AS rows,uniqExact(instrument_id,trade_date) AS keys,min(trade_date) AS min_date,max(trade_date) AS max_date FROM {q(db)}.{q(target)}")[0]
        scope = ""
        if instrument_ids is not None:
            scope = " AND instrument_id IN (" + ",".join(ClickhouseEngine.quote_string(i) for i in sorted(set(instrument_ids))) + ")"
        price_where = PRICE_FILTER + scope
        report["expected_panel"] = _records(engine, f"SELECT count() AS rows,uniqExact(instrument_id,event_date) AS keys,min(event_date) AS min_date,max(event_date) AS max_date FROM {q(db)}.dwd_stock_eod_price WHERE {price_where}")[0]
        if report["panel"] != report["expected_panel"] or report["panel"]["rows"] != report["panel"]["keys"]:
            raise RuntimeError("Candidate row count, uniqueness or date bounds differ from the price panel")
        report["key_difference"] = _records(engine, f"""SELECT countIf(p.has_price=0) AS only_candidate,
            countIf(c.has_candidate=0) AS only_price
            FROM (SELECT instrument_id,event_date AS trade_date,toUInt8(1) AS has_price
                  FROM {q(db)}.dwd_stock_eod_price WHERE {price_where}) p
            FULL OUTER JOIN (SELECT instrument_id,trade_date,toUInt8(1) AS has_candidate FROM {q(db)}.{q(target)}) c
              ON p.instrument_id=c.instrument_id AND p.trade_date=c.trade_date""")[0]
        if any(report["key_difference"].values()):
            raise RuntimeError("Candidate keys differ from the price panel")
        report["parts"] = _candidate_parts(engine, db, target)
        report["sources_after"] = source_inventory(engine, db, manager.get_required_source_tables(spec))
        report["sources_unchanged"] = report["sources_before"] == report["sources_after"]
        if batch_count is not None:
            report["source_data_unchanged"] = _only_compaction(report["sources_before"], report["sources_after"])
            if not report["source_data_unchanged"]:
                raise RuntimeError("Source inventory changed outside ordinary MergeTree compaction during the batched V2 build")
        report["status"] = "validated"
        return report
    except BaseException as exc:
        report["status"] = "failed"
        report["error"] = repr(exc)
        raise
    finally:
        report["wall_seconds"] = time.monotonic() - started
        if monitor_resources:
            try:
                report["query_metrics"] = collect_query_metrics(engine, run_id)
            except Exception as exc:
                report["query_metrics_error"] = repr(exc)
        save_report(path, report)
        if monitor is not None:
            monitor.client.close()
        print(f"V2 report: {path}; status={report['status']}", flush=True)
