"""Bounded weekday pulls for disclosure tables with separate full crawlers."""

from __future__ import annotations

import datetime as dt
import json
import logging
import pickle
import re
import tempfile
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import requests

from tushare_integration.dwd import DWDManager
from tushare_integration.items import TushareIntegrationItem
from tushare_integration.pipelines import (
    TransformDTypePipeline,
    TushareIntegrationDataPipeline,
    TushareIntegrationFillNAPipeline,
)
from tushare_integration.settings import TushareIntegrationSettings
from tushare_integration.spiders.tushare import TushareRequestRateLimiter, TushareSpider

LOG = logging.getLogger(__name__)
BEIJING = ZoneInfo("Asia/Shanghai")
ISOLATED_FAILURE = 20
FUND_TABLE = "dwd_fund_portfolio"
DIVIDEND_TABLE = "dwd_stock_dividend"
RESEARCH_TABLE = "dwd_stock_research_report"
EARNINGS_TABLES = ("dwd_stock_forecast", "dwd_stock_express")


@dataclass(frozen=True)
class Pull:
    date_fields: tuple[str, ...]
    window: int
    vip: bool = False
    report_types: bool = False
    page_size: int | None = None


PULLS = {
    **{table: Pull(("ann_date",), 15, vip=True, page_size=1000) for table in EARNINGS_TABLES},
    "dwd_stock_balance_sheet": Pull(("period",), 5, vip=True, report_types=True),
    "dwd_stock_cashflow": Pull(("period",), 5, vip=True, report_types=True),
    "dwd_stock_income": Pull(("period",), 5, vip=True, report_types=True),
    "dwd_stock_financial_indicator": Pull(("period",), 5, vip=True),
    "dwd_stock_main_business": Pull(("period",), 2, vip=True),
    DIVIDEND_TABLE: Pull(("ann_date", "imp_ann_date"), 7),
    RESEARCH_TABLE: Pull(("report_date",), 15, page_size=3000),
    "dwd_stock_share_float": Pull(("ann_date",), 7, page_size=6000),
    "dwd_stock_top10_holders": Pull(("period",), 2),
    "dwd_stock_top10_floatholders": Pull(("period",), 2),
    FUND_TABLE: Pull(("start_date", "end_date"), 60, page_size=8000),
}

# Keep parameter validation, response caps and request planning specific to the API.
EMPTY_MESSAGES = ("指定数据不存在", "查询的数据为空", "数据为空", "没有数据", "暂无数据", "无数据")


def request_scopes(table: str, as_of: dt.date, fund_codes: list[str]) -> list[dict[str, str]]:
    pull = PULLS[table]
    if pull.date_fields == ("period",):
        periods = [
            dt.date(year, month, day)
            for year in range(as_of.year - 2, as_of.year + 1)
            for month, day in ((3, 31), (6, 30), (9, 30), (12, 31))
            if dt.date(year, month, day) < as_of
        ][-pull.window:]
        if pull.report_types:
            return [
                {"period": period.strftime("%Y%m%d"), "report_type": str(report_type)}
                for period in periods
                for report_type in range(1, 13)
            ]
        return [{"period": period.strftime("%Y%m%d")} for period in periods]

    start = as_of - dt.timedelta(days=pull.window - 1)
    if table == FUND_TABLE:
        return [
            {"ts_code": code, "start_date": start.strftime("%Y%m%d"), "end_date": as_of.strftime("%Y%m%d")}
            for code in fund_codes
        ]
    return [
        {field: (start + dt.timedelta(days=offset)).strftime("%Y%m%d")}
        for offset in range(pull.window)
        for field in pull.date_fields
    ]


def previous_scopes(state: Path, table: str, fund_codes: list[str]) -> list[dict[str, str]]:
    if not state.exists():
        return []
    scopes = json.loads(state.read_text(encoding="utf-8"))
    if table == FUND_TABLE:
        return [scope for scope in scopes if scope["ts_code"] in fund_codes]
    return scopes


def write_pending(state: Path, scopes: list[dict[str, str]]) -> None:
    temporary = state.with_suffix(".tmp")
    temporary.write_text(json.dumps(scopes), encoding="utf-8")
    temporary.replace(state)


def fetch_page(
    session: requests.Session, settings: TushareIntegrationSettings, api: str, fields: list[str],
    params: dict, delay: float,
) -> dict:
    attempts = settings.retry_times + 1 if settings.retry_enabled else 1
    for attempt in range(attempts):
        retry_delay = settings.retry_delay
        try:
            TushareRequestRateLimiter.wait(delay)
            response = session.post(
                settings.tushare_url,
                json={"api_name": api, "token": settings.tushare_token, "params": params, "fields": ",".join(fields)},
                timeout=(10, 45),
                allow_redirects=False,
            )
            if 300 <= response.status_code < 400:
                raise RuntimeError(f"{api} returned an unexpected redirect for {params}")
            if response.status_code not in {408, 429, 500, 502, 503, 504}:
                response.raise_for_status()
                payload = response.json()
                if int(payload["code"]) // 100 != 402:
                    return payload
                retry_delay = max(60, retry_delay)
        except (requests.ConnectionError, requests.Timeout):
            if attempt + 1 == attempts:
                raise RuntimeError(f"{api} network retries exhausted for {params}") from None
        if attempt + 1 < attempts:
            LOG.warning("%s retry %d/%d params=%s", api, attempt + 1, attempts - 1, params)
            time.sleep(retry_delay)
    raise RuntimeError(f"{api} HTTP or rate-limit retries exhausted for {params}")


def page_frame(payload: dict, fields: list[str], scope: dict[str, str], offset: int) -> tuple[pd.DataFrame, bool | None]:
    code = int(payload["code"])
    if code != 0:
        message = str(payload.get("msg") or "").strip(" 。！")
        declared_empty = code == -2001 and message.startswith("抱歉，您查询的数据为空")
        if declared_empty or (not offset and message in EMPTY_MESSAGES):
            return pd.DataFrame(columns=fields), False
        raise RuntimeError(f"Tushare returned code {code} for {scope} at offset {offset}")

    source = payload.get("data")
    if "data" in payload and source is None:
        return pd.DataFrame(columns=fields), payload.get("has_more")
    if not isinstance(source, dict) or not isinstance(source.get("items"), list):
        raise RuntimeError("Missing Tushare response items")
    markers = [envelope["has_more"] for envelope in (payload, source) if "has_more" in envelope]
    if any(not isinstance(marker, bool) for marker in markers):
        raise RuntimeError("Invalid Tushare has_more flag")
    more = any(markers) if markers else None
    if not source["items"]:
        return pd.DataFrame(columns=fields), more
    returned_fields = source["fields"]
    if len(set(returned_fields)) != len(returned_fields) or set(fields) - set(returned_fields):
        raise RuntimeError("Tushare response has missing or duplicated fields")
    if any(not isinstance(row, list) or len(row) != len(returned_fields) for row in source["items"]):
        raise RuntimeError("Tushare response contains a malformed row")
    frame = pd.DataFrame(source["items"], columns=returned_fields)[fields]
    codes = frame["ts_code"].astype("string").str.strip()
    if codes.isna().any() or codes.eq("").any():
        raise RuntimeError("Tushare response has missing ts_code values")
    if "ts_code" in scope and not codes.eq(scope["ts_code"]).all():
        raise RuntimeError("Tushare response contains a different fund code")

    if "start_date" in scope:
        selector = "start_date"
        # Tushare fund_portfolio applies its range parameters to announcement dates.
        field = "ann_date"
    else:
        selector = next(iter(scope))
        field = "end_date" if selector == "period" else selector
    parsed_dates = pd.to_datetime(frame[field].astype("string"), format="mixed", errors="coerce")
    dates = parsed_dates.dt.strftime("%Y%m%d")
    valid = (
        dates.between(scope["start_date"], scope["end_date"])
        if selector == "start_date"
        else dates.eq(scope[selector])
    )
    if not valid.all():
        raise RuntimeError(f"Tushare response outside requested {field} scope")
    if selector == "start_date":
        report_dates = pd.to_datetime(frame["end_date"].astype("string"), format="mixed", errors="coerce")
        if not report_dates.le(parsed_dates).all():
            raise RuntimeError("Tushare response contains an invalid end_date")
    if "report_type" in scope and not frame["report_type"].astype(str).eq(scope["report_type"]).all():
        raise RuntimeError("Tushare response contains a different report_type")
    return frame, more


def collect_scope(
    fetch, fields: list[str], scope: dict[str, str], pull: Pull, row_limit: int | None,
    *, allow_repeated_pages: bool = False, allow_partial_overlap: bool = False,
):
    period_request = pull.date_fields == ("period",)
    page_size = pull.page_size
    offset = 0
    seen_rows: set[int] = set()
    promised_page = False
    for _ in range(10000 if allow_repeated_pages else 1000):
        if page_size:
            params = scope | {"offset": offset, "limit": page_size}
        else:
            params = scope
        payload = fetch(params)
        frame, more = page_frame(payload, fields, scope, offset)
        if pull.page_size is None and not period_request:
            if more or (row_limit is not None and len(frame) >= row_limit):
                raise RuntimeError(f"Unpaged response may be truncated for {scope}, rows={len(frame)}")
            if not frame.empty:
                yield frame
            return
        if (page_size and len(frame) > page_size) or (frame.empty and (more or promised_page)):
            raise RuntimeError(f"Invalid pagination for {scope} at offset {offset}")
        promised_page = more is True
        if frame.empty:
            return
        if period_request and more is None and (row_limit is None or len(frame) >= row_limit):
            raise RuntimeError(f"Missing pagination evidence for {scope} at offset {offset}, rows={len(frame)}")
        if not allow_repeated_pages:
            hashes = set(pd.util.hash_pandas_object(frame, index=False))
            if seen_rows & hashes and (not allow_partial_overlap or hashes <= seen_rows):
                raise RuntimeError(f"Overlapping pages for {scope} at offset {offset}")
            seen_rows.update(hashes)
        yield frame
        if period_request and more is not True:
            return
        if period_request and page_size is None:
            # The period response establishes this endpoint's default page size.
            page_size = len(frame)
        offset += len(frame)
    raise RuntimeError(f"Pagination limit exceeded for {scope}")


def earnings_pages(pages):
    frames = list(pages)
    if not frames:
        return
    frame = pd.concat(frames, ignore_index=True).drop_duplicates().copy()
    for field in ("ann_date", "end_date"):
        dates = pd.to_datetime(frame[field].astype("string"), format="%Y%m%d", errors="coerce")
        if dates.isna().any() or dates.le("1970-01-01").any():
            raise RuntimeError(f"Invalid earnings {field}")
        frame[field] = dates.dt.strftime("%Y%m%d")
    yield frame


def publish_staged(manager: DWDManager, source: TushareSpider, staged, item_count: int) -> None:
    staged.seek(0)
    source.create_table()
    pipeline = TushareIntegrationDataPipeline(manager.settings)
    pipeline.open_spider(source)
    for _ in range(item_count):
        item = pickle.load(staged)
        pipeline.process_item(item, source)


def sync_incremental(
    manager: DWDManager, table: str, as_of: dt.date, state_dir: Path,
) -> None:
    settings = manager.settings
    config = settings.disclosure_incremental
    pull = PULLS[table]
    row_limit = 2000 if table == DIVIDEND_TABLE else config.row_limits.get(table)
    if pull.vip and settings.tushare_point < 5000:
        raise ValueError(f"{table} requires access to the VIP API")
    fund_codes = []
    if table == FUND_TABLE:
        fund_codes = list(dict.fromkeys(code.strip().upper() for code in config.fund_codes))
        if not all(re.fullmatch(r"[A-Z0-9-]+\.[A-Z0-9]+", code) for code in fund_codes):
            raise ValueError("Invalid Tushare fund code in disclosure_incremental.fund_codes")

    source = TushareSpider(name=manager.load_spec(table)["source"]["schema_name"])
    source.spider_settings = settings
    source.settings = {"BATCH_ID": uuid.uuid4().hex}
    api = source.schema["api_name"] + ("_vip" if pull.vip else "")
    source.api_name = api
    fields = source.load_fields().split(",")
    state_dir.mkdir(parents=True, exist_ok=True)
    state = state_dir / f"{table}.json"
    pending_scopes = previous_scopes(state, table, fund_codes)
    future_scopes = []
    if table == RESEARCH_TABLE or table in EARNINGS_TABLES:
        date_field = pull.date_fields[0]
        cutoff = as_of.strftime("%Y%m%d")
        future_scopes = [scope for scope in pending_scopes if scope[date_field] > cutoff]
        pending_scopes = [scope for scope in pending_scopes if scope[date_field] <= cutoff]
    scopes = pending_scopes + request_scopes(table, as_of, fund_codes)
    scopes = list({tuple(scope.items()): scope for scope in scopes}.values())
    write_pending(state, scopes + future_scopes)

    started = time.monotonic()
    requests_made = 0
    newest_date = ""
    count = 0
    item_count = 0
    delay = settings.get_download_delay()
    if table == FUND_TABLE:
        frequency = 500 if settings.tushare_point >= 8000 else 200
        delay = max(delay, 60 / (frequency * settings.tushare_rate_limit_ratio))

    fill = TushareIntegrationFillNAPipeline(settings)
    transform = TransformDTypePipeline(settings)
    fill.open_spider(source)
    transform.open_spider(source)
    seen_dividends: set[tuple] = set()
    event_fields = [field for field in ("f_ann_date", "ann_date", "imp_ann_date", "report_date") if field in fields]
    if not event_fields:
        event_fields = ["end_date"]
    with requests.Session() as session, tempfile.TemporaryFile() as staged:

        def fetch(params: dict) -> dict:
            nonlocal requests_made
            requests_made += 1
            return fetch_page(session, settings, api, fields, params, delay)

        for index, scope in enumerate(scopes):
            try:
                frames = collect_scope(fetch, fields, scope, pull, row_limit,
                                       allow_repeated_pages=table == FUND_TABLE, allow_partial_overlap=table in EARNINGS_TABLES)
                if table in EARNINGS_TABLES:
                    frames = earnings_pages(frames)
                for frame in frames:
                    if table == DIVIDEND_TABLE:
                        new_rows = []
                        for row in frame.itertuples(index=False, name=None):
                            signature = tuple(TushareIntegrationDataPipeline.normalize_scalar(value) for value in row)
                            new_rows.append(signature not in seen_dividends)
                            seen_dividends.add(signature)
                        frame = frame.loc[new_rows]
                        if frame.empty:
                            continue
                    for event_field in event_fields:
                        observed = pd.to_datetime(frame[event_field].astype("string"), format="mixed", errors="coerce")
                        if observed.notna().any():
                            newest_date = max(newest_date, observed.max().date().isoformat())
                    item = TushareIntegrationItem(data=frame)
                    fill.process_item(item, source)
                    transform.process_item(item, source)
                    del item["data"]
                    pickle.dump(item, staged, protocol=pickle.HIGHEST_PROTOCOL)
                    item_count += 1
                    count += len(frame)
            except Exception:
                write_pending(state, [scope, *scopes[:index], *scopes[index + 1:], *future_scopes])
                LOG.error("%s failed scope=%s page_requests=%d elapsed=%.1fs", table, scope, requests_made,
                          time.monotonic() - started)
                raise

        if item_count:
            publish_staged(manager, source, staged, item_count)
    manager.sync_table(table)
    if future_scopes:
        write_pending(state, future_scopes)
    else:
        state.unlink()
    LOG.info("%s published as_of=%s scopes=%d page_requests=%d rows=%d newest_source_date=%s elapsed=%.1fs",
             table, as_of, len(scopes), requests_made, count, newest_date or "none", time.monotonic() - started)
