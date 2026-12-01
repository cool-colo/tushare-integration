from __future__ import annotations

from copy import deepcopy
from dataclasses import replace
from datetime import date, datetime
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from ricequant_integration.client import RqDataClient
from ricequant_integration.matrix_ingestion import sync_matrix_source, sync_matrix_bundle
from ricequant_integration.matrix_sources import MATRIX_SOURCES, VALUATION_FIELDS, VALUATION_RATIO_FIELDS
from ricequant_integration.quota import QuotaPaused, QuotaSnapshot
from ricequant_integration.runner import RiceQuantRunner
from ricequant_integration.schema import TABLE_SCHEMAS
from ricequant_integration.settings import DatabaseSettings, RiceQuantSettings
from ricequant_integration.specs import DATASET_SPECS, TimeSemantics
from ricequant_integration.storage import PublishResult, dataframe_hash
from ricequant_integration.transform import matrix_source_frame
from scripts.verify_ricequant_matrix import verify_valuation_values
from tushare_integration.db_engine import ClickhouseEngine
from tushare_integration.dwd import DWDManager
from tushare_integration.quality import QualityManager


def row(dataset, identifier="000001.XSHE", day="2025-01-10", **changes):
    cfg = MATRIX_SOURCES[dataset]
    record = {}
    for col in cfg.columns:
        if col.name == "event_key":
            continue
        if "DateTime" in col.sql_type:
            value = pd.Timestamp("2025-01-11 08:12:13")
        elif "Date32" in col.sql_type:
            value = day if col.name != "end_date" else "2024-12-31"
        elif "Float64" in col.sql_type:
            value = 1.25
        elif col.sql_type == "Int64":
            value = 1
        else:
            value = {"order_book_id": identifier, "side": "buy", "type": "U01"}.get(col.name, "Source Name")
        record[col.name] = value
    return dict(record, **changes)


@pytest.mark.parametrize("dataset", MATRIX_SOURCES)
def test_each_contract_preserves_units_identity_and_matches_dwd_schema(dataset):
    cfg = MATRIX_SOURCES[dataset]
    raw = pd.DataFrame([row(dataset)])
    raw = raw.set_index(["order_book_id", cfg.date_column])
    one = matrix_source_frame(dataset, raw, "batch-a")
    two = matrix_source_frame(dataset, raw, "batch-b")
    assert one["_record_hash"].tolist() == two["_record_hash"].tolist()
    assert one["_source"].tolist() == ["ricequant"]
    assert one["_api_name"].tolist() == [cfg.api_name]
    assert one[cfg.date_column].iloc[0] == date(2025, 1, 10)
    assert not one.duplicated(list(cfg.keys)).any()
    for col in cfg.columns:
        if "Float64" in col.sql_type:
            assert one.iloc[0][col.name] == 1.25
    assert "ENGINE = MergeTree" in TABLE_SCHEMAS[cfg.table].create_sql("default")
    spec = DATASET_SPECS[dataset]
    assert spec.primary_key == cfg.keys
    if cfg.announcement:
        assert spec.time_semantics == TimeSemantics.ANNOUNCEMENT_DATE
    manager = DWDManager()
    dwd = manager.load_spec("dwd_" + cfg.table)
    for col in manager.build_schema(dwd)["columns"]:
        ClickhouseEngine.column_type_sql(col)
    sql = manager.render_sync_sql(dwd["name"])
    assert f"FROM default.{cfg.table} src" in sql
    assert "FROM default.ricequant_trading_calendar" in sql
    assert "FROM default.trade_cal" not in sql
    assert "lagInFrame" not in sql and "leadInFrame" not in sql
    assert cfg.history_basis in sql
    assert "rice_create_tm" not in dwd["available_trade_date_expr"]
    assert "coalesce" not in dwd["available_trade_date_expr"].lower()
    quality = QualityManager()
    rules = quality.build_rules("dwd", dwd["name"], dwd["name"])
    disclosure = next(r.issue_count_sql for r in rules if r.rule_id == "dwd_partial_unknown_disclosure_labelled")
    assert f"{cfg.date_column} IS NULL" in disclosure


@pytest.mark.parametrize("dataset", MATRIX_SOURCES)
def test_empty_source_has_all_columns_without_invented_values(dataset):
    cfg = MATRIX_SOURCES[dataset]
    result = matrix_source_frame(dataset, pd.DataFrame(), "empty")
    assert result.empty
    assert set(c.name for c in cfg.columns).issubset(result)


@pytest.mark.parametrize("dataset", MATRIX_SOURCES)
def test_conflicting_business_key_fails_closed(dataset):
    cfg = MATRIX_SOURCES[dataset]
    field = next(c.name for c in cfg.columns if "Float64" in c.sql_type)
    raw = pd.DataFrame([row(dataset), row(dataset, **{field: 9.5})])
    with pytest.raises(ValueError, match="conflicting"):
        matrix_source_frame(dataset, raw, "conflict")
    identical = matrix_source_frame(dataset, pd.DataFrame([row(dataset)] * 2), "same")
    assert len(identical) == 1


def test_nullable_numeric_and_timestamp_fields_remain_missing():
    raw = row("stock_shares", total=None, preferred_shares=None, rice_create_tm=None)
    result = matrix_source_frame("stock_shares", pd.DataFrame([raw]), "batch")
    assert pd.isna(result.iloc[0].total)
    assert pd.isna(result.iloc[0].preferred_shares)
    assert pd.isna(result.iloc[0].rice_create_tm)
    with pytest.raises(ValueError, match="unmapped"):
        matrix_source_frame("stock_shares", pd.DataFrame([dict(raw, surprise=1)]), "batch")


def test_infinity_policy_is_explicit_and_excludes_all_valuation_amounts():
    assert len(VALUATION_RATIO_FIELDS) == len(set(VALUATION_RATIO_FIELDS)) == 30
    assert set(VALUATION_RATIO_FIELDS) < set(VALUATION_FIELDS)
    assert set(VALUATION_FIELDS) - set(VALUATION_RATIO_FIELDS) == {
        "market_cap", "market_cap_2", "market_cap_3", "a_share_market_val_3",
        "a_share_market_val_in_circulation", "ev_lyr", "ev_ttm", "ev_lf",
        "ev_no_cash_lyr", "ev_no_cash_ttm", "ev_no_cash_lf",
    }
    for dataset, cfg in MATRIX_SOURCES.items():
        assert cfg.allow_infinite_fields == (VALUATION_RATIO_FIELDS if dataset == "stock_valuation" else ())
        assert all(c.sql_type == "Nullable(Float64)" for c in cfg.columns
                   if c.name in cfg.allow_infinite_fields)


@pytest.mark.parametrize("field", VALUATION_RATIO_FIELDS)
@pytest.mark.parametrize("value", [float("inf"), float("-inf")])
def test_valuation_source_ratios_preserve_infinity_and_warn(field, value, caplog):
    raw = pd.DataFrame([row("stock_valuation", "000892.XSHE", "2015-04-22", **{field: value})])
    raw = raw.set_index(["order_book_id", "trading_date"])
    one = matrix_source_frame("stock_valuation", raw, "batch-a")
    two = matrix_source_frame("stock_valuation", raw, "batch-b")
    assert one.iloc[0][field] == value
    assert one.iloc[0].market_cap_3 == 1.25
    assert one._record_hash.tolist() == two._record_hash.tolist()
    assert "source_infinity_preserved" in caplog.text
    assert "dataset=stock_valuation" in caplog.text
    assert field in caplog.text and "000892.XSHE" in caplog.text and "2015" in caplog.text
    assert "rows=1" in caplog.text


@pytest.mark.parametrize("dataset,field", [
    (dataset, c.name) for dataset, cfg in MATRIX_SOURCES.items() for c in cfg.columns
    if "Float64" in c.sql_type and c.name not in cfg.allow_infinite_fields
])
@pytest.mark.parametrize("value", [float("inf"), float("-inf")])
def test_unapproved_numeric_infinity_still_fails(dataset, field, value):
    with pytest.raises(ValueError, match=f"{dataset} contains non-finite {field}"):
        matrix_source_frame(dataset, pd.DataFrame([row(dataset, **{field: value})]), "bad")


def test_infinity_is_not_null_and_source_hash_distinguishes_sign_and_value():
    frames = [matrix_source_frame("stock_valuation", pd.DataFrame([
        row("stock_valuation", ps_ratio_lyr=value)
    ]), "batch") for value in (float("inf"), float("-inf"), None, float("nan"), 1.25)]
    assert not pd.isna(frames[0].iloc[0].ps_ratio_lyr)
    assert frames[2].iloc[0]._record_hash == frames[3].iloc[0]._record_hash
    assert len({f.iloc[0]._record_hash for f in frames}) == 4
    for value in (float("-inf"), None, 1.25):
        with pytest.raises(ValueError, match="conflicting"):
            matrix_source_frame("stock_valuation", pd.DataFrame([
                row("stock_valuation", ps_ratio_lyr=float("inf")),
                row("stock_valuation", ps_ratio_lyr=value),
            ]), "conflict")
    identical = matrix_source_frame("stock_valuation", pd.DataFrame([
        row("stock_valuation", ps_ratio_lyr=float("inf"))
    ] * 2), "duplicate")
    assert len(identical) == 1 and np.isposinf(identical.iloc[0].ps_ratio_lyr)


def test_valuation_dwd_projects_source_ratios_without_nullification():
    manager = DWDManager()
    cfg = manager.load_spec("dwd_ricequant_stock_valuation")
    columns = {c["name"]: c for c in manager.build_schema(cfg)["columns"]}
    sql = manager.render_sync_sql(cfg["name"])
    for field in VALUATION_RATIO_FIELDS:
        assert columns[field]["nullable"]
        assert f"src.`{field}`" in sql
        assert f"nullIf(src.`{field}`" not in sql
    assert "isFinite" not in sql and "isInfinite" not in sql


def test_smoke_verification_checks_infinity_values_not_only_copied_hashes():
    expected = matrix_source_frame("stock_valuation", pd.DataFrame([
        row("stock_valuation", "000892.XSHE", "2015-04-21"),
        row("stock_valuation", "000892.XSHE", "2015-04-22",
            ps_ratio_lyr=float("inf"), ps_ratio_ttm=float("inf")),
    ]), "smoke")
    actual = expected.copy()
    actual["trading_date"] = pd.to_datetime(actual.trading_date)
    verify_valuation_values(expected, actual)
    actual.loc[1, "ps_ratio_lyr"] = float("nan")
    assert actual._record_hash.equals(expected._record_hash)
    with pytest.raises(AssertionError, match="stored valuation differs: ps_ratio_lyr"):
        verify_valuation_values(expected, actual)


def test_multi_day_abnormal_events_and_directions_do_not_collapse():
    base = row("stock_abnormal")
    rows = [base, dict(base, abnormal_s_date="2025-01-08")]
    assert len(matrix_source_frame("stock_abnormal", pd.DataFrame(rows), "batch")) == 2
    detail = row("stock_abnormal_detail")
    rows = [detail, dict(detail, side="sell"), dict(detail, side="cum"), dict(detail, type="U02")]
    assert len(matrix_source_frame("stock_abnormal_detail", pd.DataFrame(rows), "batch")) == 4


def test_multiple_report_periods_share_announcement_but_not_identity():
    base = row("stock_holder_number")
    raw = pd.DataFrame([base, dict(base, end_date="2024-11-30")])
    assert len(matrix_source_frame("stock_holder_number", raw, "batch")) == 2


@pytest.mark.parametrize("dataset", MATRIX_SOURCES)
def test_client_only_calls_declared_api_with_inclusive_dates(dataset):
    cfg = MATRIX_SOURCES[dataset]
    api = cfg.api_name.split("(")[0]
    calls = []
    module = SimpleNamespace(**{api: lambda *args, **kwargs: calls.append((args, kwargs))})
    client = RqDataClient("token", module)
    client.matrix_data(dataset, ["000001.XSHE"], date(2015, 1, 1), date(2015, 1, 31))
    args, kwargs = calls[0]
    assert kwargs["start_date"] == date(2015, 1, 1)
    assert kwargs["end_date"] == date(2015, 1, 31)
    if not cfg.all_market:
        assert args[0] == ["000001.XSHE"]
    if dataset == "stock_valuation":
        assert kwargs["factor"] == list(VALUATION_FIELDS)
        assert len(VALUATION_FIELDS) == 41
    if dataset.startswith("stock_main_"):
        assert kwargs["is_total"] == (dataset == "stock_main_shareholder")


class State:
    def __init__(self):
        self.events = []
        self.fail_complete_once = False

    def coverage_event(self, spec, key, status, **values):
        if status == "complete" and self.fail_complete_once:
            self.fail_complete_once = False
            raise RuntimeError("checkpoint unavailable")
        self.events.append(deepcopy(dict(dataset=spec.name, key=key, status=status, **values)))

    def latest(self, dataset, key):
        item = next((e for e in reversed(self.events) if e["key"] == key and e["dataset"] == dataset), None)
        return SimpleNamespace(status=item["status"], cursor=deepcopy(item.get("cursor", {}))) if item else None

    def completed_slice_ranges(self, dataset):
        items = {e["key"]: e for e in self.events if e["dataset"] == dataset}
        return {key: (date.fromisoformat(e["range_start"]), date.fromisoformat(e["range_end"]))
                for key, e in items.items() if e["status"] == "complete"}

    def latest_completed_end(self, dataset, prefix=""):
        return max((upper for key, (_, upper) in self.completed_slice_ranges(dataset).items()
                    if key.startswith(prefix)), default=None)


class Storage:
    def __init__(self):
        self.stages = {}
        self.final = {}
        self.publications = []

    def estimate_bytes(self, *_):
        return 1

    def record_quota_observation(self, *_):
        pass

    def prepare_partition_stage(self, spec, suffix):
        name = spec.table + "_stage_" + suffix
        existed = name in self.stages
        self.stages.setdefault(name, matrix_source_frame(spec.name, pd.DataFrame(), "empty"))
        return name, existed

    def replace_partition_stage_batch(self, spec, stage, column, ids, frame):
        old = self.stages[stage]
        keep = old.loc[~old[column].isin(ids)]
        self.stages[stage] = frame.copy() if keep.empty else keep.copy() if frame.empty else pd.concat([keep, frame])

    def publish_source_range_stage(self, spec, stage, partition, column, lower, upper, scope):
        source = self.stages[stage]
        previous = self.final.get(spec.table, source.iloc[:0])
        within = previous[column].between(lower, upper)
        if scope:
            within &= previous.order_book_id.isin(scope)
        keep = previous.loc[~within]
        updated = source.copy() if keep.empty else keep.copy() if source.empty else pd.concat([keep, source])
        assert not updated.duplicated(list(spec.primary_key)).any()
        self.final[spec.table] = updated
        self.publications.append((lower, upper))
        return PublishResult(len(updated), dataframe_hash(updated, spec.primary_key))

    def discard_partition_stage(self, spec, suffix):
        self.stages.pop(spec.table + "_stage_" + suffix, None)


class Client:
    def __init__(self, dataset):
        self.calls = []
        self.pause_after = None
        self.records = [row(dataset), row(dataset, "600519.XSHG")]

    def quota(self):
        return QuotaSnapshot(0, 0)

    def matrix_instruments(self):
        return pd.DataFrame({"order_book_id": ["000001.XSHE", "600519.XSHG", "200001.XSHE"],
                             "de_listed_date": ["2020-01-01", None, None]})

    def matrix_data(self, dataset, ids, lower, upper):
        if self.pause_after is not None and len(self.calls) >= self.pause_after:
            raise QuotaPaused("daily quota")
        self.calls.append((ids, lower, upper))
        cfg = MATRIX_SOURCES[dataset]
        return pd.DataFrame([record for record in self.records
                             if (cfg.all_market or record["order_book_id"] in ids)
                             and lower <= date.fromisoformat(record[cfg.date_column]) <= upper])


def runner(dataset="stock_turnover_rate", today=date(2025, 1, 31)):
    result = RiceQuantRunner(
        RiceQuantSettings(DatabaseSettings("localhost"), "token", matrix_batch_size=1),
        client=Client(dataset), storage=Storage(), today=today,
    )
    result.state = State()
    result.calendars = []
    result._sync_calendar = lambda lower, upper: result.calendars.append((lower, upper))
    return result


def test_partial_month_and_partial_universe_preserve_unrequested_rows():
    r = runner()
    dataset = "stock_turnover_rate"
    table = MATRIX_SOURCES[dataset].table
    r.client.records += [row(dataset, day="2025-01-30")]
    sync_matrix_source(r, dataset, "backfill", date(2025, 1, 1), date(2025, 1, 31))
    r.requested_order_book_ids = ("000001.XSHE",)
    r.client.records = []
    sync_matrix_source(r, dataset, "backfill", date(2025, 1, 1), date(2025, 1, 15))
    remaining = r.storage.final[table]
    assert set(zip(remaining.order_book_id, remaining.trading_date)) == {
        ("000001.XSHE", date(2025, 1, 30)), ("600519.XSHG", date(2025, 1, 10)),
    }


def test_resumed_month_finishes_original_interval_before_extending():
    r = runner(today=date(2025, 1, 15))
    dataset = "stock_turnover_rate"
    r.client.pause_after = 1
    with pytest.raises(QuotaPaused):
        sync_matrix_source(r, dataset, "backfill", date(2025, 1, 1), None)
    assert r.client.calls[0][2] == date(2025, 1, 15)
    r.today = date(2025, 1, 31)
    r.client.pause_after = None
    r.client.records += [row(dataset, day="2025-01-30")]
    sync_matrix_source(r, dataset, "backfill", date(2025, 1, 1), None)
    assert r.client.calls[1] == (["600519.XSHG"], date(2025, 1, 1), date(2025, 1, 15))
    assert r.client.calls[2] == (["000001.XSHE"], date(2025, 1, 1), date(2025, 1, 31))
    assert r.storage.publications == [(date(2025, 1, 1), date(2025, 1, 15)), (date(2025, 1, 1), date(2025, 1, 31))]


def test_source_dates_not_report_dates_bound_announcements():
    dataset = "stock_holder_number"
    r = runner(dataset)
    sync_matrix_source(r, dataset, "backfill", date(2025, 1, 1), date(2025, 1, 15))
    stored = r.storage.final[MATRIX_SOURCES[dataset].table]
    assert set(stored.end_date) == {date(2024, 12, 31)}
    assert set(stored.info_date) == {date(2025, 1, 10)}


def test_publish_checkpoint_crash_reuses_completed_stage_without_refetch():
    r = runner()
    r.state.fail_complete_once = True
    with pytest.raises(RuntimeError, match="checkpoint"):
        sync_matrix_source(r, "stock_turnover_rate", "backfill", date(2025, 1, 1), date(2025, 1, 31))
    calls = len(r.client.calls)
    sync_matrix_source(r, "stock_turnover_rate", "backfill", date(2025, 1, 1), date(2025, 1, 31))
    assert len(r.client.calls) == calls
    assert len(r.storage.final["ricequant_stock_turnover_rate"]) == 2


def test_missing_stage_restarts_from_first_id_not_a_saved_cursor():
    r = runner()
    r.client.pause_after = 1
    with pytest.raises(QuotaPaused):
        sync_matrix_source(r, "stock_turnover_rate", "backfill", date(2025, 1, 1), date(2025, 1, 31))
    r.storage.stages.clear()
    r.client.pause_after = None
    sync_matrix_source(r, "stock_turnover_rate", "backfill", date(2025, 1, 1), date(2025, 1, 31))
    assert r.client.calls[1][0] == ["000001.XSHE"]


def test_all_market_api_selected_scope_does_not_replace_other_stocks():
    r = runner("stock_abnormal")
    sync_matrix_source(r, "stock_abnormal", "backfill", date(2025, 1, 1), date(2025, 1, 31))
    r.requested_order_book_ids = ("000001.XSHE",)
    r.client.records = [row("stock_abnormal", "600519.XSHG")]
    sync_matrix_source(r, "stock_abnormal", "backfill", date(2025, 1, 1), date(2025, 1, 31))
    assert r.storage.final["ricequant_stock_abnormal"].order_book_id.tolist() == ["600519.XSHG"]


def test_current_source_flag_does_not_change_existing_tushare_versioning():
    manager = DWDManager()
    assert "leadInFrame" in manager.render_sync_sql("dwd_stock_income")
    assert "lagInFrame" in manager.render_sync_sql("dwd_stock_income")
    assert "leadInFrame" not in manager.render_sync_sql("dwd_ricequant_stock_shares")


def test_selected_stock_progress_does_not_advance_all_market_watermark():
    r = runner()
    r.settings = replace(r.settings, matrix_start_date="2025-01-01")
    r.requested_order_book_ids = ("000001.XSHE",)
    sync_matrix_source(r, "stock_turnover_rate", "backfill", date(2025, 1, 10), date(2025, 1, 10))
    r.requested_order_book_ids = ()
    previous_calls = len(r.client.calls)
    sync_matrix_source(r, "stock_turnover_rate", "incremental", None, None)
    assert r.client.calls[previous_calls][1] == date(2025, 1, 1)


def test_changed_source_contract_does_not_resume_an_old_stage():
    r = runner()
    r.client.pause_after = 1
    with pytest.raises(QuotaPaused):
        sync_matrix_source(r, "stock_turnover_rate", "backfill", date(2025, 1, 1), date(2025, 1, 31))
    r.state.events[-1]["cursor"]["contract_hash"] = "old-contract"
    r.client.pause_after = None
    with pytest.raises(ValueError, match="contract changed"):
        sync_matrix_source(r, "stock_turnover_rate", "backfill", date(2025, 1, 1), date(2025, 1, 31))
    assert len(r.client.calls) == 1


def test_old_infinity_failure_resumes_saved_stage_and_completed_months(monkeypatch):
    r = runner("stock_valuation", today=date(2015, 4, 30))
    r.client.matrix_instruments = lambda: pd.DataFrame({"order_book_id": ["000001.XSHE", "000892.XSHE"]})
    r.client.records = [
        row("stock_valuation", identifier, day)
        for identifier in ("000001.XSHE", "000892.XSHE") for day in ("2015-01-05", "2015-04-22")
    ]
    r.client.records[-1]["ps_ratio_lyr"] = float("inf")
    def old_strict_transform(dataset, raw, batch_id):
        if not raw.empty and np.isinf(raw.ps_ratio_lyr).any():
            raise ValueError("stock_valuation contains non-finite ps_ratio_lyr")
        return matrix_source_frame(dataset, raw, batch_id)
    with monkeypatch.context() as context:
        context.setattr("ricequant_integration.matrix_ingestion.matrix_source_frame", old_strict_transform)
        with pytest.raises(ValueError, match="non-finite"):
            sync_matrix_bundle(r, ["stock_valuation"], "backfill", date(2015, 1, 1), date(2015, 4, 30))
    assert len(r.storage.stages) == 1
    assert len(next(iter(r.storage.stages.values()))) == 1
    # Actual pre-fix production checkpoint: numeric acceptance is relaxed,
    # but the source schema/key/date contract and its hash are unchanged.
    assert r.state.latest("stock_valuation", "e3b0c44298fc1c14:2015-04").cursor["contract_hash"] == (
        "394066af816cf494cbe3f5ee3eed8aedc0fbc6cbc427e5a27eba74f98f0b59c4"
    )
    calls_before_resume = len(r.client.calls)
    sync_matrix_bundle(r, ["stock_valuation"], "backfill", date(2015, 1, 1), date(2015, 4, 30))
    assert r.client.calls[calls_before_resume:] == [
        (["000892.XSHE"], date(2015, 4, 1), date(2015, 4, 30))
    ]
    final = r.storage.final["ricequant_stock_valuation"]
    assert len(final) == 4 and not final.duplicated(["trading_date", "order_book_id"]).any()
    assert np.isposinf(final.loc[final.trading_date == date(2015, 4, 22), "ps_ratio_lyr"]).sum() == 1
    assert not r.storage.stages


def test_bundle_resume_skips_completed_months_but_successful_rerun_refreshes():
    r = runner(today=date(2025, 2, 28))
    r.client.records += [row("stock_turnover_rate", day="2025-02-10"), row("stock_turnover_rate", "600519.XSHG", day="2025-02-10")]
    r.client.pause_after = 2
    with pytest.raises(QuotaPaused):
        sync_matrix_bundle(r, ["stock_turnover_rate"], "backfill", date(2025, 1, 1), date(2025, 2, 28))
    r.client.pause_after = None
    sync_matrix_bundle(r, ["stock_turnover_rate"], "backfill", date(2025, 1, 1), date(2025, 2, 28))
    assert len(r.client.calls) == 4  # January not downloaded again
    assert r.client.calls[2][1] == date(2025, 2, 1)
    sync_matrix_bundle(r, ["stock_turnover_rate"], "backfill", date(2025, 1, 1), date(2025, 2, 28))
    assert len(r.client.calls) == 8  # completed request explicitly rerun = refresh


def test_bundle_resume_does_not_redownload_a_completed_dataset():
    datasets = ["stock_turnover_rate", "stock_shares"]
    r = runner(today=date(2025, 2, 28))
    calls = []
    quota = [5]
    def download(dataset, ids, lower, upper):
        if len(calls) >= quota[0]:
            raise QuotaPaused("quota")
        calls.append((dataset, ids, lower, upper))
        return pd.DataFrame([row(dataset, i, day=day) for i in ids for day in ["2025-01-10", "2025-02-10"]
                             if lower <= date.fromisoformat(day) <= upper])
    r.client.matrix_data = download
    with pytest.raises(QuotaPaused):
        sync_matrix_bundle(r, datasets, "backfill", date(2025, 1, 1), date(2025, 2, 28))
    assert sum(c[0] == "stock_turnover_rate" for c in calls) == 4
    quota[0] = 99
    sync_matrix_bundle(r, datasets, "backfill", date(2025, 1, 1), date(2025, 2, 28))
    assert sum(c[0] == "stock_turnover_rate" for c in calls) == 4
    assert len(r.storage.final["ricequant_stock_shares"]) == 4


def test_bundle_extends_a_saved_cutoff_without_repeating_full_history():
    r = runner(today=date(2025, 1, 15))
    r.client.pause_after = 1
    with pytest.raises(QuotaPaused):
        sync_matrix_bundle(r, ["stock_turnover_rate"], "backfill", date(2025, 1, 1), date(2025, 1, 31))
    r.today = date(2025, 1, 31)
    r.client.pause_after = None
    r.client.records += [row("stock_turnover_rate", day="2025-01-30")]
    sync_matrix_bundle(r, ["stock_turnover_rate"], "backfill", date(2025, 1, 1), date(2025, 1, 31))
    assert r.client.calls[1] == (["600519.XSHG"], date(2025, 1, 1), date(2025, 1, 15))
    assert r.client.calls[2][1] == date(2025, 1, 9)
    assert r.client.calls[2][2] == date(2025, 1, 31)
