"""Native source presence, SDK alignment, and resumable factor publication."""
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import Mock

import numpy as np
import pandas as pd
import pytest
import rqdatac.services.factor as sdk

from ricequant_integration.factor_catalog import FACTOR_KEYS
from ricequant_integration.factor_ingestion import factor_frame
from ricequant_integration.factor_response import native_factor_frame
from ricequant_integration.quota import QuotaPaused
from tests.test_ricequant_factor_daily import runner, raw, download, DAYS, IDS


NAMES = ("pe_ratio_ttm", "return_on_equity")


@pytest.fixture
def native(monkeypatch):
    rpc = Mock()
    monkeypatch.setattr(sdk, "get_client", lambda: rpc)
    monkeypatch.setattr(sdk, "ensure_order_book_ids", lambda ids, **kw: ids)
    monkeypatch.setattr(sdk, "get_trading_dates", lambda *a, **kw: DAYS)
    monkeypatch.setattr(sdk, "_listed_only", lambda frame, *a: frame)
    def fetch(series):
        rpc.execute.return_value = series
        return native_factor_frame(SimpleNamespace(__version__="3.8.1"), IDS, NAMES, *DAYS)
    return fetch, rpc


@pytest.mark.parametrize("value", [1.25, None, np.nan, 0., np.inf, -np.inf])
def test_only_source_returned_positions_are_materialized(native, value):
    fetch, rpc = native
    source = fetch([(IDS[0], NAMES[0], [value])])
    frame = factor_frame(source, NAMES, IDS, *DAYS, DAYS, "native")
    assert len(source)==len(frame)==1
    assert frame[list(FACTOR_KEYS)].iloc[0].tolist()==[NAMES[0],DAYS[0],IDS[0]]
    if pd.isna(value):
        assert frame.factor_value.isna().all()
    else:
        assert frame.factor_value.iloc[0]==value
    rpc.execute.assert_called_once_with("get_factor_from_store", IDS, list(NAMES), 20150105, 20150106,
                                        universe=None, market="cn")


@pytest.mark.parametrize("series", [None, [], [(IDS[0],NAMES[0],[])], [(IDS[0],NAMES[0],[]),(IDS[1],NAMES[1],[])]])
def test_missing_and_empty_source_series_do_not_create_null_rows(native, series):
    source = native[0](series)
    assert factor_frame(source,NAMES,IDS,*DAYS,DAYS,"empty").empty


def test_empty_first_series_does_not_hide_later_returned_values(native):
    source = native[0]([(IDS[0],NAMES[0],[]),(IDS[1],NAMES[1],[None,2.5])])
    frame = factor_frame(source,NAMES,IDS,*DAYS,DAYS,"mixed")
    assert len(frame)==2 and frame.order_book_id.eq(IDS[1]).all()
    assert frame.factor_value.isna().tolist()==[True,False]


def test_alignment_matches_pinned_sdk_tail_trim_and_no_trailing_placeholders(native):
    source = native[0]([(IDS[0],NAMES[0],[99.,1.25,2.5]),(IDS[1],NAMES[1],[3.5])])
    frame = factor_frame(source,NAMES,IDS,*DAYS,DAYS,"aligned")
    assert frame.factor_value.tolist()==[1.25,2.5,3.5]
    assert frame.trading_date.tolist()==[DAYS[0],DAYS[1],DAYS[0]]


@pytest.mark.parametrize("series", [
    {}, [(IDS[0],NAMES[0])], [("000002.XSHE",NAMES[0],[1.])],
    [(IDS[0],"unknown_factor",[1.])], [(IDS[0],NAMES[0],None)],
])
def test_malformed_native_responses_are_rejected(native, series):
    with pytest.raises(ValueError):
        native[0](series)


def test_native_conflicting_series_are_not_overwritten_by_sdk_grid(native):
    source = native[0]([(IDS[0],NAMES[0],[1.25]),(IDS[0],NAMES[0],[None])])
    with pytest.raises(ValueError,match="conflicting"):
        factor_frame(source,NAMES,IDS,*DAYS,DAYS,"conflict")


def test_adapter_rejects_unverified_sdk_version():
    with pytest.raises(RuntimeError,match="3.8.1"):
        native_factor_frame(SimpleNamespace(__version__="3.9.0"),IDS,NAMES,*DAYS)


def test_listing_filter_is_applied_to_actual_rows(native, monkeypatch):
    monkeypatch.setattr(sdk,"_listed_only",lambda frame,*a:frame.loc[frame.index.get_level_values("date")==pd.Timestamp(DAYS[1])])
    source = native[0]([(IDS[0],NAMES[0],[1.25,None])])
    assert len(source)==1 and source.date.iloc[0]==pd.Timestamp(DAYS[1])
    assert pd.isna(source.factor_value.iloc[0])


def test_native_null_updates_only_returned_key_and_statistics(runner):
    download(runner,names=NAMES)
    before = runner.storage.final.copy()
    def native_response(ids,names,lo,hi):
        return pd.DataFrame([(IDS[0],DAYS[0],NAMES[0],None)],columns=["order_book_id","date","factor_name","factor_value"]) if IDS[0] in ids else pd.DataFrame()
    runner.client.stock_factor_daily.side_effect=native_response
    download(runner,names=NAMES)
    final=runner.storage.final
    assert len(final)==len(before)==8
    selected=final.factor_name.eq(NAMES[0])&final.order_book_id.eq(IDS[0])&final.trading_date.eq(DAYS[0])
    assert final.loc[selected,"factor_value"].isna().all()
    old_selected=before.factor_name.eq(NAMES[0])&before.order_book_id.eq(IDS[0])&before.trading_date.eq(DAYS[0])
    pd.testing.assert_frame_equal(before.loc[~old_selected].sort_values(list(FACTOR_KEYS)).reset_index(drop=True),
                                 final.loc[~selected].sort_values(list(FACTOR_KEYS)).reset_index(drop=True))
    complete=[e for k,e in runner.state.events.items() if k.startswith("factor:") and e["status"]=="complete"]
    stats={e["cursor"]["factor_name"]:e["cursor"]["statistics"] for e in complete}
    assert stats[NAMES[0]]["rows"]==1 and stats[NAMES[0]]["nulls"]==1
    assert stats[NAMES[1]]["rows"]==0


def test_legacy_partial_stage_is_preserved_and_not_published(runner):
    runner.client.stock_factor_daily.side_effect=[raw([IDS[0]]),QuotaPaused("pause")]
    with pytest.raises(QuotaPaused):
        download(runner)
    month=next(e for k,e in runner.state.events.items() if k.startswith("factor_month:"))
    month["cursor"].pop("source_presence_policy")
    saved=deepcopy(runner.storage.stages)
    calls=runner.client.stock_factor_daily.call_count
    with pytest.raises(ValueError,match="returned-key provenance"):
        download(runner)
    assert runner.client.stock_factor_daily.call_count==calls
    assert runner.storage.final.empty
    assert runner.storage.stages.keys()==saved.keys()
    for key in saved:
        pd.testing.assert_frame_equal(saved[key],runner.storage.stages[key])
