"""Explicit consensus normalization; no vendor/source substitution."""
from __future__ import annotations

import hashlib
import json
import logging
from datetime import date

import numpy as np
import pandas as pd

from ricequant_integration.consensus_sources import CONSENSUS_SOURCES, INDICATOR, COMP, IDENTITY_FIELDS, SOURCE_TIMES
from ricequant_integration.consensus_response import TARGET_PRESENT, FORECAST_PRESENT, FORECAST_FIELDS
from ricequant_integration.transform import METADATA, _normalise_index, _shanghai_datetime, _record_hash, add_metadata

LOGGER = logging.getLogger(__name__)


def _select_latest_reports(frame, keys):
    """Current source records, not a reconstructed report revision history."""
    retained = []
    for key,group in frame.groupby(list(keys),sort=False,dropna=False):
        if len(group) == 1 or group._record_hash.nunique() == 1:
            retained.append(group.index[0])
            continue
        identity = dict(zip(keys,key))
        if group.rice_create_tm.isna().any():
            raise ValueError(f"conflicting consensus rows share one business key: missing source receipt time key={identity}")
        latest = group.loc[group.rice_create_tm.eq(group.rice_create_tm.max())]
        if latest._record_hash.nunique() != 1:
            if latest.create_tm.isna().any():
                raise ValueError(f"conflicting consensus rows share one business key: missing provider receipt time "
                                 f"at latest rice_create_tm key={identity}")
            latest = latest.loc[latest.create_tm.eq(latest.create_tm.max())]
            if latest._record_hash.nunique() != 1:
                raise ValueError(f"conflicting consensus rows share one business key: ambiguous latest receipt "
                                 f"after rice_create_tm/create_tm ordering key={identity}")
        retained.append(latest.index[0])
        comparison = group.drop(columns=[*SOURCE_TIMES,*METADATA])
        fields = [c for c in comparison if len({_record_hash({c:v}) for v in comparison[c]}) > 1]
        LOGGER.warning("consensus_latest_source_record_selected dataset=%s key=%s rows=%d "
                       "discarded_rows=%d selected_rice_create_tm=%s selected_create_tm=%s "
                       "selection_order=rice_create_tm,create_tm changed_fields=%s",
                       INDICATOR,identity,len(group),len(group)-1,latest.rice_create_tm.iloc[0],
                       latest.create_tm.iloc[0],fields)
    return frame.loc[retained]


def consensus_frame(dataset, raw, batch_id, ids, lower, upper, *, axis="rice_create_tm", report_range=0):
    contract = CONSENSUS_SOURCES[dataset]
    columns = [c.name for c in contract.columns]
    if raw is None or (isinstance(raw, pd.DataFrame) and raw.empty):
        return pd.DataFrame(columns=[*columns, *METADATA])
    if not isinstance(raw, pd.DataFrame) or raw.columns.duplicated().any():
        raise ValueError("consensus requires a DataFrame with unique columns")
    result = _normalise_index(raw)
    target_presence = None
    forecast_presence = None
    if dataset == COMP and report_range == 3:
        target_presence = result.pop(TARGET_PRESENT) if TARGET_PRESENT in result else pd.Series(
            int("con_targ_price" in result), index=result.index)
        if target_presence.isna().any() or not target_presence.isin([0, 1]).all():
            raise ValueError("consensus invalid target-price presence marker")
        if "con_targ_price" not in result:
            if target_presence.any():
                raise ValueError("consensus target-price marked returned but column is missing")
            result["con_targ_price"] = None
        if result.loc[target_presence.eq(0), "con_targ_price"].notna().any():
            raise ValueError("consensus unreturned target-price has a value")
        returned = set(FORECAST_FIELDS) & set(result)
        if returned and len(returned) != len(FORECAST_FIELDS):
            raise ValueError(f"consensus unmapped or missing forecast columns: "
                             f"missing={sorted(set(FORECAST_FIELDS)-returned)}")
        forecast_presence = result.pop(FORECAST_PRESENT) if FORECAST_PRESENT in result else pd.Series(
            int(bool(returned)), index=result.index)
        if forecast_presence.isna().any() or not forecast_presence.isin([0, 1]).all():
            raise ValueError("consensus invalid forecast presence marker")
        if not returned:
            if forecast_presence.any():
                raise ValueError("consensus forecast marked returned but columns are missing")
            for name in FORECAST_FIELDS:
                result[name] = None
        if result.loc[forecast_presence.eq(0), list(FORECAST_FIELDS)].notna().any().any():
            raise ValueError("consensus unreturned forecast has a value")
        if (forecast_presence.eq(0) & target_presence.eq(0)).any():
            raise ValueError("consensus row has no returned forecast or target-price group")
    if dataset != INDICATOR and "report_range" in result:
        if not result.report_range.eq(report_range).all():
            raise ValueError("consensus response report_range differs from request")
        result = result.drop(columns="report_range")
    supported = set(contract.fields(report_range))
    generated = {"report_key"} if dataset == INDICATOR else {"report_range"}
    expected = set(columns) - generated
    if dataset != INDICATOR:
        expected -= set(contract.fields(0)) - supported
    expected.remove(contract.date_column)
    expected.add("date")
    if set(result) != expected or result.columns.duplicated().any():
        raise ValueError(f"consensus unmapped or missing columns: missing={sorted(expected-set(result))} extra={sorted(set(result)-expected)}")
    result = result.rename(columns={"date": contract.date_column})
    if dataset != INDICATOR:
        result["report_range"] = report_range
        for name in set(contract.fields(0)) - supported:
            result[name] = None  # Unsupported in this source request, not a cross-range fallback.
    infinity = {}
    for column in contract.columns:
        name, kind = column.name, column.sql_type
        if name in generated:
            continue
        if "DateTime" in kind:
            parsed = pd.to_datetime(result[name], format="ISO8601", errors="raise")
            if any(value.nanosecond != 0 for value in parsed.dropna()):
                raise ValueError(f"consensus timestamp {name} exceeds DateTime64(6) precision")
            result[name] = _shanghai_datetime(parsed)
        elif "Date32" in kind:
            result[name] = pd.to_datetime(result[name], format="ISO8601", errors="raise").dt.date
        elif "Float64" in kind:
            result[name] = pd.to_numeric(result[name], errors="raise").astype("float64")
            if np.isinf(result[name]).any():
                infinity[name] = {"positive": int(np.isposinf(result[name]).sum()), "negative": int(np.isneginf(result[name]).sum())}
        elif "UInt" in kind:
            numeric = pd.to_numeric(result[name], errors="raise")
            present = numeric.dropna()
            maximum = 255 if "UInt8" in kind else 2**32-1
            if not np.isfinite(present).all() or (present % 1 != 0).any() or (present < 0).any() or (present > maximum).any():
                raise ValueError(f"consensus invalid integer {name}")
            if name == "data_source" and not present.isin([0, 1]).all():
                raise ValueError("consensus unknown data_source")
            result[name] = numeric.astype("UInt8" if "UInt8" in kind else "UInt32")
        elif "String" in kind:
            result[name] = result[name].map(lambda v: None if pd.isna(v) else str(v))
    required = [c.name for c in contract.columns if not c.sql_type.startswith("Nullable") and c.name not in generated]
    if result[required].isna().any().any():
        raise ValueError("consensus missing business identity")
    for name in ("order_book_id", "institute", "report_title"):
        if name in result and result[name].str.strip().eq("").any():
            raise ValueError(f"consensus empty identity {name}")
    if set(result.order_book_id) - set(ids):
        raise ValueError("consensus response outside requested instrument scope")
    filter_dates = result[contract.date_column] if dataset != INDICATOR or axis == "rpt_dt" else result.rice_create_tm.dt.date
    if filter_dates.isna().any() or not filter_dates.between(lower, upper).all():
        raise ValueError("consensus response outside requested date axis scope")
    if dataset == INDICATOR:
        def identity(row):
            values = [None if pd.isna(row[n]) else int(row[n]) if n == "data_source" else row[n] for n in IDENTITY_FIELDS]
            return hashlib.sha256(json.dumps(values, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()
        result["report_key"] = [identity(row) for row in result.to_dict("records")]
    if infinity:
        LOGGER.warning("source_infinity_preserved dataset=%s fields=%s rows=%d", dataset, infinity, len(result))
    result = add_metadata(result[columns], contract.api_name, batch_id)
    if target_presence is not None:
        # Stage-only provenance; it is not a business value or part of its hash.
        result[TARGET_PRESENT] = target_presence.astype("uint8")
        result[FORECAST_PRESENT] = forecast_presence.astype("uint8")
    duplicate = result.duplicated(list(contract.keys), keep=False)
    if duplicate.any():
        if dataset == INDICATOR:
            # Validation above applies to every source row. For duplicate
            # identities keep the whole latest source row, including NULLs;
            # never merge fields from earlier rows or resolve ambiguous ties.
            single = result.loc[~duplicate]
            collapsed = _select_latest_reports(result.loc[duplicate],contract.keys)
            result = pd.concat([single,collapsed]).sort_index()
        else:
            if (result.loc[duplicate].groupby(list(contract.keys))["_record_hash"].nunique() > 1).any():
                raise ValueError("conflicting consensus rows share one business key")
            if TARGET_PRESENT in result and (result.loc[duplicate].groupby(list(contract.keys))[TARGET_PRESENT].nunique() > 1).any():
                raise ValueError("conflicting consensus target-price presence for one business key")
            if FORECAST_PRESENT in result and (result.loc[duplicate].groupby(list(contract.keys))[FORECAST_PRESENT].nunique() > 1).any():
                raise ValueError("conflicting consensus forecast presence for one business key")
            result = result.drop_duplicates(list(contract.keys))
    return result.reset_index(drop=True)


def restore_unreturned_target_prices(frame, existing):
    """Compatibility entry point for the first, target-only omission policy."""
    if not frame[TARGET_PRESENT].eq(0).all() or not frame.report_range.eq(3).all():
        raise ValueError("only unreturned range-3 target prices may be restored")
    return restore_unreturned_comp_groups(frame, existing)


def restore_unreturned_comp_groups(frame, existing):
    """Resolve omitted groups against current same-key ODS on every publish.

    Forecast values and their baseline year form one group; target price is
    independent. Returned NULLs always overwrite. Source receipt timestamps
    remain those of this response, not a reconstructed per-field PIT history.
    """
    contract = CONSENSUS_SOURCES[COMP]
    result = frame.copy()
    if FORECAST_PRESENT not in result:
        result[FORECAST_PRESENT] = 1  # Already accepted legacy forecast rows.
    markers = result[[TARGET_PRESENT, FORECAST_PRESENT]]
    if markers.isna().any().any() or not markers.isin([0, 1]).all().all():
        raise ValueError("consensus invalid group presence markers")
    if not result.report_range.eq(3).all() or not markers.eq(0).any(axis=1).all():
        raise ValueError("only unreturned range-3 groups may be restored")
    if markers.eq(0).all(axis=1).any():
        raise ValueError("consensus row has no returned value group")
    if result.loc[result[TARGET_PRESENT].eq(0), "con_targ_price"].notna().any():
        raise ValueError("unreturned target price must be empty before restoration")
    if result.loc[result[FORECAST_PRESENT].eq(0), list(FORECAST_FIELDS)].notna().any().any():
        raise ValueError("unreturned forecast must be empty before restoration")
    keys = list(contract.keys)
    result["trading_date"] = pd.to_datetime(result.trading_date).dt.date
    groups = {TARGET_PRESENT: ("con_targ_price",), FORECAST_PRESENT: (*FORECAST_FIELDS, "report_year_t")}
    needed = [name for marker, names in groups.items() if result[marker].eq(0).any() for name in names]
    previous = existing[keys + needed].copy()
    previous["trading_date"] = pd.to_datetime(previous.trading_date).dt.date
    previous = previous.rename(columns={name: name+"_previous" for name in needed})
    result = result.merge(
        previous, on=keys, how="left", validate="one_to_one")
    for marker, names in groups.items():
        absent = result[marker].eq(0)
        if absent.any():
            for name in names:
                result[name] = result[name].where(~absent, result[name+"_previous"])
            if marker == TARGET_PRESENT:
                LOGGER.warning("consensus_target_price_omitted dataset=%s rows=%d retained_non_null_values=%d "
                               "policy=same_business_key_existing_value_no_cross_range_fill",
                               COMP, absent.sum(), result.loc[absent, "con_targ_price"].notna().sum())
            else:
                LOGGER.warning("consensus_forecast_group_omitted dataset=%s rows=%d retained_non_null_values=%d "
                               "retained_report_years=%d policy=same_business_key_existing_group_no_cross_range_fill",
                               COMP, absent.sum(), result.loc[absent, list(FORECAST_FIELDS)].notna().sum().sum(),
                               result.loc[absent, "report_year_t"].notna().sum())
    # query_df represents Date32 as Timestamp and nullable UInt as floats in
    # some drivers. Restore validated business types before calculating hashes.
    for column in contract.columns:
        name, kind = column.name, column.sql_type
        if "DateTime" in kind:
            result[name] = _shanghai_datetime(result[name])
        elif "Date32" in kind:
            result[name] = pd.to_datetime(result[name]).dt.date
        elif "UInt" in kind:
            result[name] = result[name].astype("UInt8" if "UInt8" in kind else "UInt32")
        elif "Float64" in kind:
            result[name] = result[name].astype("float64")
    result = result[[c.name for c in contract.columns] + list(METADATA)]
    result["_record_hash"] = [_record_hash(row) for row in result.to_dict("records")]
    return result


def value_statistics(frame, fields):
    # ClickHouse query_df may return a zero-row frame without column names.
    # A successful empty response has zero values; nonempty frames must still
    # contain every requested field, so do not use DataFrame.empty here.
    if len(frame) == 0:
        return {"rows": 0, "finite_values": 0, "null_values": 0, "zero_values": 0,
                "positive_infinity": 0, "negative_infinity": 0}
    values = frame[list(fields)].to_numpy(dtype="float64", na_value=np.nan)
    return {"rows": len(frame), "finite_values": int(np.isfinite(values).sum()),
            "null_values": int(np.isnan(values).sum()), "zero_values": int((values == 0).sum()),
            "positive_infinity": int(np.isposinf(values).sum()), "negative_infinity": int(np.isneginf(values).sum())}
