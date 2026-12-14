"""Pinned native factor-series adapter: absent keys are not explicit NULLs."""
from datetime import timedelta
import importlib

import pandas as pd


RETURNED_KEY_POLICY = "native_returned_keys_v1"
SOURCE_COLUMNS = ("order_book_id", "date", "factor_name", "factor_value")


def native_factor_frame(rq, identifiers, factors, start, end):
    # The public 3.8.1 get_factor DataFrame loses source presence information.
    # Keep its validation, date alignment and listing filter, but materialize
    # only returned series positions. Do not patch the shared SDK connection.
    if getattr(rq, "__version__", None) != "3.8.1":
        raise RuntimeError("native factor response requires rqdatac==3.8.1; verify the adapter before upgrading")
    sdk = importlib.import_module("rqdatac.services.factor")
    ids = sdk.ensure_order_book_ids(identifiers, type="CS", market="cn")
    if set(ids) != set(identifiers):
        raise ValueError("factor SDK validation changed the requested stock scope")
    names = list(dict.fromkeys(sdk.ensure_list_of_string(list(factors))))
    lower, upper = sdk.ensure_date_range(start, end, timedelta(days=15))
    if lower < sdk.MIN_FACTOR_DAYS["cn"]:
        raise ValueError("factor request precedes the SDK history boundary")
    data = sdk.get_client().execute(
        "get_factor_from_store", list(ids), names, lower, upper, universe=None, market="cn")
    empty = pd.DataFrame(columns=SOURCE_COLUMNS)
    if data is None or (isinstance(data, (list, tuple)) and len(data) == 0):
        return empty
    if not isinstance(data, (list, tuple)):
        raise ValueError("factor native response must contain source series")
    dates = pd.DatetimeIndex(pd.to_datetime(sdk.get_trading_dates(lower, upper, market="cn")))
    if dates.has_duplicates or not dates.is_monotonic_increasing:
        raise ValueError("factor SDK calendar is not unique and ordered")
    records = []
    for series in data:
        if not isinstance(series, (list, tuple)) or len(series) != 3:
            raise ValueError("factor native response has a malformed source series")
        identifier, name, values = series
        if identifier not in ids or name not in names:
            raise ValueError("factor native response is outside the requested stock/factor scope")
        if not isinstance(values, (list, tuple)):
            raise ValueError("factor native source values must be a sequence")
        length = min(len(dates), len(values))
        if length:
            # This is the pinned SDK's alignment, including its tail trim.
            # A short series has no records for the unreturned trailing dates.
            records.extend((identifier, day, name, value)
                           for day, value in zip(dates[:length], values[-length:]))
    if not records:
        return empty
    frame = pd.DataFrame(records, columns=SOURCE_COLUMNS).set_index(["order_book_id", "date"])
    return sdk._listed_only(frame, list(ids), "cn").reset_index()
