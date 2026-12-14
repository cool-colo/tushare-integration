"""Pinned aggregate response adapter, retaining independent group presence."""
import importlib

import pandas as pd

from ricequant_integration.consensus_sources import COMP3_FIELDS


TARGET_PRESENT = "_rq_con_targ_price_present"
FORECAST_PRESENT = "_rq_forecast_present"
FORECAST_FIELDS = tuple(f for f in COMP3_FIELDS if f != "con_targ_price")


def native_comp3_frame(rq, identifiers, fields, start, end):
    # The public SDK unions separate forecast/target-price dictionaries. A NaN
    # in that union cannot distinguish an absent key from an explicit NULL.
    if getattr(rq, "__version__", None) != "3.8.1":
        raise RuntimeError("native consensus response requires rqdatac==3.8.1; verify before upgrading")
    sdk = importlib.import_module("rqdatac.services.consensus")
    identifiers = [identifiers] if isinstance(identifiers, str) else list(identifiers)
    ids = sdk.ensure_order_book_ids(identifiers, type="CS", market="cn")
    if set(ids) != set(identifiers):
        raise ValueError("consensus SDK validation changed the requested stock scope")
    names = sdk.ensure_list_of_string(list(fields), "consensus_comp_indicator")
    pool = [*sdk.CONSENSUS_COMP_INDICATOR_FIELDS_V, *sdk.CONSENSUS_COMP_INDICATORS_FIELDS_GRD_HIST]
    sdk.check_items_in_container(names, pool, "consensus_comp_indicator")
    data = sdk.get_client().execute(
        "consensus.get_comp_indicators", ids, sdk.ensure_date_int(start), sdk.ensure_date_int(end),
        names, report_range=3, market="cn",
    )
    if data is None or (isinstance(data, (list, tuple)) and not data):
        return None
    if not isinstance(data, (list, tuple)):
        raise ValueError("consensus native response must contain source dictionaries")
    merged = {}
    for record in data:
        if not isinstance(record, dict) or not {"order_book_id", "date"} <= record.keys():
            raise ValueError("consensus native response has a malformed source dictionary")
        if TARGET_PRESENT in record or FORECAST_PRESENT in record:
            raise ValueError("consensus source returned a reserved presence column")
        key = (record["order_book_id"], record["date"])
        row = merged.setdefault(key, {})
        # Exactly the pinned SDK's first-key-wins union; no new field precedence.
        for name, value in record.items():
            if name not in row:
                row[name] = value
    records = []
    for key, row in merged.items():
        returned = set(FORECAST_FIELDS) & row.keys()
        if returned and len(returned) != len(FORECAST_FIELDS):
            raise ValueError(f"consensus native response has partial forecast columns: key={key} "
                             f"missing={sorted(set(FORECAST_FIELDS)-returned)}")
        records.append(dict(row, **{TARGET_PRESENT: int("con_targ_price" in row),
                                    FORECAST_PRESENT: int(bool(returned))}))
    frame = pd.DataFrame(records).set_index(["order_book_id", "date"]).sort_index()
    return frame.astype({f: sdk.COMP_INDICATORS_DTYPES[f] for f in frame if f in sdk.COMP_INDICATORS_DTYPES})
