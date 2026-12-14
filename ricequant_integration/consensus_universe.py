"""One Shanghai/Shenzhen ordinary A-share scope for new and resumed work."""
import pandas as pd


def is_shsz_a_share_id(identifier):
    return (isinstance(identifier, str) and identifier.endswith((".XSHG", ".XSHE"))
            and not identifier.startswith(("200", "900")))


def validate_saved_universe(ids, scope=()):
    if (not isinstance(ids, list) or not ids or ids != sorted(set(ids))
            or any(not is_shsz_a_share_id(v) for v in ids)
            or (scope and set(ids) != set(scope))):
        raise ValueError("consensus saved universe is not the requested Shanghai/Shenzhen A-share scope; "
                         "existing stage and checkpoints are preserved")
    return ids


def resolve_universe(runner, dataset, cache):
    if not cache:
        scope = runner.requested_order_book_ids
        if any(not is_shsz_a_share_id(v) for v in scope):
            raise ValueError("consensus requires Shanghai/Shenzhen A-share securities")
        raw, _ = runner._fetch(dataset, "all_instruments:CS:including_delisted", runner.client.matrix_instruments)
        if not isinstance(raw, pd.DataFrame) or raw.empty or "order_book_id" not in raw:
            raise ValueError("consensus missing Shanghai/Shenzhen A-share catalog")
        if "type" in raw:
            raw = raw.loc[raw.type.eq("CS")]
        eligible = {v for v in raw.order_book_id.dropna() if is_shsz_a_share_id(v)}
        if scope and not set(scope).issubset(eligible):
            raise ValueError("requested securities are not in the Shanghai/Shenzhen ordinary A-share catalog: "
                             f"{sorted(set(scope) - eligible)}")
        ids = sorted(scope or eligible)
        validate_saved_universe(ids, scope)
        cache.extend(ids)
    return list(cache)
