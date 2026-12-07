"""Render the Tushare-only cumulative stock distribution factor."""

from datetime import date
import json
from pathlib import Path

from tushare_integration.db_engine import ClickhouseEngine


ROOT = Path(__file__).parent
COVERAGE_PATH = ROOT / "schema/dws/v2_share_action_coverage.json"
JOIN = """ASOF LEFT JOIN v2_share_action_states share_action
    ON price.instrument_id = share_action.instrument_id
   AND price.available_trade_date >= share_action.available_trade_date"""


def load_coverage(path: Path) -> dict[str, tuple[date, date, str]]:
    entries = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(entries, list):
        raise ValueError("V2 share action coverage must be a JSON array")
    coverage = {}
    for entry in entries:
        instrument = entry["instrument_id"].strip()
        baseline = date.fromisoformat(entry["baseline_date"])
        end = date.fromisoformat(entry["covered_through"])
        evidence = entry["evidence"].strip()
        if not instrument.startswith("stock:") or instrument in coverage or not evidence:
            raise ValueError(f"Invalid or duplicate V2 share action coverage for {instrument!r}")
        if not date(1900, 1, 1) <= baseline <= end < date(2299, 12, 31):
            raise ValueError(f"Invalid V2 share action coverage dates for {instrument}")
        coverage[instrument] = baseline, end, evidence
    return coverage


COVERAGE = load_coverage(COVERAGE_PATH)


def render_ctes(db: str, instrument_ids: list[str] | None = None) -> str:
    instruments = COVERAGE.keys() if instrument_ids is None else COVERAGE.keys() & set(instrument_ids)
    if not instruments:
        return ""
    quote = ClickhouseEngine.quote_string
    rows = []
    for instrument in sorted(instruments):
        baseline, end, evidence = COVERAGE[instrument]
        values = ", ".join(map(quote, (instrument, baseline.isoformat(), end.isoformat(), evidence)))
        rows.append(f"({values})")
    return (
        (ROOT / "sql/v2_share_action_states.sql").read_text(encoding="utf-8").strip()
        .replace("{db}", db)
        .replace("{coverage_rows}", ",\n        ".join(rows))
    )
