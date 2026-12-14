"""Read-only consensus proofs; never sum overlapping request row counts."""
from datetime import date

from ricequant_integration.consensus_ingestion import consensus_prefix, consensus_work_prefix, continuous_end
from ricequant_integration.consensus_sources import INDICATOR, select_report_ranges, END_BOUNDARY_POLICY
from ricequant_integration.state import StateStore


def consensus_coverage(storage,dataset,lower,upper,instruments=(),axis="rice_create_tm",report_ranges=(0,3)):
    state = StateStore(storage,"readonly")
    scope = tuple(sorted(set(instruments)))
    result = []
    for range_ in ([None] if dataset == INDICATOR else select_report_ranges(report_ranges)):
        axis_ = axis if dataset == INDICATOR else "trading_date"
        prefix = consensus_prefix(dataset,axis_,range_,scope)
        records = state.coverage_records(dataset,prefix)
        intervals = []
        completed = []
        unverified = []
        for record in records:
            c = record["cursor"]
            if record["status"] != "complete" or not c.get("range_start"):
                continue
            lo,hi = date.fromisoformat(c["range_start"]),date.fromisoformat(c["range_end"])
            if lo <= upper and hi >= lower:
                verified = dataset != INDICATOR or axis_ != "rice_create_tm" or c.get("end_boundary_policy")==END_BOUNDARY_POLICY
                if verified:
                    intervals.append((lo,hi))
                else:
                    unverified.append(str(hi))
                completed.append({"range_start":str(lo),"range_end":str(hi),
                    "response_rows_for_full_slice":record["row_count"],"statistics_for_full_slice":c.get("statistics",{}),
                    "end_boundary_verified":verified,"boundary_repair":c.get("boundary_repair"),
                    "statistics_scope":c.get("original_statistics_scope","original_response")})
        pending = [{"range_start":r["cursor"].get("range_start"),"range_end":r["cursor"].get("range_end"),
                    "downloaded":r["cursor"].get("downloaded"),"last_id":r["cursor"].get("last_id")}
                   for r in state.coverage_records(dataset,consensus_work_prefix(dataset,axis_,range_,scope)) if r["status"] == "partial"]
        boundary = continuous_end(intervals,lower)
        result.append({"dataset":dataset,"date_axis":axis_,"report_range":range_,"scope":list(scope) or "all_A_shares",
            "requested_start":str(lower),"requested_end":str(upper),
            "continuous_completed_end":str(min(upper,boundary)) if boundary>=lower else None,
            "completed_slices":completed,"unfinished_work":pending,
            "legacy_unverified_end_days":unverified,
            "row_count_note":"Overlapping slices are not summed. Original response statistics retain their original scope; repaired legacy counts exclude supplemental end-day rows (see boundary_repair)."})
    return result
