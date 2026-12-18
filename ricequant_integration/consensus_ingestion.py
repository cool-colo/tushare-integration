"""Independent date-axis/stock-scope/range proofs and persistent month work."""
from __future__ import annotations

from datetime import date, timedelta
import hashlib
import json
import logging
from time import monotonic
import uuid

from ricequant_integration.consensus_sources import CONSENSUS_SOURCES, INDICATOR, COMP, DATE_RULES, select_report_ranges, END_BOUNDARY_POLICY
from ricequant_integration.consensus_boundary_repair import repair_completed_boundaries, repair_partial_stage_boundary
from ricequant_integration.consensus_storage import ConsensusStorage
from ricequant_integration.consensus_transform import consensus_frame, value_statistics
from ricequant_integration.consensus_universe import resolve_universe, validate_saved_universe
from ricequant_integration.planner import month_slices
from ricequant_integration.specs import DATASET_SPECS

LOGGER = logging.getLogger(__name__)


def consensus_prefix(dataset, axis, report_range, scope):
    contract = CONSENSUS_SOURCES[dataset]
    scope_digest = hashlib.sha256(json.dumps(list(scope)).encode()).hexdigest()[:20]
    return f"consensus:{axis}:{report_range}:{scope_digest}:{contract.contract_hash(axis, report_range)[:20]}:"


def consensus_work_prefix(dataset,axis,report_range,scope):
    # Work identity is stable across contract changes, so old partial stages are
    # discovered and explicitly rejected rather than silently abandoned.
    return "work:" + consensus_prefix(dataset,axis,report_range,scope).rsplit(":",2)[0] + ":"


def continuous_end(ranges, history):
    end = history - timedelta(days=1)
    for lower, upper in sorted(ranges):
        if lower > end + timedelta(days=1):
            break
        end = max(end, upper)
    return end


def proof_ranges(state, dataset, prefix):
    return {k: v for k, v in state.completed_slice_ranges(dataset).items() if k.startswith(prefix)}


def sync_consensus_source(runner, dataset, mode, start, end, axis, report_range, request_id, universe_cache):
    contract, spec = CONSENSUS_SOURCES[dataset], DATASET_SPECS[dataset]
    scope = runner.requested_order_book_ids
    prefix = consensus_prefix(dataset, axis, report_range, scope)
    history = date.fromisoformat(runner.settings.consensus_start_date)
    upper = min(end or runner.consensus_today, runner.consensus_today)
    cs = ConsensusStorage(runner.storage)
    cs.check_schema(dataset)
    if scope:
        resolve_universe(runner, dataset, universe_cache)
    if dataset == INDICATOR and axis == "rice_create_tm":
        repair_completed_boundaries(runner,start or history,upper,universe_cache=universe_cache)
    proofs = proof_ranges(runner.state, dataset, prefix)
    lower = start or (history if mode != "incremental" else max(history,
        continuous_end(proofs.values(), history) - timedelta(days=6)))
    if lower > upper:
        raise ValueError("consensus start is after ready end")
    planned = {s.start.strftime("%Y%m"): (s.start,s.end) for s in month_slices(lower,upper)}
    # A failed refresh may be older than the new overlap. Always finish it first.
    work_prefix = consensus_work_prefix(dataset,axis,report_range,scope)
    for work in runner.state.coverage_records(dataset, work_prefix):
        if work["status"] == "partial":
            saved = work["cursor"]
            saved_lower, saved_upper = date.fromisoformat(saved["range_start"]), date.fromisoformat(saved["range_end"])
            planned.setdefault(saved_lower.strftime("%Y%m"), (saved_lower,saved_upper))
    started = monotonic()
    LOGGER.info("dataset_started dataset=%s mode=%s axis=%s report_range=%s range=%s..%s months=%d", dataset, mode, axis, report_range, lower, upper, len(planned))
    for position,(month,desired) in enumerate(sorted(planned.items()),1):
        key = work_prefix + month
        proof_key = prefix + f"{desired[0]}:{desired[1]}"
        proof = runner.state.latest(dataset, proof_key)
        unfinished = runner.state.latest(dataset,key)
        if proof and proof.status == "complete" and (mode == "bootstrap" or proof.cursor.get("request_id") == request_id) and not (unfinished and unfinished.status == "partial"):
            runner.storage.discard_partition_stage(spec,hashlib.sha256(key.encode()).hexdigest())
            continue
        while True:
            latest = runner.state.latest(dataset,key)
            cursor = latest.cursor.copy() if latest and latest.status == "partial" else None
            suffix = hashlib.sha256(key.encode()).hexdigest()
            stage, existed = runner.storage.prepare_partition_stage(spec,suffix)
            cs.prepare_stage(spec, stage)
            if cursor:
                lo,hi = date.fromisoformat(cursor["range_start"]),date.fromisoformat(cursor["range_end"])
                if cursor.get("contract_hash") != contract.contract_hash(axis,report_range):
                    raise ValueError("consensus contract changed; migrate stage before resuming")
                manifest = runner.state.latest(dataset, cursor["universe_key"])
                if not manifest or manifest.status != "manifest":
                    raise ValueError("consensus saved universe is missing")
                ids = validate_saved_universe(manifest.cursor["instruments"], scope)
                if not existed:
                    cursor.update(last_id="", downloaded=False)
                LOGGER.info("consensus_month_resumed dataset=%s axis=%s report_range=%s range=%s..%s last_id=%s downloaded=%s", dataset,axis,report_range,lo,hi,cursor["last_id"],cursor["downloaded"])
            else:
                lo,hi = desired
                if existed:
                    runner.storage.discard_partition_stage(spec,suffix)
                    stage,_ = runner.storage.prepare_partition_stage(spec,suffix)
                    cs.prepare_stage(spec, stage)
                ids = resolve_universe(runner, dataset, universe_cache)
                universe_key = "consensus_universe:" + uuid.uuid4().hex
                runner.state.coverage_event(spec,universe_key,"manifest",cursor={"instruments":ids})
                cursor = {"range_start":str(lo),"range_end":str(hi),"contract_hash":contract.contract_hash(axis,report_range),
                    "request_id":request_id,"universe_key":universe_key,"last_id":"","downloaded":False,
                    "date_axis":axis,"report_range":report_range,"scope":list(scope),"end_boundary_policy":END_BOUNDARY_POLICY}
            def checkpoint():
                runner.state.coverage_event(spec,key,"partial",range_start=str(lo),range_end=str(hi),cursor=cursor.copy())
            checkpoint()
            if dataset == INDICATOR and axis == "rice_create_tm":
                repair_partial_stage_boundary(runner,cs,spec,stage,ids,cursor,checkpoint)
            pending = [] if cursor["downloaded"] else [v for v in ids if v > cursor["last_id"]]
            batches = list(runner._batches(pending,runner.settings.consensus_batch_size))
            for batch_position,batch in enumerate(batches,1):
                raw,consumed = runner._fetch(dataset,f"{axis}:{report_range}:{lo}:{hi}:{batch[0]}-{batch[-1]}",
                    lambda batch=batch: runner.client.consensus_data(dataset,batch,lo,hi,date_rule=axis,report_range=report_range))
                frame = consensus_frame(dataset,raw,runner.run_id,batch,lo,hi,axis=axis,report_range=report_range)
                cs.replace_batch(spec,stage,batch,frame)
                cursor["last_id"] = batch[-1]
                checkpoint()
                LOGGER.info("consensus_month_progress dataset=%s axis=%s report_range=%s month=%d/%d batch=%d/%d range=%s..%s rows=%d quota_bytes=%d elapsed_seconds=%.1f", dataset,axis,report_range,position,len(planned),batch_position,len(batches),lo,hi,len(frame),consumed,monotonic()-started)
            cursor["downloaded"] = True
            checkpoint()
            frame = cs.stage_frame(stage)
            if not frame.empty:
                # This may include a report date earlier than the requested ingestion date.
                actual_start = min(frame[contract.date_column].map(lambda v: date.fromisoformat(str(v)[:10])))
                runner._sync_calendar(actual_start,runner.consensus_today+timedelta(days=14))
            numeric = [c.name for c in contract.columns if "Float64" in c.sql_type and c.name in contract.fields(report_range)]
            statistics = value_statistics(frame,numeric)
            publications = cs.publish(spec,stage,preserve_newer_source=dataset==INDICATOR,
                                      allow_equal_source=dataset==INDICATOR)
            cursor.update(statistics=statistics,publications=publications,request_id=request_id)
            finished_key = prefix + f"{lo}:{hi}"
            # Both writes follow all partition replacements. Lost acknowledgements retry stage.
            runner.state.coverage_event(spec,finished_key,"complete",range_start=str(lo),range_end=str(hi),cursor=cursor.copy(),row_count=len(frame))
            runner.state.coverage_event(spec,key,"complete",range_start=str(lo),range_end=str(hi),cursor=cursor.copy(),row_count=len(frame))
            runner.storage.discard_partition_stage(spec,suffix)
            LOGGER.info("consensus_month_complete dataset=%s axis=%s report_range=%s range=%s..%s statistics=%s partitions=%d",dataset,axis,report_range,lo,hi,statistics,len(publications))
            if (lo,hi) == desired:
                break
    LOGGER.info("dataset_complete dataset=%s axis=%s report_range=%s range=%s..%s elapsed_seconds=%.1f",dataset,axis,report_range,lower,upper,monotonic()-started)


def sync_consensus_bundle(runner,datasets,mode,start,end,date_rule=None,report_ranges=None,*,resume_auto_end=False):
    if not datasets:
        return
    axis = date_rule or "rice_create_tm"
    if axis not in DATE_RULES or (mode == "incremental" and axis != "rice_create_tm"):
        raise ValueError("consensus incremental requires rice_create_tm")
    ranges = select_report_ranges(report_ranges if report_ranges is not None else runner.settings.consensus_report_ranges)
    selections = [(d,axis,None) if d == INDICATOR else (d,"trading_date",r) for d in datasets for r in ([None] if d == INDICATOR else ranges)]
    desired_end = min(end or runner.consensus_today,runner.consensus_today)
    if end and end > desired_end:
        LOGGER.info("consensus_ready_end_clipped requested_end=%s ready_end=%s",end,desired_end)
    if (start or date.fromisoformat(runner.settings.consensus_start_date)) > desired_end:
        raise ValueError("consensus start is after ready end")
    owner = DATASET_SPECS[datasets[0]]
    request_prefix = "consensus_request:"
    contracts = [CONSENSUS_SOURCES[d].contract_hash(a,r) for d,a,r in selections]

    def request_key(request_end):
        signature = json.dumps([selections, mode, str(start), str(request_end), runner.requested_order_book_ids, contracts])
        return request_prefix + hashlib.sha256(signature.encode()).hexdigest()

    key = request_key(None if resume_auto_end else end)
    latest = runner.state.latest(owner.name,key)
    cursor = latest.cursor.copy() if latest and latest.status == "partial" else {
        "request_id":uuid.uuid4().hex,"data_through":str(desired_end),"completed":[],"phase":mode}
    if resume_auto_end and latest is None:
        pending = []
        for record in runner.state.coverage_records(owner.name, request_prefix):
            if record["status"] == "partial":
                saved = record["cursor"]
                saved_cutoff = date.fromisoformat(saved["data_through"])
                if saved_cutoff <= desired_end and record["slice_key"] == request_key(saved_cutoff):
                    pending.append(saved)
        if pending:
            cursor = min(pending, key=lambda saved: saved["data_through"]).copy()
    if resume_auto_end and date.fromisoformat(cursor["data_through"]) > desired_end:
        raise ValueError(f"Pending consensus refresh cutoff {cursor['data_through']} exceeds requested cutoff {desired_end}")
    universe_cache = []
    while True:
        runner.state.coverage_event(owner,key,"partial",cursor=cursor.copy())
        cutoff = date.fromisoformat(cursor["data_through"])
        for dataset,axis_,range_ in selections:
            selection = f"{dataset}:{axis_}:{range_}"
            if selection in cursor["completed"]:
                continue
            phase_start = start
            if cursor["phase"] == "incremental" and mode != "incremental":
                history = start or date.fromisoformat(runner.settings.consensus_start_date)
                prefix = consensus_prefix(dataset,axis_,range_,runner.requested_order_book_ids)
                phase_start = max(history,continuous_end(proof_ranges(runner.state,dataset,prefix).values(),history)-timedelta(days=6))
            sync_consensus_source(runner,dataset,cursor["phase"],phase_start,
                cutoff,axis_,range_,cursor["request_id"],universe_cache)
            cursor["completed"] = [*cursor["completed"],selection]
            runner.state.coverage_event(owner,key,"partial",cursor=cursor.copy())
        if cutoff < desired_end:
            cursor.update(data_through=str(desired_end),completed=[],phase="incremental",request_id=uuid.uuid4().hex)
            continue
        runner.state.coverage_event(owner,key,"complete",cursor=cursor.copy())
        break
