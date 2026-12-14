"""Repair only omitted inclusive end days; keep legacy requests and checkpoints."""
from datetime import date, timedelta
import hashlib
import logging

from ricequant_integration.consensus_sources import INDICATOR, CONSENSUS_SOURCES, END_BOUNDARY_POLICY
from ricequant_integration.consensus_storage import ConsensusStorage
from ricequant_integration.consensus_transform import consensus_frame, value_statistics
from ricequant_integration.consensus_universe import resolve_universe, validate_saved_universe
from ricequant_integration.specs import DATASET_SPECS

LOGGER = logging.getLogger(__name__)


def repair_completed_boundaries(runner,lower,upper,*,universe_cache=None):
    from ricequant_integration.consensus_ingestion import consensus_prefix
    spec = DATASET_SPECS[INDICATOR]
    if runner.requested_order_book_ids:
        resolve_universe(runner, INDICATOR, universe_cache if universe_cache is not None else [])
    prefix = consensus_prefix(INDICATOR,"rice_create_tm",None,runner.requested_order_book_ids)
    records = runner.state.coverage_records(INDICATOR,prefix)
    for proof in records:
        details = proof["cursor"].get("boundary_repair",{})
        if proof["cursor"].get("end_boundary_policy") == END_BOUNDARY_POLICY and details.get("work_key"):
            work = runner.state.latest(INDICATOR,details["work_key"])
            if work and work.status=="partial":
                day = details["day"]
                runner.state.coverage_event(spec,details["work_key"],"complete",range_start=day,range_end=day,
                    cursor={**work.cursor,"statistics":details["statistics"]},row_count=details["statistics"]["rows"])
                runner.storage.discard_partition_stage(spec,details["stage_suffix"])
    legacy = [r for r in records if r["status"]=="complete"
        and r["cursor"].get("end_boundary_policy") != END_BOUNDARY_POLICY
        and r["cursor"].get("range_end")
        and lower <= date.fromisoformat(r["cursor"]["range_end"]) <= upper]
    if not legacy:
        LOGGER.info("consensus_legacy_end_days_none range=%s..%s scope=%s",lower,upper,list(runner.requested_order_book_ids) or "all_A_shares")
        return
    cs = ConsensusStorage(runner.storage)
    cs.check_schema(INDICATOR)
    LOGGER.warning("consensus_legacy_end_days_pending dataset=%s intervals=%d range=%s..%s",INDICATOR,len(legacy),lower,upper)
    for position,proof in enumerate(sorted(legacy,key=lambda r:r["cursor"]["range_end"]),1):
        original = proof["cursor"]
        day = date.fromisoformat(original["range_end"])
        manifest = runner.state.latest(INDICATOR,original["universe_key"])
        if not manifest or manifest.status != "manifest":
            raise ValueError("consensus legacy boundary universe is missing")
        ids = validate_saved_universe(manifest.cursor["instruments"], runner.requested_order_book_ids)
        key = "consensus_boundary_repair:"+hashlib.sha256(proof["slice_key"].encode()).hexdigest()
        latest = runner.state.latest(INDICATOR,key)
        cursor = latest.cursor.copy() if latest and latest.status=="partial" else {
            "proof_key":proof["slice_key"],"range_start":str(day),"range_end":str(day),
            "last_id":"","downloaded":False,"universe_key":original["universe_key"],
            "scope":list(runner.requested_order_book_ids),"end_boundary_policy":END_BOUNDARY_POLICY}
        suffix = hashlib.sha256(key.encode()).hexdigest()
        stage,existed = runner.storage.prepare_partition_stage(spec,suffix)
        if not existed:
            cursor.update(last_id="",downloaded=False)
        def checkpoint():
            runner.state.coverage_event(spec,key,"partial",range_start=str(day),range_end=str(day),cursor=cursor.copy())
        checkpoint()
        pending = [] if cursor["downloaded"] else [i for i in ids if i>cursor["last_id"]]
        batches = list(runner._batches(pending,runner.settings.consensus_batch_size))
        for number,batch in enumerate(batches,1):
            raw,consumed = runner._fetch(INDICATOR,f"boundary_repair:{day}:{batch[0]}-{batch[-1]}",
                lambda batch=batch: runner.client.consensus_data(INDICATOR,batch,day,day,date_rule="rice_create_tm",report_range=None))
            frame = consensus_frame(INDICATOR,raw,runner.run_id,batch,day,day,report_range=None)
            cs.replace_batch(spec,stage,batch,frame)
            cursor["last_id"] = batch[-1]
            checkpoint()
            LOGGER.info("consensus_boundary_repair_progress interval=%d/%d day=%s batch=%d/%d rows=%d quota_bytes=%d",
                        position,len(legacy),day,number,len(batches),len(frame),consumed)
        cursor["downloaded"] = True
        checkpoint()
        frame = cs.stage_frame(stage)
        if not frame.empty:
            runner._sync_calendar(min(frame.report_date.map(lambda v:date.fromisoformat(str(v)[:10]))),runner.consensus_today+timedelta(days=14))
        publications = cs.publish(spec,stage,preserve_newer_source=True)
        numeric = [c.name for c in CONSENSUS_SOURCES[INDICATOR].columns if "Float64" in c.sql_type]
        statistics = value_statistics(frame,numeric)
        updated = {**original,"end_boundary_policy":END_BOUNDARY_POLICY,
                   "boundary_repair":{"day":str(day),"statistics":statistics,"publications":publications,"work_key":key,"stage_suffix":suffix},
                   "original_statistics_scope":"legacy_response_before_end_day_repair"}
        # The old full-window proof is repaired only after all end-day data is
        # published. Keep its request_id, so the interrupted backfill still skips it.
        runner.state.coverage_event(spec,proof["slice_key"],"complete",range_start=original["range_start"],
            range_end=original["range_end"],cursor=updated,row_count=proof["row_count"])
        runner.state.coverage_event(spec,key,"complete",range_start=str(day),range_end=str(day),cursor={**cursor,"statistics":statistics},row_count=len(frame))
        runner.storage.discard_partition_stage(spec,suffix)
        LOGGER.info("consensus_boundary_repair_complete interval=%d/%d day=%s response_rows=%d",position,len(legacy),day,len(frame))


def repair_partial_stage_boundary(runner,cs,spec,stage,ids,cursor,checkpoint):
    """Supplement only stocks already downloaded with the old end bound."""
    if cursor.get("end_boundary_policy") == END_BOUNDARY_POLICY:
        return
    day = date.fromisoformat(cursor["range_end"])
    processed = [i for i in ids if i<=cursor["last_id"] and i>cursor.get("end_repair_last_id","")]
    batches = list(runner._batches(processed,runner.settings.consensus_batch_size))
    for number,batch in enumerate(batches,1):
        raw,consumed = runner._fetch(INDICATOR,f"stage_boundary_repair:{day}:{batch[0]}-{batch[-1]}",
            lambda batch=batch: runner.client.consensus_data(INDICATOR,batch,day,day,date_rule="rice_create_tm",report_range=None))
        frame = consensus_frame(INDICATOR,raw,runner.run_id,batch,day,day,report_range=None)
        cs.merge_stage_keys(spec,stage,batch,frame)
        cursor["end_repair_last_id"] = batch[-1]
        checkpoint()
        LOGGER.info("consensus_stage_boundary_progress day=%s batch=%d/%d rows=%d quota_bytes=%d original_last_id=%s",day,number,len(batches),len(frame),consumed,cursor["last_id"])
    cursor["end_boundary_policy"] = END_BOUNDARY_POLICY
    checkpoint()
