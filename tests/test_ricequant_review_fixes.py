"""Report ordering, market scope and daily DWD/tick phase regression."""
from datetime import timedelta
import os
from pathlib import Path
import subprocess
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest

from ricequant_integration.consensus_boundary_repair import repair_completed_boundaries
from ricequant_integration.consensus_sources import INDICATOR, COMP
from ricequant_integration.consensus_storage import ConsensusStorage
from ricequant_integration.quota import QuotaPaused
from ricequant_integration.specs import DATASET_SPECS
from ricequant_integration.storage import PublishResult
from tests.test_ricequant_consensus import runner, raw, sync, DAY, IDS
from tests.test_ricequant_consensus_repair import legacy_proofs


ROOT=Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("axis",["rice_create_tm","rpt_dt"])
def test_older_report_replay_cannot_regress_current_values_and_equal_time_can_correct(runner,axis):
    newer=DAY+timedelta(days=1)
    runner.consensus_today=newer
    receipt=pd.Timestamp(newer)+pd.Timedelta(hours=23)
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:raw(d,ids,days=[DAY],rice_create_tm=receipt,net_profit_t=9.9)
    bounds=(newer,newer) if axis=="rice_create_tm" else (DAY,DAY)
    sync(runner,start=bounds[0],end=bounds[1],datasets=(INDICATOR,),axis=axis)
    before=runner.storage.final[INDICATOR].copy()
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:raw(d,ids,days=[DAY],net_profit_t=1.25)
    sync(runner,datasets=(INDICATOR,),axis=axis)
    pd.testing.assert_frame_equal(before,runner.storage.final[INDICATOR])
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:raw(d,ids,days=[DAY],rice_create_tm=receipt,net_profit_t=None)
    sync(runner,start=bounds[0],end=bounds[1],datasets=(INDICATOR,),axis=axis)
    assert runner.storage.final[INDICATOR].net_profit_t.isna().all()


@pytest.mark.parametrize("old_missing",[False,True])
def test_missing_report_receipt_never_displaces_existing_record(runner,old_missing):
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:raw(d,ids,rice_create_tm=None if old_missing else pd.Timestamp(DAY),net_profit_t=9.9)
    sync(runner,datasets=(INDICATOR,),axis="rpt_dt")
    before=runner.storage.final[INDICATOR].copy()
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:raw(d,ids,rice_create_tm=None,net_profit_t=1.25)
    sync(runner,datasets=(INDICATOR,),axis="rpt_dt")
    pd.testing.assert_frame_equal(before,runner.storage.final[INDICATOR])


def test_known_receipt_replaces_existing_unknown_receipt(runner):
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:raw(d,ids,rice_create_tm=None,net_profit_t=9.9)
    sync(runner,datasets=(INDICATOR,),axis="rpt_dt")
    runner.client.consensus_data.side_effect=lambda d,ids,*a,**kw:raw(d,ids,net_profit_t=1.25)
    sync(runner,datasets=(INDICATOR,),axis="rpt_dt")
    assert runner.storage.final[INDICATOR].net_profit_t.eq(1.25).all()


@pytest.mark.parametrize("equal",[False,True])
def test_report_storage_sql_uses_explicit_receipt_order(equal):
    client=Mock()
    client.query.return_value.result_rows=[(201501,)]
    storage=SimpleNamespace(client=client,db="`isolated`",_validate_non_null=Mock(),_validate_unique=Mock(),
        publish_partition_stage=Mock(return_value=PublishResult(2,"hash")))
    ConsensusStorage(storage).publish(DATASET_SPECS[INDICATOR],"stage",preserve_newer_source=True,allow_equal_source=equal)
    sql="\n".join(c.args[0] for c in client.command.call_args_list)
    op=">=" if equal else ">"
    assert "src.rice_create_tm > old.rice_create_tm" in sql
    assert "src.rice_create_tm = old.rice_create_tm" in sql
    assert f"src.create_tm {op} old.create_tm" in sql
    assert "isNotNull(src.create_tm) AND isNotNull(old.create_tm)" in sql
    assert "isNotNull(src.rice_create_tm) AND" in sql


def test_equal_receipt_policy_is_not_applied_to_aggregate_consensus():
    with pytest.raises(ValueError,match="report publication"):
        ConsensusStorage(SimpleNamespace(client=Mock(),db="`isolated`")).publish(
            DATASET_SPECS[COMP],"stage",preserve_newer_source=True,allow_equal_source=True)


def test_review_verifier_requires_explicit_isolated_switch(monkeypatch):
    monkeypatch.delenv("RICEQUANT_REVIEW_VERIFY_ISOLATED",raising=False)
    from scripts.verify_ricequant_review_fixes import main
    with pytest.raises(SystemExit,match="127.0.0.1:18123"):
        main()


def test_default_universe_excludes_bjse_b_shares_and_non_cs_catalog_rows(runner):
    extras=["430001.XBSE","200001.XSHE","900901.XSHG","000300.XSHG"]
    runner.client.matrix_instruments.return_value=pd.DataFrame({"order_book_id":[*IDS,*extras],
        "type":["CS","CS","CS","CS","CS","INDX"]})
    sync(runner,datasets=(INDICATOR,))
    assert set(runner.storage.final[INDICATOR].order_book_id)==set(IDS)
    assert all(set(call.args[1]).issubset(IDS) for call in runner.client.consensus_data.call_args_list)


@pytest.mark.parametrize("identifier",["430001.XBSE","200001.XSHE","900901.XSHG","000300.XSHG","000002.XSHE"])
def test_explicit_scope_must_be_in_shsz_ordinary_share_catalog(runner,identifier):
    runner.requested_order_book_ids=(identifier,)
    with pytest.raises(ValueError,match="Shanghai/Shenzhen"):
        sync(runner,datasets=(INDICATOR,))
    runner.client.consensus_data.assert_not_called()
    assert not runner.storage.stages and not runner.storage.final


def test_valid_explicit_scope_is_catalog_checked_and_cached(runner):
    runner.requested_order_book_ids=(IDS[0],)
    sync(runner)
    assert runner.client.matrix_instruments.call_count==1
    assert set(runner.storage.final[INDICATOR].order_book_id)=={IDS[0]}
    assert set(runner.storage.final[COMP].order_book_id)=={IDS[0]}


def test_legacy_invalid_partial_universe_preserves_checkpoint_and_stage(runner):
    original=runner.client.consensus_data.side_effect
    runner.client.consensus_data.side_effect=[raw(INDICATOR,[IDS[0]]),QuotaPaused("pause")]
    with pytest.raises(QuotaPaused):
        sync(runner,datasets=(INDICATOR,))
    manifest=next(e for (d,k),e in runner.state.events.items() if d==INDICATOR and k.startswith("consensus_universe:"))
    manifest["cursor"]["instruments"]=sorted([*IDS,"430001.XBSE"])
    before={k:f.copy() for k,f in runner.storage.stages.items()}
    runner.client.consensus_data.side_effect=original
    calls=runner.client.consensus_data.call_count
    with pytest.raises(ValueError,match="saved universe"):
        sync(runner,datasets=(INDICATOR,))
    assert runner.client.consensus_data.call_count==calls and not runner.storage.final
    assert runner.storage.stages.keys()==before.keys()
    for k in before:
        pd.testing.assert_frame_equal(before[k],runner.storage.stages[k])


def test_completed_boundary_repair_rejects_invalid_legacy_manifest_without_refetch(runner):
    sync(runner,datasets=(INDICATOR,))
    key,proof=legacy_proofs(runner)
    manifest=runner.state.events[(INDICATOR,proof["cursor"]["universe_key"])]
    manifest["cursor"]["instruments"]=sorted([*IDS,"430001.XBSE"])
    before=runner.storage.final[INDICATOR].copy()
    calls=runner.client.consensus_data.call_count
    with pytest.raises(ValueError,match="saved universe"):
        repair_completed_boundaries(runner,DAY,DAY)
    assert runner.client.consensus_data.call_count==calls
    pd.testing.assert_frame_equal(before,runner.storage.final[INDICATOR])


@pytest.mark.parametrize("core_status,dwd_status,tick_status,include_tick",[
    (0,0,75,"1"),(0,0,1,"1"),(0,0,0,"1"),(0,0,0,"0"),(75,0,0,"1"),(1,0,0,"1"),(0,1,0,"1"),
])
def test_daily_non_tick_dwd_tick_phase_order_and_failure_gates(tmp_path,core_status,dwd_status,tick_status,include_tick):
    scripts=tmp_path/"scripts"
    scripts.mkdir()
    trace=tmp_path/"trace"
    runner_script=scripts/"run_ricequant_jobs.sh"
    runner_script.write_text("#!/usr/bin/env bash\n"
        "if [[ \"$*\" == 'incremental --dataset tick' ]]; then\n"
        "  echo tick >>\"$PHASE_TRACE\"\n  exit \"$TICK_STATUS\"\nfi\n"
        "echo \"core $*\" >>\"$PHASE_TRACE\"\nexit \"$CORE_STATUS\"\n")
    runner_script.chmod(0o755)
    dwd=scripts/"run_ricequant_dwd.sh"
    dwd.write_text("#!/usr/bin/env bash\necho dwd >>\"$PHASE_TRACE\"\nexit \"$DWD_STATUS\"\n")
    dwd.chmod(0o755)
    env={**os.environ,"PROJECT_DIR":str(tmp_path),"RICEQUANT_INCLUDE_TICK":include_tick,"RICEQUANT_INCLUDE_CONSENSUS":"1",
        "RICEQUANT_INCLUDE_STOCK_FACTOR_DAILY":"0","RICEQUANT_DWD_RUNNER":str(dwd),"PHASE_TRACE":str(trace),
        "CORE_STATUS":str(core_status),"DWD_STATUS":str(dwd_status),"TICK_STATUS":str(tick_status)}
    result=subprocess.run([str(ROOT/"scripts/run_ricequant_incremental.sh")],env=env,capture_output=True,text=True)
    lines=trace.read_text().splitlines()
    assert lines[0].startswith("core incremental ") and "--dataset stock_consensus_indicator" in lines[0]
    assert "--dataset tick" not in lines[0]
    expected=[lines[0]]
    if core_status==0:
        expected.append("dwd")
        if dwd_status==0 and include_tick=="1":
            expected.append("tick")
    assert lines==expected
    assert result.returncode==(core_status or dwd_status or (tick_status if include_tick=="1" else 0))
