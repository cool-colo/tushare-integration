import json
import os
from pathlib import Path
import subprocess
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from ricequant_integration.commands import main
from ricequant_integration.consensus_coverage import consensus_coverage
from ricequant_integration.consensus_sources import INDICATOR, COMP
from ricequant_integration.consensus_storage import ConsensusStorage
from ricequant_integration.settings import DatabaseSettings, RiceQuantSettings
from ricequant_integration.specs import DATASET_SPECS
from tests.test_ricequant_consensus import State, DAY, IDS

ROOT=Path(__file__).resolve().parents[1]


def executable(tmp_path,name,body):
    p=tmp_path/name;p.write_text("#!/usr/bin/env bash\n"+body);p.chmod(0o755);return str(p)


@pytest.mark.parametrize("pause",[False,True])
def test_backfill_default_image_dates_selection_and_pause(tmp_path,pause):
    runner=executable(tmp_path,"ingest","echo INGEST image=$RICEQUANT_IMAGE \"$@\"\n"+("exit 75\n" if pause else ""))
    dwd=executable(tmp_path,"dwd","echo DWD \"$@\"\n")
    env={**os.environ,"RICEQUANT_RUNNER":runner,"RICEQUANT_DWD_RUNNER":dwd}
    env.pop("RICEQUANT_IMAGE",None)
    result=subprocess.run([str(ROOT/"scripts/run_ricequant_consensus_backfill.sh"),"--end","2026-12-10"],env=env,text=True,capture_output=True)
    assert result.returncode==(75 if pause else 0)
    assert "tushare-integration:ricequant-consensus-fix" in result.stdout and "--start 2015-01-01" in result.stdout
    assert "--dataset stock_consensus_indicator" in result.stdout and "--dataset stock_consensus_comp_indicators" in result.stdout
    assert ("DWD --table" in result.stdout)==(not pause)


def test_helper_requires_end_and_supports_single_dataset(tmp_path):
    script=str(ROOT/"scripts/run_ricequant_consensus_backfill.sh")
    assert subprocess.run([script],capture_output=True).returncode==2
    env={**os.environ,"RICEQUANT_RUNNER":executable(tmp_path,"ingest","echo INGEST \"$@\"\n"),"RICEQUANT_DWD_RUNNER":executable(tmp_path,"dwd","echo DWD \"$@\"\n")}
    result=subprocess.run([script,"--end","2026-12-10","--dataset",INDICATOR,"--instrument",IDS[0],"--consensus-date-rule","rpt_dt"],env=env,text=True,capture_output=True)
    assert result.returncode==0 and "--consensus-date-rule rpt_dt" in result.stdout
    assert "--table dwd_ricequant_stock_consensus_indicator" in result.stdout
    assert "stock_consensus_comp_indicators" not in result.stdout


@pytest.mark.parametrize("enabled",["0","1"])
def test_dwd_gate_default_and_explicit_selection(tmp_path,enabled):
    config=tmp_path/"config.yaml";config.write_text("database: {}\n")
    env={**os.environ,"TUSHARE_CONFIG_FILE":str(config),"RICEQUANT_DWD_LOCK_FILE":str(tmp_path/"lock"),"USE_SUDO":"0",
         "DOCKER_BIN":executable(tmp_path,"docker","echo MOCK_DOCKER \"$@\"\n"),"RICEQUANT_INCLUDE_CONSENSUS":enabled}
    script=str(ROOT/"scripts/run_ricequant_dwd.sh")
    result=subprocess.run([script],env=env,text=True,capture_output=True)
    assert result.returncode==0 and ("table=dwd_ricequant_stock_consensus_indicator" in result.stdout)==(enabled=="1")
    result=subprocess.run([script,"--table","dwd_ricequant_stock_consensus_indicator"],env=env,text=True,capture_output=True)
    assert result.returncode==0 and "table=dwd_ricequant_stock_consensus_indicator" in result.stdout


def test_consensus_quota_exit_does_not_change_old_datasets(monkeypatch):
    import ricequant_integration.commands as commands
    settings=RiceQuantSettings(DatabaseSettings("localhost"),"token")
    monkeypatch.setattr(commands.RiceQuantSettings,"load",lambda *a,**k:settings)
    monkeypatch.setattr(commands,"runner_lock",lambda *a:__import__("contextlib").nullcontext())
    runner=Mock();runner.run.return_value=SimpleNamespace(status="quota_paused",run_id="test",message="quota")
    monkeypatch.setattr(commands,"RiceQuantRunner",lambda *a:runner)
    assert main(["incremental","--dataset",INDICATOR])==75
    assert main(["incremental","--dataset","stock_daily"])==0
    assert main(["incremental", "--dataset", COMP, "--end", str(DAY), "--resume-consensus-refresh"]) == 75
    assert runner.run.call_args.kwargs["end"] == DAY
    assert runner.run.call_args.kwargs["resume_consensus_refresh"] is True


def test_readonly_coverage_separates_axes_ranges_and_overlaps(monkeypatch):
    import ricequant_integration.consensus_coverage as module
    from ricequant_integration.consensus_ingestion import consensus_prefix
    state=State()
    spec=DATASET_SPECS[COMP]
    prefix=consensus_prefix(COMP,"trading_date",0,tuple(IDS))
    state.coverage_event(spec,prefix+"one","complete",range_start=str(DAY),range_end=str(DAY),row_count=2,
        cursor={"range_start":str(DAY),"range_end":str(DAY),"statistics":{"rows":2}})
    monkeypatch.setattr(module,"StateStore",lambda *a:state)
    data=consensus_coverage(None,COMP,DAY,DAY,IDS)
    assert data[0]["continuous_completed_end"]==str(DAY) and len(data[0]["completed_slices"])==1
    assert data[1]["continuous_completed_end"] is None
    assert consensus_coverage(None,INDICATOR,DAY,DAY,IDS,axis="rpt_dt")[0]["completed_slices"]==[]


def test_storage_sql_keeps_returned_key_semantics():
    from ricequant_integration.storage import PublishResult
    client=Mock();client.query.return_value.result_rows=[(201501,),(201502,)]
    storage=SimpleNamespace(client=client,db="`isolated`",_validate_non_null=Mock(),_validate_unique=Mock(),
        publish_partition_stage=Mock(return_value=PublishResult(5,"hash")))
    ConsensusStorage(storage).publish(DATASET_SPECS[INDICATOR],"stage")
    sql="\n".join(c.args[0] for c in client.command.call_args_list)
    assert "LEFT ANTI JOIN" in sql and "report_key" in sql
    assert "BETWEEN" not in sql and "INSERT INTO `isolated`.`ricequant_stock_consensus_indicator`" not in sql
    assert storage.publish_partition_stage.call_count==2


def test_shell_syntax_and_verifier_guard():
    for name in ("run_ricequant_consensus_backfill.sh","run_ricequant_consensus_boundary_repair.sh","run_ricequant_incremental.sh","run_ricequant_dwd.sh"):
        assert subprocess.run(["bash","-n",str(ROOT/"scripts"/name)],capture_output=True).returncode==0
    from scripts.verify_ricequant_consensus import main as verify
    previous=os.environ.pop("RICEQUANT_ISOLATED_VERIFY",None)
    try:
        with pytest.raises(SystemExit,match="disposable"):verify()
    finally:
        if previous is not None:os.environ["RICEQUANT_ISOLATED_VERIFY"]=previous


def test_boundary_helper_only_repairs_completed_windows(tmp_path):
    runner=executable(tmp_path,"ingest","echo INGEST \"$@\"\n")
    env={**os.environ,"RICEQUANT_RUNNER":runner}
    script=str(ROOT/"scripts/run_ricequant_consensus_boundary_repair.sh")
    assert subprocess.run([script],env=env,capture_output=True).returncode==2
    result=subprocess.run([script,"--end","2020-08-31"],env=env,text=True,capture_output=True)
    assert result.returncode==0
    assert "repair-consensus-boundaries --dataset stock_consensus_indicator --start 2015-01-01 --end 2020-08-31" in result.stdout
    assert "DWD" not in result.stdout
