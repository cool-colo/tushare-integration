"""Read existing Airflow run state through the public REST API."""

from datetime import date, datetime
from hashlib import sha256
import json
import os
import sys
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen

from market_pipeline.catalog import SHANGHAI


class History:
    def __init__(self, api, dag_id, token):
        self.api = api.rstrip("/")
        self.dag_path = f"/api/v2/dags/{quote(dag_id, safe='')}/dagRuns"
        self.headers = {"Authorization": f"Bearer {token}"}

    @classmethod
    def from_environment(cls, dag_id):
        api = os.environ.get("MARKET_AIRFLOW_API_URL", "http://api-server:8080")
        username = os.environ.get("MARKET_AIRFLOW_USER", "market")
        with open(os.environ["MARKET_AIRFLOW_PASSWORDS"], encoding="utf-8") as stream:
            password = json.load(stream)[username]
        request = Request(
            f"{api.rstrip('/')}/auth/token",
            data=json.dumps({"username": username, "password": password}).encode(),
            headers={"Content-Type": "application/json"},
        )
        with urlopen(request, timeout=10) as response:
            return cls(api, dag_id, json.load(response)["access_token"])

    def get(self, path, missing_ok=False):
        request = Request(self.api + path, headers=self.headers)
        try:
            with urlopen(request, timeout=10) as response:
                return json.load(response)
        except HTTPError as error:
            if missing_ok and error.code == 404:
                return None
            raise

    def dag_run(self, run_id, missing_ok=False):
        return self.get(
            f"{self.dag_path}/{quote(run_id, safe='')}", missing_ok=missing_ok
        )

    def task_path(self, run_id, task_id):
        return f"{self.dag_path}/{quote(run_id, safe='')}/taskInstances/{quote(task_id, safe='')}"

    def state(self, run_id, task_id):
        result = self.get(self.task_path(run_id, task_id), missing_ok=True)
        return result["state"] if result else None

    def receipt(self, run_id, task_id):
        result = self.get(
            self.task_path(run_id, task_id)
            + "/xcomEntries/return_value?deserialize=true&stringify=false",
            missing_ok=True,
        )
        if result is None:
            return None
        value = result["value"]
        return json.loads(value) if isinstance(value, str) else value


def run_day(run):
    conf = run.get("conf") or {}
    if "batch_date" in conf:
        return date.fromisoformat(conf["batch_date"])
    return datetime.fromisoformat(run["logical_date"]).astimezone(SHANGHAI).date()


def append_worker(spec):
    if spec.pool == "market_sync":
        return f"append_sync_{spec.slots}"
    return f"append_{spec.pool}"


def append_run_id(original, task_id):
    return (
        "append__" + sha256(json.dumps((original, task_id)).encode()).hexdigest()[:32]
    )


def verify_append(history, specs, spec, run_id, day):
    run = history.dag_run(run_id)
    if (
        run["state"] not in {"success", "failed"}
        or (run.get("conf") or {}).get("mode", "daily") != "daily"
        or run_day(run) != day
    ):
        raise ValueError("batch_run_id 必须是同日期且已结束的日常批次")
    if history.state(run_id, spec.task_id) not in {None, "removed"}:
        raise ValueError("原批次已有该节点。重试或修复已有任务请清除原任务状态")

    upstream_runs = {}
    for upstream in spec.dependencies:
        if history.state(run_id, upstream) == "success":
            upstream_runs[upstream] = (run_id, upstream)
            continue
        prior_id = append_run_id(run_id, upstream)
        prior = history.dag_run(prior_id, missing_ok=True)
        if prior:
            conf = prior.get("conf") or {}
            worker = append_worker(specs[upstream])
            if (
                prior["state"] == "success"
                and conf.get("mode") == "append"
                and conf.get("batch_run_id") == run_id
                and conf.get("task_id") == upstream
                and run_day(prior) == day
                and history.state(prior_id, worker) == "success"
            ):
                upstream_runs[upstream] = (prior_id, worker)
                continue
        raise ValueError(f"原批次的上游未成功: {upstream}")
    return upstream_runs


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit(
            "Usage: python -m market_pipeline.history ORIGINAL_RUN_ID TASK_ID"
        )
    print(append_run_id(*sys.argv[1:]))
