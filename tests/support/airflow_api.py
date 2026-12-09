"""Minimal Airflow 3 REST API (v2) client used by the e2e tier.

Works against any deployment: docker compose (:8080), Whirl (:5000) or a Kubernetes
port-forward. Mirrors what ``whirl ci`` does: authenticate, unpause, trigger, poll.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import requests

TERMINAL_STATES = {"success", "failed"}


@dataclass
class AirflowApi:
    base_url: str
    username: str = "airflow"
    password: str = "airflow"
    timeout: float = 30.0
    session: requests.Session = field(default_factory=requests.Session)

    def login(self) -> None:
        response = self.session.post(
            f"{self.base_url}/auth/token",
            json={"username": self.username, "password": self.password},
            timeout=self.timeout,
        )
        response.raise_for_status()
        self.session.headers["Authorization"] = f"Bearer {response.json()['access_token']}"

    def _call(self, method: str, path: str, **kwargs: Any) -> Any:
        response = self.session.request(
            method, f"{self.base_url}/api/v2{path}", timeout=self.timeout, **kwargs
        )
        response.raise_for_status()
        return response.json() if response.content else None

    def wait_until_healthy(self, timeout: float = 300) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                if self.session.get(f"{self.base_url}/api/v2/monitor/health", timeout=5).ok:
                    return
            except requests.RequestException:
                pass
            time.sleep(5)
        raise TimeoutError(f"Airflow at {self.base_url} not healthy after {timeout}s")

    def import_errors(self) -> list[dict]:
        return self._call("GET", "/importErrors")["import_errors"]

    def wait_for_dag(self, dag_id: str, timeout: float = 180) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                self._call("GET", f"/dags/{dag_id}")
                return
            except requests.HTTPError:
                time.sleep(5)
        raise TimeoutError(f"DAG {dag_id} was not parsed within {timeout}s")

    def unpause(self, dag_id: str) -> None:
        self._call(
            "PATCH",
            f"/dags/{dag_id}",
            params={"update_mask": "is_paused"},
            json={"is_paused": False},
        )

    def trigger(self, dag_id: str, conf: dict | None = None) -> str:
        body = {"logical_date": datetime.now(UTC).isoformat(), "conf": conf or {}}
        return self._call("POST", f"/dags/{dag_id}/dagRuns", json=body)["dag_run_id"]

    def latest_run(self, dag_id: str) -> dict | None:
        runs = self._call(
            "GET", f"/dags/{dag_id}/dagRuns", params={"order_by": "-run_after", "limit": 1}
        )
        return runs["dag_runs"][0] if runs["dag_runs"] else None

    def wait_for_run(self, dag_id: str, run_id: str, timeout: float = 900) -> str:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            state = self._call("GET", f"/dags/{dag_id}/dagRuns/{run_id}")["state"]
            if state in TERMINAL_STATES:
                return state
            time.sleep(5)
        raise TimeoutError(f"{dag_id}/{run_id} did not finish within {timeout}s")

    def task_states(self, dag_id: str, run_id: str) -> dict[str, str]:
        instances = self._call(
            "GET", f"/dags/{dag_id}/dagRuns/{run_id}/taskInstances", params={"limit": 500}
        )
        return {
            ti["task_id"] + (f"[{ti['map_index']}]" if ti.get("map_index", -1) >= 0 else ""): ti[
                "state"
            ]
            for ti in instances["task_instances"]
        }

    def run_dag(
        self, dag_id: str, conf: dict | None = None, timeout: float = 900
    ) -> tuple[str, str]:
        """Unpause + trigger + wait. Returns ``(run_id, final_state)``."""
        self.wait_for_dag(dag_id)
        self.unpause(dag_id)
        run_id = self.trigger(dag_id, conf)
        return run_id, self.wait_for_run(dag_id, run_id, timeout)
