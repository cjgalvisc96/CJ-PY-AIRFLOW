"""Fail when a rendered manifest has duplicate env var names in a container.

`helm template` accepts them, but the API server (server-side apply) rejects the release; this
happens when values add an env var the official chart already injects (e.g. OTEL_*).

    helm template ... | python scripts/helm_env_lint.py
"""

from __future__ import annotations

import sys
from collections import Counter

import yaml

WORKLOADS = {"Deployment", "StatefulSet", "DaemonSet", "Job", "CronJob"}


def duplicates(manifests: str) -> list[str]:
    problems: list[str] = []
    for doc in yaml.safe_load_all(manifests):
        if not doc or doc.get("kind") not in WORKLOADS:
            continue
        spec = doc["spec"].get("jobTemplate", {}).get("spec", doc["spec"])["template"]["spec"]
        for container in spec.get("containers", []) + spec.get("initContainers", []):
            counts = Counter(env["name"] for env in container.get("env", []))
            repeated = sorted(name for name, n in counts.items() if n > 1)
            if repeated:
                problems.append(
                    f"{doc['kind']}/{doc['metadata']['name']} [{container['name']}]: {repeated}"
                )
    return problems


if __name__ == "__main__":
    found = duplicates(sys.stdin.read())
    print("\n".join(found) or "no duplicate env vars")
    raise SystemExit(1 if found else 0)
