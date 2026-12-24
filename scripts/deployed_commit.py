"""Print the commit that was last deployed to production by a workflow, as a GitHub step output.

    python scripts/deployed_commit.py databricks.yml >> "$GITHUB_OUTPUT"

The hourly runs use that commit. The newest one on main may have failed its checks, or still be in them.
"""

from __future__ import annotations

import json
import subprocess
import sys
from collections.abc import Callable
from typing import Any


def github(path: str) -> Any:
    done = subprocess.run(
        ["gh", "api", f"repos/{{owner}}/{{repo}}/actions/{path}"], capture_output=True, text=True, encoding="utf-8"
    )
    if done.returncode != 0:
        raise SystemExit(f"GitHub did not answer: {done.stderr.strip()}")
    return json.loads(done.stdout)


def deployed_commit(workflow: str, api: Callable[[str], Any] = github) -> str:
    deployed = []
    # Scheduled runs never deploy, and would push the ones that do off the page
    for event in ("push", "workflow_dispatch"):
        runs = api(f"workflows/{workflow}/runs?branch=main&event={event}&per_page=20")["workflow_runs"]
        for run in runs:
            # Every attempt, because a deployment stays in place when a later attempt fails
            for job in api(f"runs/{run['id']}/jobs?filter=all&per_page=100")["jobs"]:
                if job["name"] == "deploy" and job["conclusion"] == "success":
                    deployed.append((job["completed_at"], run["head_sha"]))
    if not deployed:
        raise SystemExit(f"{workflow} has not deployed to production in its latest runs. Start it by hand on main.")
    return max(deployed)[1]


if __name__ == "__main__":
    print(f"commit={deployed_commit(sys.argv[1])}")
