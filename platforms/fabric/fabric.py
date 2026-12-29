"""Deploys the Fabric items in this folder and runs the sink against them.

    python platforms/fabric/fabric.py deploy --workspace orders-events
    python platforms/fabric/fabric.py sink   --workspace orders-events
    python platforms/fabric/fabric.py check  --workspace orders-events < query.kql
    python platforms/fabric/fabric.py delete --workspace orders-ci-123

`fabric-cicd` publishes the item definitions, as a bundle does for Databricks. This file adds what it
leaves out: the workspace itself, the Eventstream's connection string, and queries.

In a GitHub job it signs in as that job (AZURE_TENANT_ID, AZURE_CLIENT_ID). Elsewhere it uses `az login`.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import requests

HERE = Path(__file__).resolve().parent
CLI = HERE.parents[1] / "src" / "cli" / "pipeline_cli.py"
API = "https://api.fabric.microsoft.com/v1"
ITEM_TYPES = ["Eventhouse", "KQLDatabase", "Eventstream"]
DATABASE, EVENTSTREAM = "Orders", "OrdersEventstream"
# Only workspaces the pipeline made for one run may be deleted
TEMPORARY = "orders-ci-"


def github_token() -> str:
    """GitHub's token expires after 5 minutes, so each sign-in asks for a new one."""
    response = requests.get(
        os.environ["ACTIONS_ID_TOKEN_REQUEST_URL"],
        params={"audience": "api://AzureADTokenExchange"},
        headers={"Authorization": f"bearer {os.environ['ACTIONS_ID_TOKEN_REQUEST_TOKEN']}"},
        timeout=30,
    )
    response.raise_for_status()
    return response.json()["value"]


def sign_in() -> Any:
    from azure.identity import AzureCliCredential, ClientAssertionCredential

    if "ACTIONS_ID_TOKEN_REQUEST_URL" in os.environ:
        return ClientAssertionCredential(
            os.environ["AZURE_TENANT_ID"].strip(),
            os.environ["AZURE_CLIENT_ID"].strip(),
            github_token,
        )
    return AzureCliCredential()


def wait_for(check: Callable[[], Any], what: str, timeout_s: float = 600, every_s: float = 10) -> Any:
    deadline = time.monotonic() + timeout_s
    while not (result := check()):
        if time.monotonic() > deadline:
            raise SystemExit(f"{what}: not reached in {timeout_s:.0f}s")
        time.sleep(every_s)
    return result


class Fabric:
    def __init__(self, credential: Any) -> None:
        self.credential = credential

    def call(self, method: str, url: str, scope: str = "https://api.fabric.microsoft.com", **kwargs: Any) -> Any:
        """One request. Waits when the service says it is busy."""
        for _ in range(8):
            token = self.credential.get_token(f"{scope}/.default").token
            response = requests.request(
                method, url, headers={"Authorization": f"Bearer {token}"}, timeout=120, **kwargs
            )
            if response.status_code != 429:
                break
            time.sleep(int(response.headers.get("Retry-After", 10)))
        if not response.ok:
            raise SystemExit(f"{method} {url} returned {response.status_code}: {response.text[:1000]}")
        return response.json() if response.content else None

    def named(self, path: str, name: str) -> dict[str, Any] | None:
        """The object called `name` in a list, or None."""
        url: str | None = f"{API}/{path}"
        while url:
            page = self.call("GET", url)
            for found in page["value"]:
                if found["displayName"] == name:
                    return found
            url = page.get("continuationUri")
        return None

    def workspace(self, name: str) -> str:
        found = self.named("workspaces", name)
        if found is None:
            raise SystemExit(f"There is no workspace called {name}, or this identity cannot see it")
        return found["id"]

    def ensure_workspace(self, name: str) -> str:
        found = self.named("workspaces", name)
        if found is None:
            body = {"displayName": name, "capacityId": os.environ["FABRIC_CAPACITY_ID"].strip()}
            found = self.call("POST", f"{API}/workspaces", json=body)
            if admin := os.environ.get("FABRIC_ADMIN_ID", "").strip():
                # Otherwise only the pipeline could open the workspace it made
                role = {"principal": {"id": admin, "type": "User"}, "role": "Admin"}
                self.call("POST", f"{API}/workspaces/{found['id']}/roleAssignments", json=role)
        return found["id"]

    def eventstream(self, workspace: str) -> tuple[str, dict[str, Any]]:
        """The Eventstream's address and its nodes."""
        item = self.named(f"workspaces/{workspace}/eventstreams", EVENTSTREAM)
        if item is None:
            raise SystemExit(f"{EVENTSTREAM} is not deployed")
        url = f"{API}/workspaces/{workspace}/eventstreams/{item['id']}"
        return url, self.call("GET", f"{url}/topology")

    def is_running(self, workspace: str) -> bool:
        _, topology = self.eventstream(workspace)
        status = {n["name"]: n["status"] for n in topology["sources"] + topology["destinations"]}
        print(f"Eventstream: {status}", flush=True)
        if "Failed" in status.values():
            raise SystemExit("The Eventstream failed to start")
        return set(status.values()) == {"Running"}

    def sink_settings(self, workspace: str) -> dict[str, str]:
        url, topology = self.eventstream(workspace)
        source = next(s for s in topology["sources"] if s["type"] == "CustomEndpoint")
        connection = self.call("GET", f"{url}/sources/{source['id']}/connection")
        return {
            "FABRIC_BOOTSTRAP_SERVERS": f"{connection['fullyQualifiedNamespace']}:9093",
            "FABRIC_ENTITY": connection["eventHubName"],
            "FABRIC_CONNECTION_STRING": connection["accessKeys"]["primaryConnectionString"],
        }

    def query(self, workspace: str, kql: str) -> list[Any]:
        database = self.named(f"workspaces/{workspace}/kqlDatabases", DATABASE)
        if database is None:
            raise SystemExit(f"The KQL database {DATABASE} is not deployed")
        uri = database["properties"]["queryServiceUri"]
        answer = self.call("POST", f"{uri}/v1/rest/query", scope=uri, json={"db": DATABASE, "csl": kql})
        return answer["Tables"][0]["Rows"]


def deploy(fabric: Fabric, name: str) -> None:
    from fabric_cicd import FabricWorkspace, publish_all_items

    workspace = fabric.ensure_workspace(name)
    publish_all_items(
        FabricWorkspace(
            workspace_id=workspace, repository_directory=str(HERE), item_type_in_scope=ITEM_TYPES,
            token_credential=fabric.credential,
        )
    )
    wait_for(lambda: fabric.is_running(workspace), "Eventstream running")


def sink(fabric: Fabric, name: str) -> None:
    """Store everything that is in the topic, then exit. The connection string stays in this process."""
    settings = fabric.sink_settings(fabric.workspace(name))
    command = [sys.executable, str(CLI), "sink", "fabric", "--mode", "kafka", "--drain"]
    raise SystemExit(subprocess.run(command, env={**os.environ, **settings}).returncode)


def check(fabric: Fabric, name: str) -> None:
    """Wait until the query on stdin returns no rows. Eventhouse loads events with some delay."""
    workspace, kql = fabric.workspace(name), sys.stdin.read()

    def matches() -> bool:
        rows = fabric.query(workspace, kql)
        if rows:
            print(f"Not yet: {rows}", flush=True)
        return not rows

    wait_for(matches, "Destination matches the topic")
    print("The destination matches the topic")


def delete(fabric: Fabric, name: str) -> None:
    if not name.startswith(TEMPORARY):
        raise SystemExit(f"Refusing to delete {name}: only {TEMPORARY}* workspaces are temporary")
    if found := fabric.named("workspaces", name):
        fabric.call("DELETE", f"{API}/workspaces/{found['id']}")


def main() -> None:
    commands = {"deploy": deploy, "sink": sink, "check": check, "delete": delete}
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=commands)
    parser.add_argument("--workspace", required=True)
    args = parser.parse_args()
    commands[args.command](Fabric(sign_in()), args.workspace)


if __name__ == "__main__":
    main()
