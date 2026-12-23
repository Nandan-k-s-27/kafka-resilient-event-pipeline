"""The deployment definitions agree with each other and with the code. None of this needs a cloud account."""

from __future__ import annotations

import json
import re
from pathlib import Path
from types import SimpleNamespace

import jinja2
import pytest
import yaml

from pipeline.sinks.databricks_files import ROW_SCHEMA
from platforms.fabric import fabric
from scripts import setup_cicd

ROOT = Path(__file__).resolve().parents[1]
PLATFORMS = ROOT / "platforms"
SNOWFLAKE = PLATFORMS / "snowflake"
EVENTHOUSE = PLATFORMS / "fabric" / "OrdersEventhouse.Eventhouse"
MANIFEST = yaml.safe_load((SNOWFLAKE / "manifest.yml").read_text(encoding="utf-8"))
WORKFLOWS = ROOT / ".github" / "workflows"


def _render(path: Path, **values: object) -> str:
    environment = jinja2.Environment(undefined=jinja2.StrictUndefined)
    return environment.from_string(path.read_text(encoding="utf-8")).render(**values)


def _definitions(target: str, **overrides: str) -> str:
    config = MANIFEST["targets"][target]["templating_config"]
    values = MANIFEST["templating"]["configurations"][config] | overrides
    sql = _render(SNOWFLAKE / "sources" / "definitions" / "orders.sql", **values)
    return re.sub(r"--.*", "", sql)


def _setup_sql() -> str:
    return _render(SNOWFLAKE / "setup.sql", subject="repo:o/r", staging_key="K1", production_key="K2")


def _table_columns(ddl: str, table: str, separator: str) -> list[str]:
    body = re.search(rf"{table}\s*\((.*?)\n\s*\)", ddl, re.S)
    assert body, table
    return [name.lower() for name in re.findall(rf"(?:^|,)\s*(\w+){separator}\s*[A-Za-z]", body[1], re.M)]


def test_every_destination_has_the_columns_the_sinks_write() -> None:
    written = [field["name"] for field in ROW_SCHEMA["fields"]]
    ingest = (PLATFORMS / "databricks" / "src" / "ingest_orders.py").read_text(encoding="utf-8")
    kql = next(EVENTHOUSE.rglob("DatabaseSchema.kql")).read_text(encoding="utf-8")
    sql = _definitions("PRODUCTION")
    assert _table_columns(ingest, r"\.orders_events", " ") == written
    assert _table_columns(kql, "OrdersRaw", ":") == written
    assert _table_columns(sql, r"ORDERS\.ORDERS_EVENTS", " +") == written
    view = re.search(r"SELECT(.*?)FROM", sql, re.S)
    assert view and [name.strip().lower() for name in view[1].split(",")] == written


def test_a_test_run_shares_no_snowflake_object_with_production() -> None:
    def defined(sql: str) -> set[str]:
        return set(re.findall(r"DEFINE \w+ ([\w.]+)", sql))

    production, run = defined(_definitions("PRODUCTION")), defined(_definitions("STAGING", env_suffix="_CI_1_1"))
    assert len(production) == len(run) == 5
    assert all("_CI_1_1" in name for name in run)
    assert not production & run
    assert "SVC_PRODUCTION" not in _definitions("STAGING")


def test_snowflake_setup_creates_every_identity_the_pipeline_uses() -> None:
    sql, workflow = _setup_sql(), (WORKFLOWS / "snowflake.yml").read_text(encoding="utf-8")
    used = set(re.findall(r"\bORDERS_(?:DEPLOY|DEPLOYER|SINK_SVC)_\w+", workflow + json.dumps(MANIFEST)))
    created = set(re.findall(r"CREATE (?:ROLE|USER|WAREHOUSE) IF NOT EXISTS (\w+)", sql))
    assert used == created
    for environment in ("staging", "production"):
        assert f"SUBJECT = 'repo:o/r:environment:{environment}'" in sql


def test_fabric_items_point_at_each_other() -> None:
    items = {}
    for path in (PLATFORMS / "fabric").rglob(".platform"):
        platform = json.loads(path.read_text(encoding="utf-8"))
        items[platform["metadata"]["type"]] = (platform["config"]["logicalId"], platform["metadata"]["displayName"])
    assert set(items) == set(fabric.ITEM_TYPES)
    assert items["KQLDatabase"][1] == fabric.DATABASE
    assert items["Eventstream"][1] == fabric.EVENTSTREAM

    properties = json.loads(next(EVENTHOUSE.rglob("DatabaseProperties.json")).read_text(encoding="utf-8"))
    assert properties["parentEventhouseItemId"] == items["Eventhouse"][0]
    stream = PLATFORMS / "fabric" / "OrdersEventstream.Eventstream" / "eventstream.json"
    target = json.loads(stream.read_text(encoding="utf-8"))["destinations"][0]["properties"]
    assert (target["itemId"], target["databaseName"]) == items["KQLDatabase"]
    # fabric-cicd replaces this value, and only this one, with the real workspace
    assert target["workspaceId"] == "00000000-0000-0000-0000-000000000000"


class FabricService:
    """Answers like the Fabric REST API: pages lists, and is busy once."""

    def __init__(self) -> None:
        self.busy = True
        self.calls: list[tuple[str, str]] = []
        self.rows = [[["still loading"]], []]

    def request(self, method: str, url: str, **kwargs: object) -> SimpleNamespace:
        if self.busy:
            self.busy = False
            return SimpleNamespace(status_code=429, ok=False, headers={"Retry-After": "0"})
        self.calls.append((method, url))
        body = self.answer(method, url)
        return SimpleNamespace(status_code=200, ok=True, content=b"x", json=lambda: body)

    def answer(self, method: str, url: str) -> object:
        if method == "DELETE":
            return None
        if url.endswith("/query"):
            return {"Tables": [{"Rows": self.rows.pop(0)}]}
        if url.endswith("/workspaces"):
            return {"value": [{"displayName": "other", "id": "w0"}], "continuationUri": f"{url}?page=2"}
        if url.endswith("?page=2"):
            return {"value": [{"displayName": "orders-ci-1", "id": "w1"}]}
        if url.endswith("/eventstreams"):
            return {"value": [{"displayName": "OrdersEventstream", "id": "e1"}]}
        if url.endswith("/kqlDatabases"):
            return {"value": [{"displayName": "Orders", "properties": {"queryServiceUri": "https://kusto"}}]}
        if url.endswith("/topology"):
            return {"sources": [{"id": "s1", "name": "in", "type": "CustomEndpoint", "status": "Running"}],
                    "destinations": [{"id": "d1", "name": "out", "type": "Eventhouse", "status": "Creating"}]}
        if url.endswith("/workspaces/w1/eventstreams/e1/sources/s1/connection"):
            return {"fullyQualifiedNamespace": "ns.servicebus.windows.net", "eventHubName": "hub",
                    "accessKeys": {"primaryConnectionString": "secret"}}
        raise AssertionError(url)


@pytest.fixture
def service(monkeypatch):
    fake = FabricService()
    monkeypatch.setattr(fabric.requests, "request", fake.request)
    monkeypatch.setattr(fabric.time, "sleep", lambda _s: None)
    credential = SimpleNamespace(get_token=lambda _scope: SimpleNamespace(token="t"))
    fake.client = fabric.Fabric(credential)
    return fake


def test_fabric_finds_the_connection_the_sink_needs(service) -> None:
    workspace = service.client.workspace("orders-ci-1")
    assert not service.client.is_running(workspace)  # the destination is still being created
    assert service.client.sink_settings(workspace) == {
        "FABRIC_BOOTSTRAP_SERVERS": "ns.servicebus.windows.net:9093",
        "FABRIC_ENTITY": "hub",
        "FABRIC_CONNECTION_STRING": "secret",
    }


def test_fabric_check_waits_for_late_rows(service, monkeypatch) -> None:
    monkeypatch.setattr("sys.stdin", SimpleNamespace(read=lambda: "OrdersRaw"))
    fabric.check(service.client, "orders-ci-1")
    assert service.rows == []


def test_only_temporary_workspaces_can_be_deleted(service) -> None:
    with pytest.raises(SystemExit, match="Refusing"):
        fabric.delete(service.client, "orders-events")
    assert service.calls == []
    fabric.delete(service.client, "orders-ci-1")
    assert service.calls[-1] == ("DELETE", f"{fabric.API}/workspaces/w1")


@pytest.mark.parametrize(
    ("created", "expected"),
    [("2026-07-14T00:00:00Z", "repo:me/r"), ("2026-12-19T16:57:59Z", "repo:me@7/r@9")],
)
def test_sign_in_subject_matches_the_age_of_the_repository(monkeypatch, created: str, expected: str) -> None:
    repo = {"id": 9, "name": "r", "full_name": "me/r", "created_at": created, "owner": {"login": "me", "id": 7}}
    monkeypatch.setattr(setup_cicd, "run", lambda *_a, **_k: json.dumps(repo))
    assert setup_cicd.subject() == expected


def test_snowflake_setup_never_puts_a_private_key_on_a_command_line(monkeypatch) -> None:
    pytest.importorskip("cryptography")
    calls: list[tuple[tuple[str, ...], str | None]] = []

    def run(*command: str, stdin: str | None = None) -> str:
        calls.append((command, stdin))
        if command[:2] == ("gh", "api"):
            return json.dumps({"full_name": "me/r", "created_at": "2025-01-01"})
        return json.dumps([{"ACCOUNT": "ORG-ACC"}])

    monkeypatch.setattr(setup_cicd, "run", run)
    setup_cicd.snowflake(connection="c")
    secrets = [stdin for command, stdin in calls if command[:3] == ("gh", "secret", "set")]
    assert len(set(secrets)) == 2 and all("PRIVATE KEY" in s for s in secrets if s)
    assert not any("PRIVATE KEY" in part for command, _ in calls for part in command)
    # Switched on last, when everything it needs exists
    assert calls[-1] == (("gh", "variable", "set", "DEPLOY_SNOWFLAKE"), "true")
