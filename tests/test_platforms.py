"""The deployment definitions agree with each other and with the code. None of this needs a cloud account."""

from __future__ import annotations

import json
import re
import subprocess
import sys
import tomllib
from pathlib import Path
from types import SimpleNamespace

import jinja2
import pytest
import yaml
from packaging.requirements import Requirement

from pipeline.sinks.databricks_files import ROW_SCHEMA
from platforms.fabric import fabric
from scripts import setup_cicd
from scripts.deployed_commit import deployed_commit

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


def test_fabric_sign_in_strips_whitespace_from_ids(monkeypatch) -> None:
    captured: list[tuple[str, str, object]] = []
    fake_identity = SimpleNamespace(
        AzureCliCredential=lambda: "cli",
        ClientAssertionCredential=lambda tenant, client, fn: captured.append((tenant, client, fn)) or "oidc",
    )
    monkeypatch.setitem(sys.modules, "azure.identity", fake_identity)
    monkeypatch.setenv("ACTIONS_ID_TOKEN_REQUEST_URL", "https://token.actions.githubusercontent.com")
    monkeypatch.setenv("AZURE_TENANT_ID", "tenant-id\n")
    monkeypatch.setenv("AZURE_CLIENT_ID", "client-id \r\n")

    assert fabric.sign_in() == "oidc"
    assert captured == [("tenant-id", "client-id", fabric.github_token)]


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


CLOUDS = ("databricks", "fabric", "snowflake")


def _jobs(cloud: str) -> dict[str, dict]:
    return yaml.safe_load((WORKFLOWS / f"{cloud}.yml").read_text(encoding="utf-8"))["jobs"]


@pytest.mark.parametrize("cloud", CLOUDS)
def test_hourly_runs_use_the_commit_that_was_deployed(cloud: str) -> None:
    jobs = _jobs(cloud)
    assert f"deployed_commit.py {cloud}.yml" in json.dumps(jobs["released"])
    assert jobs["run"]["needs"] == "released"
    checkout = jobs["run"]["steps"][0]
    assert checkout["with"]["ref"] == "${{ needs.released.outputs.commit }}"
    # The script finds deployments by the name of this job
    assert jobs["deploy"]["needs"] == "verify" and "name" not in jobs["deploy"]


@pytest.mark.parametrize("cloud", CLOUDS)
def test_a_waiting_deployment_is_not_cancelled(cloud: str) -> None:
    jobs = _jobs(cloud)
    expected = {"group": f"{cloud}-production", "queue": "max"}
    assert jobs["deploy"]["concurrency"] == jobs["run"]["concurrency"] == expected


def test_jobs_with_credentials_install_only_locked_packages() -> None:
    files = [WORKFLOWS / f"{cloud}.yml" for cloud in CLOUDS] + list((ROOT / ".github" / "actions").rglob("*.yml"))
    installs = [line for file in files for line in file.read_text(encoding="utf-8").splitlines()
                if re.search(r"\b(pip|pip\"|pipx|uv) install\b", line)]
    assert len(installs) == 6
    assert all("--require-hashes -r" in line for line in installs), installs


@pytest.mark.parametrize(
    ("lock", "extras"),
    [("requirements.lock", ["snowflake", "databricks"]), ("platforms/fabric/requirements.lock", ["fabric"])],
)
def test_lock_files_match_pyproject(lock: str, extras: list[str]) -> None:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    wanted = [Requirement(line) for line in project["dependencies"]]
    wanted += [Requirement(line) for extra in extras for line in project["optional-dependencies"][extra]]
    locked = dict(re.findall(r"^([\w.-]+)==([^ ]+)", (ROOT / lock).read_text(encoding="utf-8"), re.M))
    assert [str(r) for r in wanted if r.name not in locked or locked[r.name] not in r.specifier] == []


def test_the_deployed_commit_is_the_last_successful_deployment() -> None:
    def job(name: str, conclusion: str | None, at: str) -> dict:
        return {"name": name, "conclusion": conclusion, "completed_at": at}

    runs = {"push": [{"id": 4, "head_sha": "unverified"}, {"id": 3, "head_sha": "failed"}, {"id": 1, "head_sha": "old"}],
            "workflow_dispatch": [{"id": 2, "head_sha": "good"}]}
    jobs = {4: [job("verify", None, ""), job("deploy", None, "")],
            3: [job("verify", "success", "2026-12-03"), job("deploy", "failure", "2026-12-03")],
            2: [job("deploy", "success", "2026-12-02"), job("run", "failure", "2026-12-02")],
            1: [job("deploy", "success", "2026-12-01")]}

    def api(path: str) -> dict:
        if found := re.match(r"runs/(\d+)/jobs", path):
            return {"jobs": jobs[int(found[1])]}
        assert path.startswith("workflows/databricks.yml/runs?branch=main&")
        return {"workflow_runs": runs[re.search(r"event=(\w+)", path)[1]]}

    assert deployed_commit("databricks.yml", api) == "good"
    runs["workflow_dispatch"], runs["push"] = [], runs["push"][:2]
    with pytest.raises(SystemExit, match="has not deployed"):
        deployed_commit("databricks.yml", api)


def test_production_bundle_is_not_in_a_shared_folder() -> None:
    bundle = yaml.safe_load((PLATFORMS / "databricks" / "databricks.yml").read_text(encoding="utf-8"))
    path = bundle["targets"]["prod"]["workspace"]["root_path"]
    assert path.startswith("/Workspace/Users/${workspace.current_user.userName}/")


def test_databricks_setup_revokes_the_old_secrets_last(monkeypatch) -> None:
    calls: list[tuple[str, ...]] = []

    def run(*command: str, stdin: str | None = None) -> str:
        calls.append(command)
        answers = {
            ("warehouses", "list"): [{"id": "w"}],
            ("auth", "describe"): {"details": {"host": "h"}},
            ("service-principals", "list"): [{"applicationId": "a", "id": 7}],
            ("service-principal-secrets-proxy", "create"): {"id": "new", "secret": "s3cret"},
            ("service-principal-secrets-proxy", "list"): [{"id": "old"}, {"id": "new"}],
        }
        return json.dumps(answers.get(command[1:3], {}))

    monkeypatch.setattr(setup_cicd, "run", run)
    setup_cicd.databricks(catalog="c", profile="p")
    revoked = [i for i, c in enumerate(calls) if c[1:3] == ("service-principal-secrets-proxy", "delete")]
    stored = [i for i, c in enumerate(calls) if c[:3] == ("gh", "secret", "set")]
    assert [calls[i][3:5] for i in revoked] == [("7", "old")] * 2
    assert len(stored) == 2 and all(s < r for s, r in zip(stored, revoked, strict=True))
    assert not any("s3cret" in part for command in calls for part in command)


class Entra:
    """Answers like `az` and `gh` for the Fabric setup."""

    def __init__(self, existing: dict[str, list[dict[str, str]]]) -> None:
        self.existing = existing  # application id: its federated credentials
        self.changes: list[tuple[str, ...]] = []

    def run(self, *command: str, stdin: str | None = None) -> str:
        if command[0] == "gh":
            return json.dumps({"full_name": "me/r", "created_at": "2025-01-01"})
        if command[1] == "account" or command[2] == "signed-in-user":
            return json.dumps({"tenantId": "t", "id": "me"})
        if command[3] == "list":
            return json.dumps([{"appId": app} for app in self.existing] if command[2] == "app" else [{"id": "sp"}])
        if command[3:5] == ("federated-credential", "list"):
            return json.dumps(self.existing[command[6]])
        self.changes.append(command[3:5] if command[3] == "federated-credential" else command[2:4])
        return json.dumps({"appId": "created"})


def _credential(subject: str) -> dict[str, str]:
    return {"name": "github", "subject": subject}


@pytest.mark.parametrize("existing", [{"stranger": []}, {"a": [], "b": []}, {"x": [_credential("repo:other/r")]}])
def test_fabric_setup_refuses_an_application_it_did_not_make(monkeypatch, existing) -> None:
    entra = Entra(existing)
    monkeypatch.setattr(setup_cicd, "run", entra.run)
    with pytest.raises(SystemExit, match="none trusts this repository"):
        setup_cicd.fabric(capacity_id="c", reuse_existing=False)
    assert entra.changes == []


def test_fabric_setup_can_run_again_and_can_take_over(monkeypatch) -> None:
    def changes(existing: dict, reuse: bool) -> list[tuple[str, ...]]:
        entra = Entra(existing)
        monkeypatch.setattr(setup_cicd, "run", entra.run)
        setup_cicd.fabric(capacity_id="c", reuse_existing=reuse)
        return entra.changes

    both = [{"name": e, "subject": f"repo:me/r:environment:{e}"} for e in setup_cicd.ENVIRONMENTS]
    assert changes({"stranger": [], "ours": both}, reuse=False) == []
    assert changes({}, reuse=False) == [("app", "create"), ("federated-credential", "create")] * 2
    # A renamed repository: the credential exists and names the old one
    renamed = {"ours": [_credential("repo:me/old-name:environment:staging")]}
    assert changes(renamed, reuse=True) == [("federated-credential", "update")] * 2


def test_kafka_setup_passes_the_registry_sign_in(monkeypatch) -> None:
    calls: list[tuple[tuple[str, ...], str | None]] = []
    monkeypatch.setattr(setup_cicd, "run", lambda *command, stdin=None: calls.append((command, stdin)) or "")
    monkeypatch.setattr("builtins.input", lambda _prompt: "user")
    monkeypatch.setattr(setup_cicd.getpass, "getpass", lambda _prompt: "pass")
    setup_cicd.kafka("b:9092", security_protocol="SSL", sasl_mechanism="PLAIN", registry_url="https://r")
    secrets = {command[3]: stdin for command, stdin in calls if command[1] == "secret"}
    assert secrets == {"KAFKA_REGISTRY_USERNAME": "user", "KAFKA_REGISTRY_PASSWORD": "pass"}
    for cloud in CLOUDS:
        env = _jobs(cloud)["run"]["steps"][-1 if cloud != "databricks" else -2]["env"]
        for name in ("USERNAME", "PASSWORD"):
            assert env[f"PIPELINE_REGISTRY_{name}"] == f"${{{{ secrets.KAFKA_REGISTRY_{name} }}}}"


def test_an_edited_schema_is_compared_with_the_published_one(tmp_path) -> None:
    def git(*command: str) -> None:
        subprocess.run(["git", "-C", tmp_path, *command], check=True, capture_output=True)

    def check(ref: str) -> int:
        script = ROOT / "scripts" / "check_schema_compatibility.py"
        command = [sys.executable, script, "--compatibility", "BACKWARD_TRANSITIVE", "--baseline-ref", ref]
        for name in ("v1.avsc", "v2.avsc", "never_published.avsc"):
            command += ["--baseline", tmp_path / name]
        return subprocess.run([*command, "--candidate", tmp_path / "v2.avsc"], capture_output=True).returncode

    def write(name: str, *added: dict) -> None:
        fields = [{"name": "id", "type": "string"}, *added]
        (tmp_path / name).write_text(json.dumps({"type": "record", "name": "E", "fields": fields}), encoding="utf-8")

    write("v1.avsc")
    write("v2.avsc", {"name": "note", "type": "string", "default": ""})
    git("init", "-q")
    git("add", ".")
    git("-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false", "commit", "-qm", "x")
    assert check("HEAD") == 0
    # Still reads version 1, but no longer what the published version 2 wrote
    write("v2.avsc", {"name": "note", "type": "int", "default": 0})
    assert check("HEAD") == 1
    assert check("no-such-revision") == 1
