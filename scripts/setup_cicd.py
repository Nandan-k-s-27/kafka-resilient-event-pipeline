"""One-time setup of the CI/CD pipelines: creates the deployment identities and tells GitHub about them.

    pip install -e ".[setup]"
    python scripts/setup_cicd.py github
    python scripts/setup_cicd.py databricks --profile <profile> --catalog workspace
    python scripts/setup_cicd.py snowflake --connection <connection>
    python scripts/setup_cicd.py fabric --capacity-id <id>
    python scripts/setup_cicd.py kafka --bootstrap-servers <host:port,...>

Run `github` first, then only the platforms you use. Each command switches its platform on, and is safe
to run again. You must be signed in, as an administrator, to the tools it calls: `gh`, and one of
`databricks`, `snow` or `az`. Secrets go to GitHub through standard input and are never printed.
"""

from __future__ import annotations

import getpass
import json
import shutil
import subprocess
import tempfile
from pathlib import Path
from typing import Any

import typer

ROOT = Path(__file__).resolve().parents[1]
ENVIRONMENTS = ("staging", "production")
ISSUER = "https://token.actions.githubusercontent.com"

app = typer.Typer(help=__doc__, pretty_exceptions_show_locals=False, rich_markup_mode=None)


def run(*command: str, stdin: str | None = None) -> str:
    """Run a command-line tool and return what it printed."""
    # On Windows several of these tools are .cmd files, which only which() finds
    path = shutil.which(command[0])
    if path is None:
        raise SystemExit(f"Install `{command[0]}` and sign in to it first")
    done = subprocess.run(
        [path, *command[1:]], input=stdin, capture_output=True, text=True, encoding="utf-8", cwd=ROOT
    )
    if done.returncode != 0:
        # Not the whole command: a JSON argument can be long, and secrets are only ever in stdin
        raise SystemExit(f"`{' '.join(command[:4])}` failed:\n{done.stderr.strip() or done.stdout.strip()}")
    return done.stdout.strip()


def run_json(*command: str, stdin: str | None = None) -> Any:
    return json.loads(run(*command, stdin=stdin))


def set_variable(name: str, value: str, environment: str | None = None) -> None:
    run("gh", "variable", "set", name, *(["--env", environment] if environment else []), stdin=value)
    print(f"variable {name} ({environment or 'repository'})")


def set_secret(name: str, value: str, environment: str) -> None:
    run("gh", "secret", "set", name, "--env", environment, stdin=value)
    print(f"secret   {name} ({environment})")


def subject() -> str:
    """How GitHub names this repository in its sign-in tokens, without the `:environment:...` part."""
    repo = run_json("gh", "api", "repos/{owner}/{repo}")
    # Repositories created since then carry their numeric ids, so a recycled name cannot sign in
    if repo["created_at"] >= "2026-07-15":
        return f"repo:{repo['owner']['login']}@{repo['owner']['id']}/{repo['name']}@{repo['id']}"
    return f"repo:{repo['full_name']}"


@app.command()
def github(
    approval: bool = typer.Option(False, help="Wait for your approval before each production job"),
) -> None:
    """Create the two environments. Only the main branch can reach production."""
    run("gh", "api", "-X", "PUT", "repos/{owner}/{repo}/environments/staging")
    settings: dict[str, Any] = {
        "deployment_branch_policy": {"protected_branches": False, "custom_branch_policies": True}
    }
    if approval:
        me = run_json("gh", "api", "user")
        settings["reviewers"] = [{"type": "User", "id": me["id"]}]
    production = "repos/{owner}/{repo}/environments/production"
    run("gh", "api", "-X", "PUT", production, "--input", "-", stdin=json.dumps(settings))
    policies = run_json("gh", "api", f"{production}/deployment-branch-policies")
    if "main" not in [policy["name"] for policy in policies["branch_policies"]]:
        run("gh", "api", "-X", "POST", f"{production}/deployment-branch-policies", "-f", "name=main")
    print("environments staging and production are ready")


@app.command()
def databricks(
    catalog: str = typer.Option("workspace", help="Unity Catalog catalog to deploy into"),
    profile: str = typer.Option("DEFAULT", help="Profile of the Databricks CLI"),
) -> None:
    """One service principal per environment, allowed to create schemas in the catalog.

    Running it again replaces both secrets. The old ones stop working.
    """

    def cli(*command: str) -> Any:
        return run_json("databricks", *command, "--profile", profile, "--output", "json")

    warehouses = cli("warehouses", "list")
    if not warehouses:
        raise SystemExit("Create a SQL warehouse first: the pipeline checks its results with one")
    host = cli("auth", "describe")["details"]["host"]
    for environment in ENVIRONMENTS:
        name = f"orders-deploy-{environment}"
        found = cli("service-principals", "list", "--filter", f'displayName eq "{name}"')
        principal = found[0] if found else cli(
            "service-principals", "create", "--json",
            json.dumps({
                "displayName": name, "active": True,
                "entitlements": [{"value": "workspace-access"}, {"value": "databricks-sql-access"}],
            }),
        )
        client_id = principal["applicationId"]
        changes = [{"principal": client_id, "add": ["USE_CATALOG", "CREATE_SCHEMA"]}]
        cli("grants", "update", "catalog", catalog, "--json", json.dumps({"changes": changes}))
        access = [{"service_principal_name": client_id, "permission_level": "CAN_USE"}]
        cli(
            "permissions", "update", "warehouses", warehouses[0]["id"],
            "--json", json.dumps({"access_control_list": access}),
        )
        created = cli("service-principal-secrets-proxy", "create", str(principal["id"]))

        set_variable("DATABRICKS_HOST", host, environment)
        set_variable("DATABRICKS_CATALOG", catalog, environment)
        set_variable("DATABRICKS_WAREHOUSE_ID", warehouses[0]["id"], environment)
        set_variable("DATABRICKS_CLIENT_ID", client_id, environment)
        set_secret("DATABRICKS_CLIENT_SECRET", created["secret"], environment)
        # Only now, so that GitHub always holds a secret that works
        for old in cli("service-principal-secrets-proxy", "list", str(principal["id"])):
            if old["id"] != created["id"]:
                run(
                    "databricks", "service-principal-secrets-proxy", "delete", str(principal["id"]), old["id"],
                    "--profile", profile,
                )
                print(f"revoked an older secret of {name}")
    set_variable("DEPLOY_DATABRICKS", "true")


def key_pair() -> tuple[str, str]:
    """A private key as PEM, and its public key in the one-line form Snowflake wants."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    private = key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    ).decode()
    public = key.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    ).decode()
    return private, "".join(public.splitlines()[1:-1])


@app.command()
def snowflake(
    connection: str = typer.Option("default", help="Snowflake CLI connection that may use ACCOUNTADMIN"),
) -> None:
    """Roles, deployment users that trust GitHub, and a key pair for each sink user."""
    keys = {environment: key_pair() for environment in ENVIRONMENTS}
    run(
        "snow", "sql", "-f", "platforms/snowflake/setup.sql", "--connection", connection,
        "--enable-templating", "JINJA", "-D", f"subject={subject()}",
        "-D", f"staging_key={keys['staging'][1]}", "-D", f"production_key={keys['production'][1]}",
    )
    account = run_json(
        "snow", "sql", "--connection", connection, "--format", "json",
        "-q", "SELECT CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME() AS ACCOUNT",
    )[0]["ACCOUNT"]
    for environment, (private, _) in keys.items():
        set_variable("SNOWFLAKE_ACCOUNT", account, environment)
        set_secret("SNOWFLAKE_SINK_PRIVATE_KEY", private, environment)
    set_variable("DEPLOY_SNOWFLAKE", "true")


@app.command()
def fabric(
    capacity_id: str = typer.Option(..., help="Fabric capacity for the workspaces (portal, Admin, Capacity settings)"),
    reuse_existing: bool = typer.Option(
        False, help="Use an application with the expected name even if it does not trust this repository yet"
    ),
) -> None:
    """One Entra application per environment that trusts GitHub."""
    prefix = subject()
    tenant = run_json("az", "account", "show")["tenantId"]
    me = run_json("az", "ad", "signed-in-user", "show")["id"]
    for environment in ENVIRONMENTS:
        name = f"orders-deploy-{environment}"
        found = run_json("az", "ad", "app", "list", "--filter", f"displayName eq '{name}'")
        wanted = f"{prefix}:environment:{environment}"
        trusted = {
            application["appId"]: {
                credential["name"]: credential["subject"]
                for credential in run_json(
                    "az", "ad", "app", "federated-credential", "list", "--id", application["appId"]
                )
            }
            for application in found
        }
        # Names are not unique in Entra, so a name alone does not prove that this script made the application
        ours = [client_id for client_id, subjects in trusted.items() if wanted in subjects.values()]
        if ours:
            client_id = ours[0]
        elif not found:
            client_id = run_json("az", "ad", "app", "create", "--display-name", name)["appId"]
        elif reuse_existing and len(found) == 1:
            client_id = found[0]["appId"]
        else:
            raise SystemExit(
                f"{len(found)} Entra application(s) called {name} exist, and none trusts this repository. "
                "If there is one and it is yours, add --reuse-existing. Otherwise rename or delete them first."
            )
        if not run_json("az", "ad", "sp", "list", "--filter", f"appId eq '{client_id}'"):
            run("az", "ad", "sp", "create", "--id", client_id)
        if not ours:
            credential = {
                "name": "github", "issuer": ISSUER, "subject": wanted,
                "audiences": ["api://AzureADTokenExchange"],
            }
            with tempfile.TemporaryDirectory() as folder:
                # From a file: az is a .cmd on Windows, which would lose the quotes
                file = Path(folder) / "credential.json"
                file.write_text(json.dumps(credential), encoding="utf-8")
                # A renamed repository leaves a credential with its old name behind
                change = ["update", "--federated-credential-id", "github"] if "github" in trusted.get(
                    client_id, {}) else ["create"]
                run(
                    "az", "ad", "app", "federated-credential", *change,
                    "--id", client_id, "--parameters", str(file),
                )
        set_variable("AZURE_TENANT_ID", tenant, environment)
        set_variable("AZURE_CLIENT_ID", client_id, environment)
        set_variable("FABRIC_CAPACITY_ID", capacity_id, environment)
        set_variable("FABRIC_ADMIN_ID", me, environment)
    set_variable("DEPLOY_FABRIC", "true")
    print(
        "\nTwo steps are left, both in the Fabric admin portal, because Microsoft has no command for them:\n"
        "1. Tenant settings, Developer settings: let service principals use Fabric APIs, and create workspaces.\n"
        "2. Capacity settings: add orders-deploy-staging and orders-deploy-production as contributors."
    )


@app.command()
def kafka(
    bootstrap_servers: str = typer.Option(..., help="A cluster that GitHub's runners can reach"),
    security_protocol: str = typer.Option("SASL_SSL"),
    sasl_mechanism: str = typer.Option("PLAIN"),
    registry_url: str | None = typer.Option(None, help="Schema Registry, if the events are Avro"),
) -> None:
    """Switch on the hourly production runs."""
    set_variable("KAFKA_SECURITY_PROTOCOL", security_protocol, "production")
    if security_protocol.startswith("SASL"):
        set_variable("KAFKA_SASL_MECHANISM", sasl_mechanism, "production")
        set_secret("KAFKA_SASL_USERNAME", input("Kafka user name: "), "production")
        set_secret("KAFKA_SASL_PASSWORD", getpass.getpass("Kafka password: "), "production")
    if registry_url:
        set_variable("KAFKA_REGISTRY_URL", registry_url, "production")
        if username := input("Schema Registry user name (empty if it needs none): "):
            set_secret("KAFKA_REGISTRY_USERNAME", username, "production")
            set_secret("KAFKA_REGISTRY_PASSWORD", getpass.getpass("Schema Registry password: "), "production")
    # Last, and on the repository: the workflows read it to decide whether to run at all
    set_variable("KAFKA_BOOTSTRAP_SERVERS", bootstrap_servers)


if __name__ == "__main__":
    app()
