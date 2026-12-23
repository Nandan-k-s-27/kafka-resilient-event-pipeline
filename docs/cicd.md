# CI/CD for the cloud platforms

Each platform has a workflow that sets it up, tests it with real events, and keeps it running.
Nothing is created by hand after the one-time setup below.

| | Databricks | Snowflake | Microsoft Fabric |
|---|---|---|---|
| Definition as code | [Asset Bundle](../platforms/databricks/databricks.yml) | [DCM project](../platforms/snowflake/manifest.yml) | [Item definitions](../platforms/fabric), published by `fabric-cicd` |
| Workflow | [`databricks.yml`](../.github/workflows/databricks.yml) | [`snowflake.yml`](../.github/workflows/snowflake.yml) | [`fabric.yml`](../.github/workflows/fabric.yml) |
| A test run gets its own | Schema | Database and role | Workspace |
| How the job signs in | Client secret | GitHub identity, no stored secret | GitHub identity, no stored secret |
| How the sink signs in | Same | Key pair | Connection string, read at run time |

**Not yet run against the real services.** The definitions, queries and scripts are checked offline and
with a local Kafka cluster. The first real run is yours, and it happens in throwaway copies.

## What happens when

```mermaid
flowchart LR
  PR["Pull request"] --> V["verify<br/>deploy a throwaway copy, send 2,000 events,<br/>compare with the topic, delete the copy"]
  M["Merge to main"] --> V
  V -->|"main only"| D["deploy<br/>production"]
  D --> R["run<br/>store what is new in Kafka"]
  H["Every hour"] --> R
```

- **verify** starts the three-broker cluster on the runner and includes duplicate, late and malformed
  events. It passes only if the table holds every offset it should and the unique view holds every event
  once. Pull requests from forks skip it, because they get no credentials.
- **deploy** stops if it would delete stored data: a bundle asks before it deletes a schema or volume,
  and the Snowflake job checks the plan for dropped databases, schemas and tables. The Fabric job never
  deletes items.
- **run** needs a Kafka cluster that GitHub's runners can reach. Without one it is skipped. For lower
  delay than an hour, run the [container image](../Dockerfile) somewhere instead.

## Set it up once

Sign in to `gh` and to the tool of each platform you use, as an administrator. Then:

```bash
pip install -e ".[setup]"
python scripts/setup_cicd.py github                 # add --approval to confirm each production job yourself
python scripts/setup_cicd.py databricks --catalog <catalog>      # needs the Databricks CLI
python scripts/setup_cicd.py snowflake --connection <connection> # needs the Snowflake CLI, ACCOUNTADMIN
python scripts/setup_cicd.py fabric --capacity-id <id>           # needs the Azure CLI, and a paid or trial capacity
python scripts/setup_cicd.py kafka --bootstrap-servers <host:port,...>   # optional: the hourly runs
```

Fabric needs two more clicks in its admin portal; the script tells you which. Start the first run with
`gh workflow run databricks.yml` (or `snowflake.yml`, `fabric.yml`).

The script creates separate identities for `staging` and `production`, and only the main branch can use
the second. Run it again to replace the Databricks secret and the Snowflake keys.

## Switch it off

Set the repository variable `DEPLOY_DATABRICKS`, `DEPLOY_SNOWFLAKE` or `DEPLOY_FABRIC` to `false`.
What is already deployed stays; each platform's README says how to remove it.

## Good to know

- Each run costs a little compute on the platform. The hourly runs cost some every hour.
- If a job is stopped by force, its copy can stay behind. Look for names with `orders_ci_`,
  `EVENTS_CI_` or `orders-ci-`.
- GitHub pauses scheduled workflows in a public repository after 60 days without a commit.
- If you rename the repository, GitHub changes how it identifies itself. Run the `snowflake` command again,
  and for Fabric delete the `github` credential of both Entra applications first.
