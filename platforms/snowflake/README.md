# Snowflake sink

| File | What |
|---|---|
| `manifest.yml`, `sources/definitions` | The database, table, view and sink role, as a DCM project |
| `setup.sql` | The deployment roles and users, created once by `scripts/setup_cicd.py snowflake` |
| `sink.sh` | Stores what is in the topic, then exits |

**[The pipeline](../../docs/cicd.md) does everything below.** By hand, after that setup:

```bash
cd platforms/snowflake
export SNOWFLAKE_ROLE=ORDERS_DEPLOY_PRODUCTION   # SYSADMIN holds this role
snow dcm create --target PRODUCTION --if-not-exists
snow dcm plan --target PRODUCTION       # shows what would change
snow dcm deploy --target PRODUCTION
unset SNOWFLAKE_ROLE && cd ../..         # everything below runs from the repository root
```

For a sink that keeps running, make a key pair, give its public half to `ORDERS_SINK_SVC_PRODUCTION`,
copy `profile.json.example` to `profile.json` and fill it in. `RSA_PUBLIC_KEY` holds the key the pipeline uses, so
use `RSA_PUBLIC_KEY_2` to keep both:

```bash
openssl genrsa 2048 | openssl pkcs8 -topk8 -nocrypt -inform PEM -out platforms/snowflake/rsa_key.p8
openssl rsa -in platforms/snowflake/rsa_key.p8 -pubout | grep -v "PUBLIC KEY" | tr -d '\n'
snow sql --role ACCOUNTADMIN \
  -q "ALTER USER ORDERS_SINK_SVC_PRODUCTION SET RSA_PUBLIC_KEY_2 = '<public key>'"
```

```bash
pip install -e ".[snowflake]"
export SNOWFLAKE_DATABASE=EVENTS SNOWFLAKE_SCHEMA=ORDERS SNOWFLAKE_TABLE=ORDERS_EVENTS
export SNOWFLAKE_PROFILE_JSON=platforms/snowflake/profile.json
python src/cli/pipeline_cli.py sink snowflake --mode kafka --metrics-port 9109
```

`profile.json` and `*.p8` are in `.gitignore`. Keep them there.

Snowflake deletes a channel, and the offset stored in it, after 30 days without use. A sink that was
off for longer resumes from its Kafka group offset instead, and can repeat rows.
`ORDERS_EVENTS_UNIQUE` hides those.

**Teardown:** `snow dcm purge --target PRODUCTION` deletes the database, its data and the sink role. Then drop
what `setup.sql` created.
