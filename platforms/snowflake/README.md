# Snowflake sink

```bash
openssl genrsa 2048 | openssl pkcs8 -topk8 -nocrypt -inform PEM -out rsa_key.p8
openssl rsa -in rsa_key.p8 -pubout | grep -v "PUBLIC KEY" | tr -d '\n'   # paste into objects.sql
```

Run `objects.sql`, copy `profile.json.example` to `profile.json`, fill it in, then:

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

**Teardown:** `DROP DATABASE EVENTS; DROP USER ORDERS_SINK_SVC; DROP ROLE ORDERS_SINK;`
