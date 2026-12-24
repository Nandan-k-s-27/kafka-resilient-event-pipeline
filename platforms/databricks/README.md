# Databricks sink

| Workspace | Path | Guarantee in `orders_events` |
|---|---|---|
| Free Edition | `databricks-files` sink writes Avro to a volume, the bundled job loads it | One row per offset |
| Paid, Kafka on your laptop | `databricks-zerobus` sink pushes rows into the table | At least once |
| Paid, Kafka reachable from Databricks | The job with `--kafka-bootstrap` | One row per offset |

Use one path per table. Always query `orders_events_unique`.

**[The pipeline](../../docs/cicd.md) does everything below for the volume path.** By hand:

```bash
cd platforms/databricks && databricks bundle deploy --target dev --var catalog=<catalog>
cd ../.. && pip install -e ".[databricks]"
```

In `dev`, Databricks prefixes names with your user name. Copy the real volume path from the output of
`databricks bundle summary`.

**Volume path:**
```bash
python src/cli/pipeline_cli.py sink databricks-files --mode kafka --linger-s 10 --batch-size 5000 \
  --volume-path /Volumes/<catalog>/<schema>/landing --drain
cd platforms/databricks && databricks bundle run ingest_orders
```
`--drain` stores what is in the topic and stops. Leave it out for a sink that keeps running, and add
`--metrics-port 9110`.

Larger batches mean fewer small files. Never delete the newest file in a `partition=N` folder: its
name is how the sink knows where to resume.

**Zerobus path:** run the job once first, because the table must exist. Then set `ZEROBUS_ENDPOINT`,
`DATABRICKS_HOST`, `ZEROBUS_TABLE_NAME`, `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET`, and run
`sink databricks-zerobus`. On Free Edition, users report that this fails with a service principal.

**Teardown:** `databricks bundle destroy`. This deletes the volume and its files too.
