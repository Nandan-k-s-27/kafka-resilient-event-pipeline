# Microsoft Fabric sink

| Folder | What |
|---|---|
| `OrdersEventhouse.Eventhouse` | The Eventhouse, its `Orders` database, the `OrdersRaw` table and the `OrdersUnique` view |
| `OrdersEventstream.Eventstream` | A custom endpoint that speaks Kafka, routed to `OrdersRaw` |

**[The pipeline](../../docs/cicd.md) does everything below.** By hand, after `az login`:

```bash
pip install -e ".[fabric]"
export FABRIC_CAPACITY_ID=<id>     # only to create the workspace
python platforms/fabric/fabric.py deploy --workspace orders-events
python platforms/fabric/fabric.py sink --workspace orders-events     # stores what is in the topic, then exits
```

For a sink that keeps running, open the source's **Kafka** tab in the portal, choose **SAS Key
Authentication**, and copy the three values:

```bash
export FABRIC_BOOTSTRAP_SERVERS='<bootstrap server>' FABRIC_ENTITY='<topic name>'
export FABRIC_CONNECTION_STRING='<connection string-primary key>'
python src/cli/pipeline_cli.py sink fabric --mode kafka --metrics-port 9111
```

Prefer Microsoft Entra authentication where you can. If you use the SAS key, keep it in Key Vault.

**Check deduplication:** run the sink, then replay with
`python src/cli/pipeline_cli.py seek --mode kafka --group-id orders-sink-fabric --offset 0` (stop the sink
first) and start it again. `OrdersRaw | count` doubles; `OrdersUnique | count` does not change.

**Teardown:** stop the Eventstream and pause any paid capacity.
