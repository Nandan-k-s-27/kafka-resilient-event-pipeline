# Microsoft Fabric sink

1. Create an Eventhouse and run `tables.kql` in its database.
2. Create the Eventstream: a **custom endpoint** source routed to the `OrdersRaw` table. Build it in the
   portal, or fill in the `<...>` values in `OrdersEventstream.Eventstream/eventstream.json` and import it.
   Microsoft's docs do not show the custom endpoint source properties, so check that file against an
   export of a stream you made in the portal before you rely on it.
3. Open the source's **Kafka** tab, choose **SAS Key Authentication**, and copy the three values:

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
