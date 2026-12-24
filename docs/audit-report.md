# Audit report, 24 December 2026

An audit of the whole repository before its first deployment: six independent reviews (architecture, code
quality, tests, security, performance, edge cases), fixes, and a separate review of the fixes.

## Summary

- **No P0 issue** (certain loss of data in normal operation, or an exposed secret) was found.
- **Two P1 issues** were found and fixed. One poison event above about 700 KB stopped a partition for good,
  and `sink --drain`, which every hourly production run uses, never ended while events kept arriving.
- All P2 issues are fixed except one, which is documented as a limit.
- All six live drills and the benchmark pass on the fixed code, on a real three-broker cluster.
- The cloud sinks and workflows have never run against real Snowflake, Databricks or Fabric.

| Severity | Meaning | Confirmed | Fixed | Open |
|---|---|---|---|---|
| P0 | Data loss in normal operation, exposed secret | 0 | 0 | 0 |
| P1 | A realistic event stops the pipeline | 2 | 2 | 0 |
| P2 | Loss, wrong result or outage under a fault or a mistake | 24 | 23 | 1 |
| P3 | Limited effect, or a workaround exists | 26 | 24 | 2 |

P4 items (small clean-ups) were fixed only where the code was being changed anyway.

## P1 and P2 issues fixed

Each has a regression test that failed before the fix, unless the last column says otherwise.

| Issue | Effect | Fix | Test |
|---|---|---|---|
| Poison event too large for the DLQ (P1) | The consumer crashed on it for ever | The DLQ keeps the first 1 KB, the size and the original offset | `test_a_poison_event_too_big_for_the_dlq…` |
| `--drain` never ended with a live producer (P1) | Hourly jobs would run until killed | It stops at the end the topic had at the start | `test_drain_ends_while_events_keep_arriving` |
| Late event lost from the late topic after a crash | One event missing there | It is published again on redelivery | `test_late_event_reaches_the_late_topic…` |
| Stale watermark after a partition moved | Late events accepted as on time | The stored watermark is read for each batch | `test_consumer_that_takes_over…` |
| Offset commit refused during a rebalance | The consumer exited | Skipped; the events come again | `test_a_commit_refused_by_a_rebalance…` |
| Last offset commit missed | Drain hung; false lag and false `DATA LOSS` | The sink tracks its own position and retries the commit | `test_drain_ends_when_the_last_offset_commit…` |
| Schema that is not Avro | Crash loop | Dead-lettered | `test_a_schema_that_is_not_avro…` |
| Core and cloud sinks judged future events differently | Different contents, and a crash on odd timestamps | One shared rule | `test_core_and_cloud_agree…` |
| Postgres password in error messages | Leaked to logs and webhooks | The string is checked first and never shown | `test_a_bad_connection_string…` |
| Registry password only possible inside the URL | Leaked in errors | Separate variables; a password in the URL is stripped before use | `test_registry_credentials…` |
| Avro events read without a registry | Could never be replayed | Decoded again at replay | `test_avro_events_read_without_a_registry…` |
| Runbook: recovery steps incomplete | Following them lost or hid events | Rewritten | Documentation |
| `--mode Kafka` silently meant `local` | Commands seemed to work and did nothing | Refused | `test_a_mistyped_mode_is_refused` |
| DLQ repair replaced real customer ids | Wrong data | Only a missing id is filled in | `test_repair_never_replaces…` |
| `reconcile` reported errors after 7 days | A false alarm for every healthy table | Rows older than the topic are left out | `test_reconcile_ignores_rows…` |
| Cloud sink exited in a long outage | It should retry for ever | It keeps polling, and bounds the time spent writing | `test_one_dead_partition…`, `test_a_write_longer…` |
| No network timeout for Postgres | Minutes of silence before an error | 10-second limits, which the connection string can override | `test_a_network_that_goes_silent…` |
| Expired events missed on the first poll | A silent gap | Checked before the first commit | `test_expired_events_are_reported…` |
| Rejected Snowflake row missed after a lost confirmation | A silent gap | The error count from before the write is kept | `test_a_rejected_row_stops_the_sink…` |
| Tests did not notice when most command-line behaviour was broken on purpose | Regressions could ship | 105 new tests | See [Tests](#tests) |

The P3 fixes cover replay limits and patch files, `inspect`, `seek`, JSONL input, tie-breaking between equal
versions, freshness checks, retries that were not logged, metrics server time-outs and smaller documentation errors.

## Deployment setup issues fixed

All are in `.github/`, `databricks.yml` and `scripts/`, and all have a test in `tests/test_platforms.py`. They
were fixed last, after the independent review, so nobody else has reviewed them. The tests use stand-ins: the
workflows have not run on GitHub, and the setup commands have not run against a real account.

| Issue | Severity | Fix |
|---|---|---|
| Hourly production runs used the newest `main`, even if its verification had failed or not finished | P2 | They use the commit that was last deployed |
| Production jobs installed packages without pinned versions, while holding credentials | P2 | Lock files with hashes, the same in staging and production |
| The production Databricks bundle was stored in `/Workspace/Shared`, where other workspace users may change it | P2 | It is in the home folder of the deploying service principal |
| Running the setup again left the old Databricks secret valid | P2 | Older secrets are revoked once the new one is stored |
| The CI step for transitive compatibility compared version 2 with itself, so an edit to it passed | P2 | Schemas are compared with the ones on `main` |
| An hourly run could cancel a waiting deployment | P3 | Both wait in one queue (`queue: max`) |
| The Fabric setup adopted any Entra application with the expected name | P3 | It stops unless the application trusts this repository, or you pass `--reuse-existing` |

The setup and the workflows now also pass a user name and password for the Schema Registry.

## Rejected or accepted as they are

- **SQL built with f-strings** (8 scanner findings): only parameter placeholders are inserted, never values.
- **`database is locked`** when two consumers share one SQLite file: SQLite is the fallback for one process.
- **Topic deleted and created again under the same name** (P2, open): sinks that store their own offset skip
  its first events. Documented as a limit, because detecting it needs topic ids.
- **Late topic with fewer partitions than the main one** (P3, open): the README says to create them equal.
- **The built-in schema checker ignores logical types** (P3, open): the Schema Registry checks them.

## Tests

| | Before | After |
|---|---|---|
| Automated tests, with Postgres | 92 passed | 197 passed |
| `ruff` | Clean | Clean |
| `mypy` on the pipeline (not part of CI) | 14 typing errors | 11, none new |
| Known vulnerabilities in locked packages | 0 | 0, packages unchanged |
| Compose, Prometheus and Alertmanager checks | Pass | Pass |
| Breaking schema refused | Yes | Yes |

**Live drills and benchmark: all pass**, on 24 December 2026, in [this run](https://github.com/Nandan-k-s-27/kafka-resilient-event-pipeline/actions/runs/51505975857)
on one of GitHub's computers. Every event was stored, compared offset by offset.

The first run on the fixed code failed, and found a bug that one of the fixes had introduced. When one process
drained a cloud sink twice, the second drain stopped where the first had ended, and 14,500 benchmark events were
not stored. The command line drains once per process and was not affected. It is fixed, with a test
(`test_every_drain_goes_to_the_new_end_of_the_topic`), and the run was repeated from the start.

The container image was built from the fixed code. In the pull request it consumed from the live cluster, stored
every event and stopped cleanly.

**Review of the fixes.** A reviewer who did not write the fixes approved most of them, rejected the DLQ
replay changes and found six defects, none above P3. All six were fixed and approved in a second review, which
found one more P4 (a drain that could wait for ever after a rebalance). That one is fixed with a test, but no
third review took place. The reviewer also removed 19 fixes one at a time. Nine removals went unnoticed at first; now a
test fails for each. One P4 gap stays open: if the lag check fails at the very moment a partition is
assigned, events that expired before that moment are not reported.

## Remaining risks

1. **The real cloud services.** The stand-ins copy the documented behaviour of the vendors' SDKs. Only a real run
   shows whether that is right. Start with the staging copies described in [`cicd.md`](cicd.md).
2. **The deployment fixes** have had no independent review. Their workflows are switched off, so on GitHub they
   were only checked for errors, never run.
3. **Not tested:** a real network partition between brokers, retention on a live broker, Fabric's query output, and
   load beyond what one computer can produce.

No audit proves that software has no bugs. This one shows what was checked, and how.

## Verdict

**APPROVED WITH RISKS.** The core pipeline (Kafka to Postgres) is ready to deploy. The cloud sinks are ready for
staging, and for production once a staging run against the real service has passed. The risks are listed above.
