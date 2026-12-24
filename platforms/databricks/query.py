"""Run the SQL on stdin in a Databricks warehouse. Fails if it returns rows.

    python src/cli/pipeline_cli.py reconcile --mode kafka --table c.s.orders_events | python query.py
"""

from __future__ import annotations

import os
import sys
import time

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState


def main() -> None:
    api = WorkspaceClient().statement_execution
    result = api.execute_statement(
        statement=sys.stdin.read().strip().rstrip(";"), warehouse_id=os.environ["DATABRICKS_WAREHOUSE_ID"]
    )
    deadline = time.monotonic() + 300
    while result.status.state in (StatementState.PENDING, StatementState.RUNNING):
        if time.monotonic() > deadline:
            raise SystemExit("The query did not finish in 5 minutes")
        time.sleep(2)
        result = api.get_statement(result.statement_id)
    if result.status.state is not StatementState.SUCCEEDED:
        raise SystemExit(f"The query failed: {result.status}")
    if result.manifest.total_row_count:
        raise SystemExit(f"The destination does not match the topic: {result.result.data_array}")
    print("The destination matches the topic")


if __name__ == "__main__":
    main()
