"""Run one Athena query in the project workgroup and print the rows plus bytes scanned.

    python scripts/athena.py <workgroup> <database> "SELECT ..."

Uses the CLI credentials from the environment (make loads .env). Athena bills $5 per TB scanned with a
10 MB minimum per query, so a query on this data set costs about $0.00005.
"""

from __future__ import annotations

import sys
import time

import boto3


def main() -> None:
    workgroup, database, sql = sys.argv[1:4]
    athena = boto3.client("athena")
    qid = athena.start_query_execution(
        QueryString=sql, WorkGroup=workgroup, QueryExecutionContext={"Database": database}
    )["QueryExecutionId"]

    while True:
        execution = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
        state = execution["Status"]["State"]
        if state not in ("QUEUED", "RUNNING"):
            break
        time.sleep(1)

    scanned = execution.get("Statistics", {}).get("DataScannedInBytes", 0)
    if state != "SUCCEEDED":
        sys.exit(f"{state}: {execution['Status'].get('StateChangeReason', '')}")

    for page in athena.get_paginator("get_query_results").paginate(QueryExecutionId=qid):
        for row in page["ResultSet"]["Rows"]:
            print("\t".join(col.get("VarCharValue", "") for col in row["Data"]))
    print(f"-- {scanned / 1e6:.2f} MB scanned, query id {qid}", file=sys.stderr)


if __name__ == "__main__":
    main()
