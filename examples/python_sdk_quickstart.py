#!/usr/bin/env python3
"""Quickstart example using the official Databricks Python SDK against local sqlhoused.

Install:
    pip install databricks-sdk requests

Start sqlhoused:
    cargo run --bin sqlhoused -- init --data-dir .sqlhouse-data
    cargo run --bin sqlhoused -- serve --bind 127.0.0.1:8086 --data-dir .sqlhouse-data
"""

import os
import requests
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import Disposition, Format

HOST = os.environ.get("SQLHOUSE_ENDPOINT", "http://127.0.0.1:8086")
WAREHOUSE_ID = os.environ.get("SQLHOUSE_WAREHOUSE_ID", "local-wh-0001")
CLIENT_ID = os.environ.get("SQLHOUSE_CLIENT_ID", "sqlhouse-admin")
CLIENT_SECRET = os.environ.get("SQLHOUSE_CLIENT_SECRET", "local-admin-dev-secret")


def fetch_local_token() -> str:
    resp = requests.post(
        f"{HOST}/oidc/v1/token",
        data={
            "grant_type": "client_credentials",
            "client_id": CLIENT_ID,
            "client_secret": CLIENT_SECRET,
        },
        timeout=10,
    )
    resp.raise_for_status()
    return resp.json()["access_token"]


def main() -> None:
    token = fetch_local_token()
    w = WorkspaceClient(host=HOST, token=token)

    stmt = w.statement_execution.execute_statement(
        warehouse_id=WAREHOUSE_ID,
        catalog="workspace",
        schema="default",
        statement="FROM workspace.default.sample_events |> WHERE id >= 2 |> SELECT id, name |> ORDER BY id",
        disposition=Disposition.INLINE,
        format=Format.JSON_ARRAY,
        wait_timeout="30s",
    )
    print("State:", stmt.status.state)
    print("Rows:", stmt.result.data_array)

    # Unity Catalog Volume round-trip
    w.files.upload("/Volumes/workspace/default/sample_vol/hello.txt", b"hello from sdk", overwrite=True)
    data = w.files.download("/Volumes/workspace/default/sample_vol/hello.txt").contents.read()
    print("Volume contents:", data.decode("utf-8"))


if __name__ == "__main__":
    main()
