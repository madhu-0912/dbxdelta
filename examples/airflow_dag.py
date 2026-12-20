"""An Airflow DAG that ingests a Dropbox folder incrementally every hour.

The first task pulls what changed into object storage and returns the list of
new or changed files. The second task is mapped over that list, so each file
is processed by its own task instance.

Set DROPBOX_APP_KEY and DROPBOX_REFRESH_TOKEN in the worker environment, and
install `dbxdelta[s3]` in it.
"""

from __future__ import annotations

from datetime import datetime

try:  # Airflow 3
    from airflow.sdk import dag, task
except ImportError:  # Airflow 2
    from airflow.decorators import dag, task

DROPBOX_FOLDER = "/Reports"
DESTINATION = "s3://my-bucket/landing/reports"


@dag(
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    # State lives at the destination and is not locked there, so never let two
    # runs overlap.
    max_active_runs=1,
    tags=["dropbox", "ingestion"],
)
def dropbox_ingest():
    @task
    def pull_changes() -> list[str]:
        from dbxdelta import client_from_env, pull

        result = pull(client_from_env(), DROPBOX_FOLDER, DESTINATION)
        return [
            f"{DESTINATION}/{entry.local_path}"
            for entry in result.entries
            if entry.action in ("added", "modified")
        ]

    @task
    def process(url: str) -> None:
        print(f"processing {url}")

    process.expand(url=pull_changes())


dropbox_ingest()
