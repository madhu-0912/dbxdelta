# Examples

| File | What it shows |
|---|---|
| [cron_pull.py](cron_pull.py) | Pull to a local folder on a schedule and act only on files that changed. |
| [dropbox_to_s3.py](dropbox_to_s3.py) | Copy changes from Dropbox straight into an S3 bucket, with state kept in the bucket. |
| [airflow_dag.py](airflow_dag.py) | An hourly Airflow DAG that pulls changes and fans out one task per new file. |

Each needs Dropbox credentials in the environment; see
[Credentials](../README.md#credentials).

`cron_pull.py` and `dropbox_to_s3.py` are run by the test suite against a
simulated Dropbox. `airflow_dag.py` has been checked to build a valid DAG under
Airflow 3, but has not been run on a live Airflow deployment.
