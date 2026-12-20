"""Copy what changed in a Dropbox folder into an S3 bucket.

    pip install "dbxdelta[s3]"

The cursor and run manifests are stored in the bucket under `.dbxdelta/`, so
this works from a machine with no disk of its own (a container, a CI job, a
serverless task) and still transfers only what changed since the last run.

AWS credentials come from the usual places: environment variables, a shared
credentials file or an instance role. Swap the URL for `gs://...` with
`dbxdelta[gcs]`, or `abfs://...` with `dbxdelta[azure]`.
"""

from __future__ import annotations

import sys

from dbxdelta import FsspecStore, client_from_env, pull

DROPBOX_FOLDER = "/Reports"
DESTINATION = "s3://my-bucket/landing/reports"


def main() -> int:
    # Keyword arguments go to s3fs, for example profile="analytics".
    store = FsspecStore(DESTINATION)

    result = pull(
        client_from_env(),
        DROPBOX_FOLDER,
        store,
        delete=True,  # mirror deletions; leave out to keep deleted objects
        workers=8,
    )

    new_keys = [
        f"{DESTINATION}/{entry.local_path}"
        for entry in result.entries
        if entry.action in ("added", "modified")
    ]
    print(f"{len(new_keys)} new or changed objects, {result.downloaded_bytes:,} bytes")
    for key in new_keys:
        print(key)
    return 0


if __name__ == "__main__":
    sys.exit(main())
