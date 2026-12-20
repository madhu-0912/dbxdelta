"""Pulling into S3 through s3fs, against a local S3 emulator (moto).

This exercises the real s3fs and botocore code over HTTP. It is not Amazon S3:
it shows the S3 API calls dbxdelta makes are right, not how the service
behaves under load or with real credentials.
"""

from __future__ import annotations

import json
import random
import socket
import uuid

import pytest
import requests

from conftest import FakeDropbox
from dbxdelta import FsspecStore, pull

boto3 = pytest.importorskip("boto3")
pytest.importorskip("s3fs")
moto_server = pytest.importorskip("moto.server")

CREDENTIALS = {"aws_access_key_id": "testing", "aws_secret_access_key": "testing"}


@pytest.fixture(scope="module")
def endpoint():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    server = moto_server.ThreadedMotoServer(ip_address="127.0.0.1", port=port, verbose=False)
    server.start()
    yield f"http://127.0.0.1:{port}"
    server.stop()


@pytest.fixture
def s3(endpoint):
    return boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1", **CREDENTIALS)


@pytest.fixture
def bucket(s3) -> str:
    name = f"dbxdelta-{uuid.uuid4().hex[:12]}"
    s3.create_bucket(Bucket=name)
    return name


def store(endpoint: str, url: str) -> FsspecStore:
    # A fresh, uncached filesystem each time, as a new process would have.
    return FsspecStore(
        url,
        key="testing",
        secret="testing",
        client_kwargs={"endpoint_url": endpoint, "region_name": "us-east-1"},
        skip_instance_cache=True,
    )


def objects(s3, bucket: str, prefix: str = "") -> dict[str, bytes]:
    """Read the bucket with boto3, independently of s3fs."""
    found = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            key = item["Key"].removeprefix(prefix)
            if ".dbxdelta/" not in key:
                found[key] = s3.get_object(Bucket=bucket, Key=item["Key"])["Body"].read()
    return found


def seed(dbx) -> None:
    dbx.put("/R/a.csv", b"alpha")
    dbx.put("/R/2026/b.csv", b"bravo")
    dbx.put("/R/Résumé final.pdf", b"unicode and spaces")


def test_first_pull_writes_objects_state_and_manifest(dbx, s3, bucket, endpoint):
    seed(dbx)
    url = f"s3://{bucket}/landing"

    result = pull(dbx, "/R", store(endpoint, url))

    assert objects(s3, bucket, "landing/") == {
        "a.csv": b"alpha",
        "2026/b.csv": b"bravo",
        "Résumé final.pdf": b"unicode and spaces",
    }
    state = json.loads(
        s3.get_object(Bucket=bucket, Key="landing/.dbxdelta/state.json")["Body"].read()
    )
    assert len(state["files"]) == 3
    assert result.manifest_path.startswith(f"{url}/.dbxdelta/manifests/run-")
    manifest_key = result.manifest_path.removeprefix(f"s3://{bucket}/")
    manifest = json.loads(s3.get_object(Bucket=bucket, Key=manifest_key)["Body"].read())
    assert manifest["counts"]["added"] == 3


def test_later_pulls_are_incremental_across_fresh_connections(dbx, s3, bucket, endpoint):
    seed(dbx)
    url = f"s3://{bucket}/landing"
    pull(dbx, "/R", store(endpoint, url))
    dbx.downloads.clear()

    quiet = pull(dbx, "/R", store(endpoint, url))
    dbx.put("/R/a.csv", b"alpha v2")
    dbx.put("/R/new/c.csv", b"charlie")
    dbx.remove("/R/2026")
    changed = pull(dbx, "/R", store(endpoint, url), delete=True)

    assert quiet.entries == []
    assert dbx.list_calls == 1
    assert sorted(dbx.downloads) == ["/r/a.csv", "/r/new/c.csv"]
    assert changed.counts == {"added": 1, "modified": 1, "deleted": 1, "unchanged": 0, "skipped": 0}
    assert objects(s3, bucket, "landing/") == {
        "a.csv": b"alpha v2",
        "new/c.csv": b"charlie",
        "Résumé final.pdf": b"unicode and spaces",
    }


def test_destination_at_the_bucket_root_and_deleting_everything(dbx, s3, bucket, endpoint):
    seed(dbx)
    url = f"s3://{bucket}"
    pull(dbx, "/R", store(endpoint, url))
    for name in ["/R/a.csv", "/R/2026", "/R/Résumé final.pdf"]:
        dbx.remove(name)

    pull(dbx, "/R", store(endpoint, url), delete=True)

    assert objects(s3, bucket) == {}
    # Removing the last object must not remove the bucket.
    s3.head_bucket(Bucket=bucket)
    dbx.put("/R/back.csv", b"back")
    pull(dbx, "/R", store(endpoint, url))
    assert objects(s3, bucket) == {"back.csv": b"back"}


def test_file_spanning_several_hash_blocks(dbx, s3, bucket, endpoint):
    data = random.Random(1).randbytes(9 * 1024 * 1024 + 123)
    dbx.put("/R/big.bin", data)

    result = pull(dbx, "/R", store(endpoint, f"s3://{bucket}/big"))

    assert objects(s3, bucket, "big/") == {"big.bin": data}
    assert result.downloaded_bytes == len(data)


def test_failed_run_resumes_without_reuploading(s3, bucket, endpoint):
    dbx = FakeDropbox()
    for index in range(12):
        dbx.put(f"/R/f{index:02}.csv", f"content {index}".encode())
    dbx.failures["/r/f11.csv"] = -1
    url = f"s3://{bucket}/resume"
    with pytest.raises(requests.exceptions.ConnectionError):
        pull(dbx, "/R", store(endpoint, url), workers=1, retries=0)

    dbx.failures.clear()
    dbx.downloads.clear()
    pull(dbx, "/R", store(endpoint, url))

    assert dbx.downloads == ["/r/f11.csv"]
    assert len(objects(s3, bucket, "resume/")) == 12


def test_expired_cursor_restores_an_object_removed_from_the_bucket(dbx, s3, bucket, endpoint):
    seed(dbx)
    url = f"s3://{bucket}/landing"
    pull(dbx, "/R", store(endpoint, url))
    s3.delete_object(Bucket=bucket, Key="landing/a.csv")
    dbx.downloads.clear()
    dbx.expire_cursors()

    pull(dbx, "/R", store(endpoint, url))

    assert dbx.downloads == ["/r/a.csv"]
    assert objects(s3, bucket, "landing/")["a.csv"] == b"alpha"


def test_many_objects_with_parallel_uploads(s3, bucket, endpoint):
    dbx = FakeDropbox()
    wanted = {}
    for index in range(150):
        data = f"row {index}".encode()
        dbx.put(f"/R/d{index % 7}/f{index:03}.csv", data)
        wanted[f"d{index % 7}/f{index:03}.csv"] = data

    pull(dbx, "/R", store(endpoint, f"s3://{bucket}/many"), workers=8)

    assert objects(s3, bucket, "many/") == wanted


@pytest.mark.parametrize("delete", [True, False])
@pytest.mark.parametrize("seed_value", range(6))
def test_random_history_converges_on_s3(seed_value, delete, s3, bucket, endpoint):
    from test_model import expected, mutate

    rng = random.Random(1000 + seed_value)
    dbx = FakeDropbox(page_size=rng.choice([2, 7, 100]))
    url = f"s3://{bucket}/model"

    for _ in range(rng.randint(3, 6)):
        for _ in range(rng.randint(0, 12)):
            mutate(dbx, rng)
        if rng.random() < 0.2:
            dbx.expire_cursors()
        pull(dbx, "/Root", store(endpoint, url), delete=delete, workers=rng.choice([1, 4]))

        stored = {key.lower(): data for key, data in objects(s3, bucket, "model/").items()}
        wanted = expected(dbx)
        if delete:
            assert stored == wanted
        else:
            assert {name: stored.get(name) for name in wanted} == wanted
