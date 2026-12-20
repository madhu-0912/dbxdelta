"""Ordering within a page, retries, partial failure, locking and resume."""

from __future__ import annotations

import json
import threading

import pytest
import requests

from conftest import FakeDropbox
from dbxdelta import HashMismatchError, StoreBusyError, pull
from dbxdelta.stores import LocalStore


def actions(result) -> list[tuple[str, str]]:
    return [(entry.path, entry.action) for entry in result.entries]


def files(directory) -> dict[str, bytes]:
    return {
        path.relative_to(directory).as_posix(): path.read_bytes()
        for path in directory.rglob("*")
        if path.is_file() and ".dbxdelta" not in path.parts
    }


# --- several changes to one path inside a single page ---------------------


def test_file_added_then_deleted_in_one_page_is_never_downloaded(dbx, tmp_path):
    dbx.put("/R/keep.csv", b"keep")
    pull(dbx, "/R", tmp_path)
    dbx.downloads.clear()
    dbx.put("/R/brief.csv", b"here and gone")
    dbx.remove("/R/brief.csv")

    result = pull(dbx, "/R", tmp_path, delete=True)

    assert dbx.downloads == []
    assert result.entries == []
    assert files(tmp_path) == {"keep.csv": b"keep"}


def test_file_deleted_then_recreated_in_one_page_ends_up_present(dbx, tmp_path):
    dbx.put("/R/a.csv", b"first")
    pull(dbx, "/R", tmp_path)
    dbx.remove("/R/a.csv")
    dbx.put("/R/a.csv", b"second")

    result = pull(dbx, "/R", tmp_path, delete=True)

    assert actions(result) == [("/R/a.csv", "deleted"), ("/R/a.csv", "added")]
    assert files(tmp_path) == {"a.csv": b"second"}


def test_file_changed_twice_in_one_page_is_downloaded_once(dbx, tmp_path):
    dbx.put("/R/a.csv", b"v1")
    pull(dbx, "/R", tmp_path)
    dbx.downloads.clear()
    dbx.put("/R/a.csv", b"v2")
    dbx.put("/R/a.csv", b"v3")

    result = pull(dbx, "/R", tmp_path)

    assert dbx.downloads == ["/r/a.csv"]
    assert actions(result) == [("/R/a.csv", "modified")]
    assert files(tmp_path) == {"a.csv": b"v3"}


def test_folder_deleted_after_files_added_under_it_in_one_page(dbx, tmp_path):
    dbx.put("/R/keep.csv", b"keep")
    pull(dbx, "/R", tmp_path)
    dbx.downloads.clear()
    dbx.put("/R/tmp/x.csv", b"x")
    dbx.put("/R/tmp/deep/y.csv", b"y")
    dbx.remove("/R/tmp")

    pull(dbx, "/R", tmp_path, delete=True)

    assert dbx.downloads == []
    assert files(tmp_path) == {"keep.csv": b"keep"}


def test_folder_name_that_prefixes_a_sibling_is_not_confused(dbx, tmp_path):
    dbx.put("/R/data/x.csv", b"x")
    dbx.put("/R/data-old/y.csv", b"y")
    dbx.put("/R/data.csv", b"z")
    pull(dbx, "/R", tmp_path)
    dbx.remove("/R/data")

    pull(dbx, "/R", tmp_path, delete=True)

    assert files(tmp_path) == {"data-old/y.csv": b"y", "data.csv": b"z"}


def test_results_keep_listing_order_with_many_workers(tmp_path):
    dbx = FakeDropbox()
    names = [f"/R/f{index:03}.csv" for index in range(60)]
    for name in names:
        dbx.put(name, name.encode())

    result = pull(dbx, "/R", tmp_path, workers=8)

    assert [entry.path for entry in result.entries] == sorted(names)


# --- retries ----------------------------------------------------------------


def test_dropped_connection_is_retried(dbx, tmp_path, no_backoff):
    dbx.put("/R/a.csv", b"alpha")
    dbx.failures["/r/a.csv"] = 2

    result = pull(dbx, "/R", tmp_path)

    assert files(tmp_path) == {"a.csv": b"alpha"}
    assert dbx.downloads == ["/r/a.csv"] * 3
    assert no_backoff == [1.0, 2.0]
    assert result.downloaded_files == 1


def test_retries_are_bounded(dbx, tmp_path, no_backoff):
    dbx.put("/R/a.csv", b"alpha")
    dbx.failures["/r/a.csv"] = 100

    with pytest.raises(requests.exceptions.ConnectionError):
        pull(dbx, "/R", tmp_path, retries=2)

    assert len(dbx.downloads) == 3
    assert no_backoff == [1.0, 2.0]


def test_retries_zero_fails_on_the_first_fault(dbx, tmp_path):
    dbx.put("/R/a.csv", b"alpha")
    dbx.failures["/r/a.csv"] = 1

    with pytest.raises(requests.exceptions.ConnectionError):
        pull(dbx, "/R", tmp_path, retries=0)

    assert len(dbx.downloads) == 1


def test_damaged_download_is_retried_then_reported(dbx, tmp_path):
    dbx.put("/R/a.csv", b"alpha")
    dbx.corrupt_downloads = True

    with pytest.raises(HashMismatchError):
        pull(dbx, "/R", tmp_path, retries=2)

    assert len(dbx.downloads) == 3
    assert files(tmp_path) == {}


def test_backoff_is_capped(dbx, tmp_path, no_backoff):
    dbx.put("/R/a.csv", b"alpha")
    dbx.failures["/r/a.csv"] = 8

    pull(dbx, "/R", tmp_path, retries=8)

    assert no_backoff == [1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0, 30.0]


def test_file_deleted_between_listing_and_download_is_skipped(dbx, tmp_path):
    dbx.put("/R/a.csv", b"alpha")
    dbx.put("/R/gone.csv", b"gone")
    dbx.vanished.add("/r/gone.csv")

    result = pull(dbx, "/R", tmp_path)

    assert dict(actions(result)) == {"/R/a.csv": "added", "/R/gone.csv": "skipped"}
    assert files(tmp_path) == {"a.csv": b"alpha"}
    # The run completed, so the cursor moved on and nothing is replayed.
    assert pull(dbx, "/R", tmp_path).entries == []


# --- failure part-way through ----------------------------------------------


@pytest.mark.parametrize("workers", [1, 4])
def test_failed_run_keeps_finished_files_and_next_run_completes(tmp_path, workers):
    dbx = FakeDropbox()
    for index in range(20):
        dbx.put(f"/R/f{index:02}.csv", f"content {index}".encode())
    dbx.failures["/r/f10.csv"] = -1

    with pytest.raises(requests.exceptions.ConnectionError):
        pull(dbx, "/R", tmp_path, workers=workers, retries=1)

    state = json.loads((tmp_path / ".dbxdelta" / "state.json").read_text())
    assert state["cursor"] is None
    assert "/r/f10.csv" not in state["files"]
    assert set(files(tmp_path)) == {record["path"] for record in state["files"].values()}
    assert list(tmp_path.rglob("*.part")) == []

    dbx.failures.clear()
    result = pull(dbx, "/R", tmp_path, workers=workers)

    assert len(files(tmp_path)) == 20
    assert result.counts["added"] + result.counts["unchanged"] == 20
    assert pull(dbx, "/R", tmp_path).entries == []


def test_failure_in_a_later_page_resumes_from_the_last_good_page(tmp_path):
    dbx = FakeDropbox(page_size=5)
    for index in range(20):
        dbx.put(f"/R/f{index:02}.csv", f"content {index}".encode())
    dbx.failures["/r/f17.csv"] = -1

    with pytest.raises(requests.exceptions.ConnectionError):
        pull(dbx, "/R", tmp_path, workers=1, retries=0)

    dbx.failures.clear()
    dbx.downloads.clear()
    pull(dbx, "/R", tmp_path, workers=1)

    # Pages before the failing one are not listed or downloaded again.
    assert dbx.list_calls == 1
    assert all(path >= "/r/f14.csv" for path in dbx.downloads)
    assert len(files(tmp_path)) == 20


def test_failure_during_remote_run_does_not_reupload_finished_objects(tmp_path):
    import uuid

    import fsspec

    url = f"memory://dbxdelta-{uuid.uuid4().hex}/out"
    dbx = FakeDropbox()
    for index in range(10):
        dbx.put(f"/R/f{index}.csv", f"content {index}".encode())
    dbx.failures["/r/f9.csv"] = -1
    with pytest.raises(requests.exceptions.ConnectionError):
        pull(dbx, "/R", url, workers=1, retries=0)

    dbx.failures.clear()
    dbx.downloads.clear()
    pull(dbx, "/R", url, workers=1)

    assert dbx.downloads == ["/r/f9.csv"]
    stored = fsspec.filesystem("memory").find(url.removeprefix("memory:/"))
    assert sum(1 for path in stored if "/.dbxdelta/" not in path) == 10


def test_state_file_is_never_left_half_written(dbx, tmp_path):
    dbx.put("/R/a.csv", b"alpha")
    pull(dbx, "/R", tmp_path)

    state_dir = tmp_path / ".dbxdelta"
    json.loads((state_dir / "state.json").read_text())
    assert not list(state_dir.glob("*.tmp"))


# --- one run at a time ------------------------------------------------------


def test_second_run_on_the_same_destination_is_refused(dbx, tmp_path):
    dbx.put("/R/a.csv", b"alpha")

    with LocalStore(tmp_path / ".dbxdelta").lock():
        with pytest.raises(StoreBusyError):
            pull(dbx, "/R", tmp_path)

    assert pull(dbx, "/R", tmp_path).counts["added"] == 1


def test_dry_run_is_allowed_while_another_run_holds_the_lock(dbx, tmp_path):
    dbx.put("/R/a.csv", b"alpha")

    with LocalStore(tmp_path / ".dbxdelta").lock():
        result = pull(dbx, "/R", tmp_path, dry_run=True)

    assert result.counts["added"] == 1


def test_lock_is_released_after_a_failed_run(dbx, tmp_path):
    dbx.put("/R/a.csv", b"alpha")
    dbx.failures["/r/a.csv"] = -1
    with pytest.raises(requests.exceptions.ConnectionError):
        pull(dbx, "/R", tmp_path, retries=0)
    dbx.failures.clear()

    assert pull(dbx, "/R", tmp_path).counts["added"] == 1


# --- concurrency ------------------------------------------------------------


def test_transfers_run_concurrently_up_to_the_worker_limit(tmp_path):
    dbx = FakeDropbox()
    dbx.latency = 0.02
    for index in range(24):
        dbx.put(f"/R/f{index:02}.csv", b"x" * 100)

    pull(dbx, "/R", tmp_path, workers=4)

    assert 2 <= dbx.max_in_flight <= 4


def test_one_worker_never_overlaps_transfers(tmp_path):
    dbx = FakeDropbox()
    dbx.latency = 0.005
    for index in range(6):
        dbx.put(f"/R/f{index}.csv", b"x")

    pull(dbx, "/R", tmp_path, workers=1)

    assert dbx.max_in_flight == 1


def test_no_worker_threads_are_left_running(dbx, tmp_path):
    for index in range(10):
        dbx.put(f"/R/f{index}.csv", b"x")

    pull(dbx, "/R", tmp_path, workers=4)

    assert not [t for t in threading.enumerate() if t.name.startswith("dbxdelta")]


@pytest.mark.parametrize(("workers", "retries"), [(0, 3), (-1, 3), (4, -1)])
def test_invalid_tuning_values_are_rejected(dbx, tmp_path, workers, retries):
    with pytest.raises(ValueError):
        pull(dbx, "/R", tmp_path, workers=workers, retries=retries)


# --- a name changing between file and folder -------------------------------


@pytest.mark.parametrize("delete", [False, True])
@pytest.mark.parametrize("expire", [False, True])
def test_file_replaced_by_a_folder_of_the_same_name(dbx, tmp_path, delete, expire):
    dbx.put("/R/thing", b"a file")
    pull(dbx, "/R", tmp_path)
    dbx.remove("/R/thing")
    dbx.put("/R/thing/inside.csv", b"now a folder")
    if expire:
        dbx.expire_cursors()

    result = pull(dbx, "/R", tmp_path, delete=delete)

    assert files(tmp_path) == {"thing/inside.csv": b"now a folder"}
    assert sorted(actions(result)) == [("/R/thing", "deleted"), ("/R/thing/inside.csv", "added")]
    assert pull(dbx, "/R", tmp_path).entries == []


@pytest.mark.parametrize("delete", [False, True])
@pytest.mark.parametrize("expire", [False, True])
def test_folder_replaced_by_a_file_of_the_same_name(dbx, tmp_path, delete, expire):
    dbx.put("/R/thing/one.csv", b"1")
    dbx.put("/R/thing/deep/two.csv", b"2")
    pull(dbx, "/R", tmp_path)
    dbx.remove("/R/thing")
    dbx.put("/R/thing", b"now a file")
    if expire:
        dbx.expire_cursors()

    pull(dbx, "/R", tmp_path, delete=delete)

    assert files(tmp_path) == {"thing": b"now a file"}
    assert pull(dbx, "/R", tmp_path).entries == []


def test_untracked_local_file_in_the_way_is_reported_not_deleted(dbx, tmp_path):
    from dbxdelta import StoreError

    (tmp_path / "thing").write_bytes(b"mine, not from Dropbox")
    dbx.put("/R/thing/inside.csv", b"x")

    with pytest.raises(StoreError, match="a file is in the way"):
        pull(dbx, "/R", tmp_path)

    assert (tmp_path / "thing").read_bytes() == b"mine, not from Dropbox"


def test_untracked_local_folder_in_the_way_is_reported_not_deleted(dbx, tmp_path):
    from dbxdelta import StoreError

    (tmp_path / "thing").mkdir()
    (tmp_path / "thing" / "mine.txt").write_bytes(b"mine")
    dbx.put("/R/thing", b"x")

    with pytest.raises(StoreError, match="not empty"):
        pull(dbx, "/R", tmp_path)

    assert (tmp_path / "thing" / "mine.txt").read_bytes() == b"mine"
