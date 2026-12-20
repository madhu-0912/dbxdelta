"""Pulling into fsspec destinations, using fsspec's in-memory and local filesystems."""

from __future__ import annotations

import json
import uuid

import fsspec
import pytest

from dbxdelta import FsspecStore, HashMismatchError, LocalStore, StoreError, pull
from dbxdelta.stores import open_store


@pytest.fixture
def url() -> str:
    # fsspec's memory filesystem is shared by the whole process.
    return f"memory://dbxdelta-{uuid.uuid4().hex}/landing"


@pytest.fixture
def mem():
    return fsspec.filesystem("memory")


def objects(mem, url: str) -> dict[str, bytes]:
    root = url.removeprefix("memory:/")
    found = {}
    for path in mem.find(root):
        relative = path.removeprefix(root + "/")
        if not relative.startswith(".dbxdelta/"):
            found[relative] = mem.cat_file(path)
    return found


def actions(result) -> dict[str, str]:
    return {entry.path: entry.action for entry in result.entries}


def seed(dbx) -> None:
    dbx.put("/Reports/a.csv", b"alpha")
    dbx.put("/Reports/2026/b.csv", b"bravo")


def test_first_run_uploads_everything(dbx, url, mem):
    seed(dbx)

    result = pull(dbx, "/Reports", url)

    assert objects(mem, url) == {"a.csv": b"alpha", "2026/b.csv": b"bravo"}
    assert result.destination == url
    assert result.counts["added"] == 2


def test_state_and_manifest_live_in_the_destination(dbx, url, mem):
    seed(dbx)

    result = pull(dbx, "/Reports", url)

    assert result.manifest_path.startswith(f"{url}/.dbxdelta/manifests/run-")
    root = url.removeprefix("memory:/")
    state = json.loads(mem.cat_file(f"{root}/.dbxdelta/state.json"))
    assert state["root"] == "/Reports"
    assert sorted(state["files"]) == ["/reports/2026/b.csv", "/reports/a.csv"]
    manifest = json.loads(mem.cat_file(result.manifest_path.removeprefix("memory:/")))
    assert manifest["counts"]["added"] == 2


def test_second_run_is_incremental_from_remote_state(dbx, url, mem):
    seed(dbx)
    pull(dbx, "/Reports", url)
    dbx.downloads.clear()
    dbx.put("/Reports/a.csv", b"alpha v2")
    dbx.put("/Reports/c.csv", b"charlie")

    result = pull(dbx, "/Reports", url)

    assert actions(result) == {"/Reports/a.csv": "modified", "/Reports/c.csv": "added"}
    assert sorted(dbx.downloads) == ["/reports/a.csv", "/reports/c.csv"]
    assert dbx.list_calls == 1
    assert objects(mem, url)["a.csv"] == b"alpha v2"


def test_delete_option_removes_the_object(dbx, url, mem):
    seed(dbx)
    pull(dbx, "/Reports", url)
    dbx.remove("/Reports/2026")

    kept = pull(dbx, "/Reports", url, dry_run=True, delete=True)
    assert "2026/b.csv" in objects(mem, url)
    result = pull(dbx, "/Reports", url, delete=True)

    assert actions(kept) == actions(result) == {"/Reports/2026/b.csv": "deleted"}
    assert result.entries[0].local_removed is True
    assert objects(mem, url) == {"a.csv": b"alpha"}


def test_corrupt_download_is_never_uploaded(dbx, url, mem):
    seed(dbx)
    pull(dbx, "/Reports", url)
    dbx.put("/Reports/a.csv", b"alpha v2")
    dbx.corrupt_downloads = True

    with pytest.raises(HashMismatchError):
        pull(dbx, "/Reports", url)

    assert objects(mem, url)["a.csv"] == b"alpha"


def test_expired_cursor_does_not_reupload_unchanged_objects(dbx, url, mem):
    seed(dbx)
    pull(dbx, "/Reports", url)
    dbx.downloads.clear()
    dbx.put("/Reports/a.csv", b"alpha v2")
    dbx.expire_cursors()

    result = pull(dbx, "/Reports", url)

    assert actions(result) == {"/Reports/2026/b.csv": "unchanged", "/Reports/a.csv": "modified"}
    assert sorted(dbx.downloads) == ["/reports/a.csv"]


def test_object_missing_from_the_destination_is_restored_on_relisting(dbx, url, mem):
    seed(dbx)
    pull(dbx, "/Reports", url)
    mem.rm_file(url.removeprefix("memory:/") + "/a.csv")
    dbx.expire_cursors()

    pull(dbx, "/Reports", url)

    assert objects(mem, url)["a.csv"] == b"alpha"


def test_local_state_dir_with_remote_destination(dbx, url, mem, tmp_path):
    seed(dbx)

    result = pull(dbx, "/Reports", url, state_dir=tmp_path)
    again = pull(dbx, "/Reports", url, state_dir=tmp_path)

    assert (tmp_path / "state.json").exists()
    assert result.manifest_path.startswith(str(tmp_path))
    assert again.entries == []
    assert not mem.exists(url.removeprefix("memory:/") + "/.dbxdelta")


def test_staged_temporary_files_are_cleaned_up(dbx, url, monkeypatch, tmp_path):
    monkeypatch.setattr("tempfile.tempdir", str(tmp_path))
    seed(dbx)

    pull(dbx, "/Reports", url)

    assert list(tmp_path.iterdir()) == []


def test_file_url_destination(dbx, tmp_path):
    seed(dbx)

    url = (tmp_path / "out").as_uri()
    pull(dbx, "/Reports", url)
    result = pull(dbx, "/Reports", url)

    assert (tmp_path / "out" / "2026" / "b.csv").read_bytes() == b"bravo"
    assert result.entries == []


def test_open_store_picks_the_store_from_the_destination(tmp_path):
    assert isinstance(open_store(tmp_path), LocalStore)
    assert isinstance(open_store(str(tmp_path)), LocalStore)
    assert isinstance(open_store("memory://bucket/prefix"), FsspecStore)
    store = LocalStore(tmp_path)
    assert open_store(store) is store


def test_unknown_url_scheme_is_a_store_error():
    with pytest.raises(StoreError, match="nosuchscheme"):
        open_store("nosuchscheme://bucket/prefix")
