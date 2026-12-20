from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from dbxdelta import HashMismatchError, StateError, pull


def actions(result) -> dict[str, str]:
    return {entry.path: entry.action for entry in result.entries}


def seed(dbx) -> None:
    dbx.put("/Reports/a.csv", b"alpha")
    dbx.put("/Reports/2026/b.csv", b"bravo")
    dbx.put("/Other/ignored.txt", b"not under the root")


def test_first_run_downloads_everything_under_the_root(dbx, tmp_path):
    seed(dbx)

    result = pull(dbx, "/Reports", tmp_path)

    assert (tmp_path / "a.csv").read_bytes() == b"alpha"
    assert (tmp_path / "2026" / "b.csv").read_bytes() == b"bravo"
    assert not (tmp_path / "ignored.txt").exists()
    assert result.full_listing
    assert actions(result) == {"/Reports/2026/b.csv": "added", "/Reports/a.csv": "added"}


def test_downloaded_file_gets_dropbox_modified_time(dbx, tmp_path):
    seed(dbx)

    pull(dbx, "/Reports", tmp_path)

    # 2026-01-02T03:04:05Z, the client_modified the fake reports.
    assert os.path.getmtime(tmp_path / "a.csv") == 1767323045


def test_manifest_records_the_run(dbx, tmp_path):
    seed(dbx)

    result = pull(dbx, "/Reports", tmp_path)

    manifest = json.loads(Path(result.manifest_path).read_text())
    assert manifest["root"] == "/Reports"
    assert manifest["counts"] == {
        "added": 2,
        "modified": 0,
        "deleted": 0,
        "unchanged": 0,
        "skipped": 0,
    }
    entry = next(e for e in manifest["entries"] if e["path"] == "/Reports/a.csv")
    assert entry["local_path"] == "a.csv"
    assert entry["size"] == 5
    assert len(entry["content_hash"]) == 64


def test_second_run_with_no_changes_downloads_nothing(dbx, tmp_path):
    seed(dbx)
    pull(dbx, "/Reports", tmp_path)
    dbx.downloads.clear()

    result = pull(dbx, "/Reports", tmp_path)

    assert result.entries == []
    assert not result.full_listing
    assert sorted(dbx.downloads) == []
    assert dbx.list_calls == 1


def test_incremental_run_fetches_only_changes(dbx, tmp_path):
    seed(dbx)
    pull(dbx, "/Reports", tmp_path)
    dbx.downloads.clear()
    dbx.put("/Reports/a.csv", b"alpha v2")
    dbx.put("/Reports/c.csv", b"charlie")

    result = pull(dbx, "/Reports", tmp_path)

    assert actions(result) == {"/Reports/a.csv": "modified", "/Reports/c.csv": "added"}
    assert sorted(dbx.downloads) == ["/reports/a.csv", "/reports/c.csv"]
    assert (tmp_path / "a.csv").read_bytes() == b"alpha v2"


def test_deletion_is_reported_but_local_file_kept_by_default(dbx, tmp_path):
    seed(dbx)
    pull(dbx, "/Reports", tmp_path)
    dbx.remove("/Reports/a.csv")

    result = pull(dbx, "/Reports", tmp_path)

    assert actions(result) == {"/Reports/a.csv": "deleted"}
    assert result.entries[0].local_removed is False
    assert (tmp_path / "a.csv").exists()


def test_delete_option_removes_local_file_and_empty_folder(dbx, tmp_path):
    seed(dbx)
    pull(dbx, "/Reports", tmp_path)
    dbx.remove("/Reports/2026/b.csv")

    result = pull(dbx, "/Reports", tmp_path, delete=True)

    assert result.entries[0].local_removed is True
    assert not (tmp_path / "2026").exists()
    assert (tmp_path / "a.csv").exists()


def test_deleted_folder_expands_to_the_files_under_it(dbx, tmp_path):
    dbx.put("/Reports/2026/b.csv", b"bravo")
    dbx.put("/Reports/2026/q1/c.csv", b"charlie")
    dbx.put("/Reports/2026-archive.csv", b"similar prefix, different file")
    pull(dbx, "/Reports", tmp_path)
    dbx.remove("/Reports/2026")

    result = pull(dbx, "/Reports", tmp_path, delete=True)

    assert actions(result) == {
        "/Reports/2026/b.csv": "deleted",
        "/Reports/2026/q1/c.csv": "deleted",
    }
    assert (tmp_path / "2026-archive.csv").exists()


def test_corrupt_download_raises_and_leaves_no_file(dbx, tmp_path):
    seed(dbx)
    dbx.corrupt_downloads = True

    with pytest.raises(HashMismatchError):
        pull(dbx, "/Reports", tmp_path)

    assert not (tmp_path / "a.csv").exists()
    assert list(tmp_path.rglob("*.part")) == []


def test_corrupt_download_does_not_replace_the_good_copy(dbx, tmp_path):
    seed(dbx)
    pull(dbx, "/Reports", tmp_path)
    dbx.put("/Reports/a.csv", b"alpha v2")
    dbx.corrupt_downloads = True

    with pytest.raises(HashMismatchError):
        pull(dbx, "/Reports", tmp_path)

    assert (tmp_path / "a.csv").read_bytes() == b"alpha"


def test_run_after_a_failure_picks_the_change_up_again(dbx, tmp_path):
    seed(dbx)
    pull(dbx, "/Reports", tmp_path)
    dbx.put("/Reports/a.csv", b"alpha v2")
    dbx.corrupt_downloads = True
    with pytest.raises(HashMismatchError):
        pull(dbx, "/Reports", tmp_path)
    dbx.corrupt_downloads = False

    result = pull(dbx, "/Reports", tmp_path)

    assert actions(result) == {"/Reports/a.csv": "modified"}
    assert (tmp_path / "a.csv").read_bytes() == b"alpha v2"


def test_expired_cursor_relists_and_reconciles(dbx, tmp_path):
    seed(dbx)
    dbx.put("/Reports/c.csv", b"charlie")
    pull(dbx, "/Reports", tmp_path)
    dbx.downloads.clear()
    dbx.put("/Reports/a.csv", b"alpha v2")
    dbx.remove("/Reports/c.csv")
    dbx.expire_cursors()

    result = pull(dbx, "/Reports", tmp_path, delete=True)

    assert result.full_listing
    assert actions(result) == {
        "/Reports/2026/b.csv": "unchanged",
        "/Reports/a.csv": "modified",
        "/Reports/c.csv": "deleted",
    }
    assert sorted(dbx.downloads) == ["/reports/a.csv"]
    assert not (tmp_path / "c.csv").exists()
    # The new cursor works: the next run is incremental and quiet.
    assert pull(dbx, "/Reports", tmp_path).entries == []


def test_dry_run_changes_nothing(dbx, tmp_path):
    seed(dbx)

    result = pull(dbx, "/Reports", tmp_path, dry_run=True)

    assert actions(result) == {"/Reports/2026/b.csv": "added", "/Reports/a.csv": "added"}
    assert result.manifest_path is None
    assert list(tmp_path.iterdir()) == []
    assert sorted(dbx.downloads) == []


def test_dry_run_does_not_consume_pending_changes(dbx, tmp_path):
    seed(dbx)
    pull(dbx, "/Reports", tmp_path)
    dbx.put("/Reports/c.csv", b"charlie")
    dbx.remove("/Reports/a.csv")

    pull(dbx, "/Reports", tmp_path, dry_run=True, delete=True)
    assert (tmp_path / "a.csv").exists()
    result = pull(dbx, "/Reports", tmp_path)

    assert actions(result) == {"/Reports/c.csv": "added", "/Reports/a.csv": "deleted"}


def test_listing_spread_over_several_pages(tmp_path):
    from conftest import FakeDropbox

    dbx = FakeDropbox(page_size=2)
    for index in range(7):
        dbx.put(f"/Reports/file{index}.csv", f"content {index}".encode())

    first = pull(dbx, "/Reports", tmp_path)
    for index in range(7, 12):
        dbx.put(f"/Reports/file{index}.csv", f"content {index}".encode())
    second = pull(dbx, "/Reports", tmp_path)

    assert first.counts["added"] == 7
    assert second.counts["added"] == 5
    assert len(list(tmp_path.glob("file*.csv"))) == 12


def test_non_downloadable_file_is_skipped(dbx, tmp_path):
    dbx.put("/Reports/plan.gdoc", b"", downloadable=False)
    dbx.put("/Reports/a.csv", b"alpha")

    result = pull(dbx, "/Reports", tmp_path)

    assert actions(result) == {"/Reports/a.csv": "added", "/Reports/plan.gdoc": "skipped"}
    assert sorted(dbx.downloads) == ["/reports/a.csv"]


def test_matching_local_file_is_adopted_without_download(dbx, tmp_path):
    seed(dbx)
    (tmp_path / "a.csv").write_bytes(b"alpha")

    result = pull(dbx, "/Reports", tmp_path)

    assert actions(result)["/Reports/a.csv"] == "unchanged"
    assert sorted(dbx.downloads) == ["/reports/2026/b.csv"]


def test_whole_account_root(dbx, tmp_path):
    seed(dbx)

    result = pull(dbx, "/", tmp_path)

    assert result.counts["added"] == 3
    assert (tmp_path / "Reports" / "2026" / "b.csv").read_bytes() == b"bravo"
    assert (tmp_path / "Other" / "ignored.txt").exists()


def test_state_for_a_different_folder_is_refused(dbx, tmp_path):
    seed(dbx)
    pull(dbx, "/Reports", tmp_path)

    with pytest.raises(StateError, match="/Reports"):
        pull(dbx, "/Other", tmp_path)


def test_state_dir_can_live_outside_the_destination(dbx, tmp_path):
    seed(dbx)
    dest, state = tmp_path / "data", tmp_path / "state"

    result = pull(dbx, "/Reports", dest, state_dir=state)

    assert sorted(p.name for p in dest.iterdir()) == ["2026", "a.csv"]
    assert (state / "state.json").exists()
    assert Path(result.manifest_path).parent == state / "manifests"
