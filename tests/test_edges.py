"""Unusual listings, damaged state, and the remaining command-line paths."""

from __future__ import annotations

import json
from datetime import datetime

import pytest
from dropbox.exceptions import ApiError, AuthError
from dropbox.files import (
    DownloadError,
    FileMetadata,
    ListFolderContinueError,
    ListFolderResult,
    LookupError,
)

from dbxdelta import ContentHasher, StateError, content_hash_bytes, pull
from dbxdelta.cli import main


def metadata(display: str | None, data: bytes = b"x", **overrides) -> FileMetadata:
    fields = dict(
        name=(display or "orphan").rsplit("/", 1)[-1],
        id="id:1",
        client_modified=datetime(2026, 1, 1),
        server_modified=datetime(2026, 1, 1),
        rev="0123456789ab",
        size=len(data),
        path_lower=display.lower() if display else None,
        path_display=display,
        content_hash=content_hash_bytes(data),
    )
    fields.update(overrides)
    return FileMetadata(**fields)


class OnePage:
    """A client whose listing is exactly the entries given."""

    def __init__(self, entries, download_error=None):
        self.entries = entries
        self.download_error = download_error
        self.downloads = []

    def files_list_folder(self, path, recursive=False):
        return ListFolderResult(entries=self.entries, cursor="c1", has_more=False)

    def files_list_folder_continue(self, cursor):
        return ListFolderResult(entries=[], cursor=cursor, has_more=False)

    def files_download(self, path):
        self.downloads.append(path)
        raise self.download_error


def reasons(result) -> dict[str, str]:
    return {entry.path: entry.reason for entry in result.entries if entry.action == "skipped"}


@pytest.mark.parametrize(
    "display",
    ["/R/../escape.txt", "/R/sub/../../escape.txt", "/R/back\\slash.txt"],
)
def test_paths_that_could_escape_the_destination_are_skipped(tmp_path, display):
    client = OnePage([metadata(display)])

    result = pull(client, "/R", tmp_path / "out")

    assert reasons(result) == {display: "path is not safe to write locally"}
    assert client.downloads == []
    assert not (tmp_path / "escape.txt").exists()


def test_file_without_a_path_is_skipped(tmp_path):
    client = OnePage([metadata(None)])

    result = pull(client, "/R", tmp_path)

    assert reasons(result) == {"orphan": "file has no path in this account"}


def test_dropbox_folder_named_like_the_state_directory_is_skipped(tmp_path):
    client = OnePage([metadata("/R/.dbxdelta/state.json")])

    result = pull(client, "/R", tmp_path)

    assert reasons(result) == {"/R/.dbxdelta/state.json": "path collides with the state directory"}
    assert json.loads((tmp_path / ".dbxdelta" / "state.json").read_text())["cursor"] == "c1"


def test_state_directory_name_is_free_when_state_lives_elsewhere(dbx, tmp_path):
    dbx.put("/R/.dbxdelta/notes.txt", b"just a file")

    pull(dbx, "/R", tmp_path / "out", state_dir=tmp_path / "state")

    assert (tmp_path / "out" / ".dbxdelta" / "notes.txt").read_bytes() == b"just a file"


def test_download_error_other_than_not_found_stops_the_run(tmp_path):
    error = ApiError("id", DownloadError.path(LookupError.restricted_content), None, None)
    client = OnePage([metadata("/R/a.csv")], download_error=error)

    with pytest.raises(ApiError):
        pull(client, "/R", tmp_path)

    assert len(client.downloads) == 1


def test_authentication_failure_is_not_retried(tmp_path):
    client = OnePage([metadata("/R/a.csv")], download_error=AuthError("id", "expired"))

    with pytest.raises(AuthError):
        pull(client, "/R", tmp_path)

    assert len(client.downloads) == 1


def test_listing_error_other_than_an_expired_cursor_is_raised(dbx, tmp_path):
    dbx.put("/R/a.csv", b"alpha")
    pull(dbx, "/R", tmp_path)
    error = ApiError("id", ListFolderContinueError.path(LookupError.not_found), None, None)

    def broken(cursor):
        raise error

    dbx.files_list_folder_continue = broken

    with pytest.raises(ApiError):
        pull(dbx, "/R", tmp_path)

    assert dbx.list_calls == 1


@pytest.mark.parametrize("root", ["R", "/R/", " /R ", "/R"])
def test_root_is_normalised(dbx, tmp_path, root):
    dbx.put("/R/a.csv", b"alpha")

    pull(dbx, root, tmp_path)

    assert (tmp_path / "a.csv").exists()


def test_unicode_and_spaces_in_names(dbx, tmp_path):
    names = ["/R/Résumé final.pdf", "/R/日本語/データ.csv", "/R/emoji 📊.txt", "/R/a  b/c .txt"]
    for name in names:
        dbx.put(name, name.encode())

    pull(dbx, "/R", tmp_path)
    again = pull(dbx, "/R", tmp_path)

    for name in names:
        assert (tmp_path / name.removeprefix("/R/")).read_bytes() == name.encode()
    assert again.entries == []


def test_empty_file(dbx, tmp_path):
    dbx.put("/R/empty.txt", b"")

    result = pull(dbx, "/R", tmp_path)

    assert (tmp_path / "empty.txt").read_bytes() == b""
    assert result.downloaded_files == 1
    assert result.downloaded_bytes == 0


def test_empty_folder_listing(dbx, tmp_path):
    result = pull(dbx, "/R", tmp_path)

    assert result.entries == []
    assert result.manifest_path is not None


def test_locally_damaged_file_is_repaired_when_the_folder_is_relisted(dbx, tmp_path):
    dbx.put("/R/a.csv", b"alpha")
    pull(dbx, "/R", tmp_path)
    (tmp_path / "a.csv").write_bytes(b"tampered")
    dbx.expire_cursors()

    pull(dbx, "/R", tmp_path)

    assert (tmp_path / "a.csv").read_bytes() == b"alpha"


def test_damaged_state_file_is_reported(dbx, tmp_path):
    (tmp_path / ".dbxdelta").mkdir()
    (tmp_path / ".dbxdelta" / "state.json").write_text("{not json")

    with pytest.raises(StateError, match="cannot read state file"):
        pull(dbx, "/R", tmp_path)


def test_state_from_an_unknown_version_is_refused(dbx, tmp_path):
    (tmp_path / ".dbxdelta").mkdir()
    (tmp_path / ".dbxdelta" / "state.json").write_text('{"version": 99, "files": {}}')

    with pytest.raises(StateError, match="version 99"):
        pull(dbx, "/R", tmp_path)


def test_state_written_before_kept_files_were_tracked_still_loads(dbx, tmp_path):
    dbx.put("/R/a.csv", b"alpha")
    pull(dbx, "/R", tmp_path)
    path = tmp_path / ".dbxdelta" / "state.json"
    state = json.loads(path.read_text())
    del state["kept"]
    path.write_text(json.dumps(state))

    assert pull(dbx, "/R", tmp_path).entries == []


def test_manifest_totals(dbx, tmp_path):
    dbx.put("/R/a.csv", b"12345")
    dbx.put("/R/b.csv", b"123")

    result = pull(dbx, "/R", tmp_path)

    manifest = json.loads(open(result.manifest_path).read())
    assert manifest["downloaded_files"] == 2
    assert manifest["downloaded_bytes"] == 8


def test_hasher_rejects_a_non_positive_block_size():
    with pytest.raises(ValueError):
        ContentHasher(block_size=0)


def test_cli_json_output(dbx, tmp_path, capsys, monkeypatch):
    dbx.put("/R/a.csv", b"alpha")
    monkeypatch.setattr("dbxdelta.cli.client_from_env", lambda: dbx)

    assert main(["pull", "/R", str(tmp_path), "--json"]) == 0

    printed = json.loads(capsys.readouterr().out)
    assert printed["counts"]["added"] == 1
    assert printed["entries"][0]["path"] == "/R/a.csv"


def test_cli_dry_run_and_skip_reason_output(dbx, tmp_path, capsys, monkeypatch):
    dbx.put("/R/doc.gdoc", b"", downloadable=False)
    monkeypatch.setattr("dbxdelta.cli.client_from_env", lambda: dbx)

    assert main(["pull", "/R", str(tmp_path / "out"), "--dry-run"]) == 0

    out = capsys.readouterr().out
    assert "skipped   /R/doc.gdoc  (not downloadable" in out
    assert out.splitlines()[-1].startswith("dry run: 0 added")
    assert not (tmp_path / "out").exists()


def test_cli_auth_prints_the_refresh_token(capsys, monkeypatch):
    class Flow:
        def __init__(self, app_key, **options):
            assert app_key == "KEY"
            assert options["use_pkce"] and options["token_access_type"] == "offline"

        def start(self):
            return "https://example.test/authorize"

        def finish(self, code):
            assert code == "CODE"
            return type("Result", (), {"refresh_token": "REFRESH"})()

    monkeypatch.setattr("dropbox.DropboxOAuth2FlowNoRedirect", Flow)
    monkeypatch.setattr("builtins.input", lambda prompt: " CODE ")

    assert main(["auth", "--app-key", "KEY"]) == 0

    out = capsys.readouterr().out
    assert "https://example.test/authorize" in out
    assert "export DROPBOX_REFRESH_TOKEN=REFRESH" in out


def test_module_can_be_run_with_python_dash_m(tmp_path):
    import subprocess
    import sys

    done = subprocess.run(
        [sys.executable, "-m", "dbxdelta.cli", "--version"], capture_output=True, text=True
    )

    assert done.returncode == 0
    assert done.stdout.startswith("dbxdelta ")
