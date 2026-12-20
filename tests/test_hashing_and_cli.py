from __future__ import annotations

import hashlib
import io

import pytest

from dbxdelta import CredentialsError, client_from_env, content_hash, content_hash_bytes
from dbxdelta.cli import main
from dbxdelta.hashing import content_hash_stream


def test_empty_file_hash_is_sha256_of_nothing(tmp_path):
    empty = tmp_path / "empty"
    empty.write_bytes(b"")

    assert content_hash(empty) == hashlib.sha256(b"").hexdigest()


def test_single_block_hash_is_sha256_of_the_block_digest(tmp_path):
    path = tmp_path / "small"
    path.write_bytes(b"hello")

    expected = hashlib.sha256(hashlib.sha256(b"hello").digest()).hexdigest()
    assert content_hash(path) == expected


def test_multi_block_hash_concatenates_block_digests(tmp_path):
    data = b"abcdefghij"
    path = tmp_path / "blocks"
    path.write_bytes(data)
    digests = b"".join(hashlib.sha256(data[i : i + 4]).digest() for i in (0, 4, 8))
    expected = hashlib.sha256(digests).hexdigest()

    assert content_hash(path, block_size=4) == expected
    assert content_hash_bytes(data, block_size=4) == expected


def test_stream_that_returns_short_reads_hashes_the_same():
    class Dribble(io.BytesIO):
        def read(self, size=-1):
            return super().read(min(size, 3))

    data = b"abcdefghij"

    assert content_hash_stream(Dribble(data), block_size=4) == content_hash_bytes(
        data, block_size=4
    )


def test_client_from_env_without_credentials_raises():
    with pytest.raises(CredentialsError):
        client_from_env({})


def test_client_from_env_accepts_either_kind_of_token():
    assert client_from_env({"DROPBOX_ACCESS_TOKEN": "token"}) is not None
    assert client_from_env({"DROPBOX_REFRESH_TOKEN": "r", "DROPBOX_APP_KEY": "k"}) is not None


def test_cli_hash_prints_hash_and_name(tmp_path, capsys):
    path = tmp_path / "small"
    path.write_bytes(b"hello")

    assert main(["hash", str(path)]) == 0
    assert capsys.readouterr().out == f"{content_hash(path)}  {path}\n"


def test_cli_pull_without_credentials_exits_2(tmp_path, capsys, monkeypatch):
    for name in ("DROPBOX_ACCESS_TOKEN", "DROPBOX_REFRESH_TOKEN", "DROPBOX_APP_KEY"):
        monkeypatch.delenv(name, raising=False)

    assert main(["pull", "/Reports", str(tmp_path)]) == 2
    assert "no Dropbox credentials" in capsys.readouterr().err


def test_cli_pull_prints_changes_and_summary(dbx, tmp_path, capsys, monkeypatch):
    dbx.put("/Reports/a.csv", b"alpha")
    monkeypatch.setattr("dbxdelta.cli.client_from_env", lambda: dbx)

    assert main(["pull", "/Reports", str(tmp_path)]) == 0

    out = capsys.readouterr().out
    assert "added     /Reports/a.csv" in out
    assert "1 added, 0 modified, 0 deleted, 0 unchanged, 0 skipped" in out
    assert "manifest: " in out
