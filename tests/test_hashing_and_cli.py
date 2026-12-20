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


def test_incremental_hasher_agrees_for_any_split_of_the_data():
    import random

    from dbxdelta import ContentHasher

    rng = random.Random(7)
    for _ in range(300):
        block_size = rng.randint(1, 40)
        data = rng.randbytes(rng.randint(0, 200))
        hasher = ContentHasher(block_size=block_size)
        position = 0
        while position < len(data):
            step = rng.randint(1, 60)
            hasher.update(data[position : position + step])
            position += step
        hasher.update(b"")
        assert hasher.hexdigest() == content_hash_bytes(data, block_size=block_size)


def test_hasher_digest_can_be_read_more_than_once():
    from dbxdelta import ContentHasher

    hasher = ContentHasher(block_size=4)
    hasher.update(b"abcdef")

    assert hasher.hexdigest() == hasher.hexdigest() == content_hash_bytes(b"abcdef", block_size=4)


def test_file_spanning_real_four_mebibyte_blocks(tmp_path):
    data = bytes(range(256)) * (9 * 1024 * 1024 // 256) + b"tail"
    path = tmp_path / "big"
    path.write_bytes(data)
    block = 4 * 1024 * 1024
    digests = b"".join(
        hashlib.sha256(data[start : start + block]).digest() for start in range(0, len(data), block)
    )

    assert content_hash(path) == hashlib.sha256(digests).hexdigest()


def test_cli_passes_workers_and_retries(dbx, tmp_path, capsys, monkeypatch):
    dbx.put("/Reports/a.csv", b"alpha")
    dbx.failures["/reports/a.csv"] = 1
    monkeypatch.setattr("dbxdelta.cli.client_from_env", lambda: dbx)

    assert main(["pull", "/Reports", str(tmp_path), "--workers", "2", "--retries", "0"]) == 1
    assert "connection dropped" in capsys.readouterr().err

    assert main(["pull", "/Reports", str(tmp_path), "--workers", "0"]) == 1
    assert "workers must be at least 1" in capsys.readouterr().err


def test_cli_reports_a_busy_destination(dbx, tmp_path, capsys, monkeypatch):
    from dbxdelta import LocalStore

    monkeypatch.setattr("dbxdelta.cli.client_from_env", lambda: dbx)

    with LocalStore(tmp_path / ".dbxdelta").lock():
        assert main(["pull", "/Reports", str(tmp_path)]) == 1

    assert "already using" in capsys.readouterr().err
