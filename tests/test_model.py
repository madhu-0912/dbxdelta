"""Randomised histories: whatever happens in Dropbox, a pull must converge.

Each case plays a seeded random sequence of uploads, overwrites, case-only
renames, file and folder deletions, expired cursors and failed runs against
the fake, pulling in between, and checks after every successful pull that the
destination holds exactly the files Dropbox does (or, when deletions are not
mirrored, at least those files with the right content).
"""

from __future__ import annotations

import os
import random
import uuid

import fsspec
import pytest
import requests

from conftest import FakeDropbox
from dbxdelta import pull

# Raise for a longer soak, for example DBXDELTA_MODEL_SEEDS=2000.
SEEDS = int(os.environ.get("DBXDELTA_MODEL_SEEDS", "40"))

NAMES = ["a", "b", "c", "data", "Data", "x.csv", "y.csv", "Report.pdf", "report.pdf", "z"]


def expected(dbx: FakeDropbox) -> dict[str, bytes]:
    return {key.removeprefix("/root/"): data for key, (_, data, _) in dbx.files.items()}


def local_files(directory) -> dict[str, bytes]:
    return {
        path.relative_to(directory).as_posix().lower(): path.read_bytes()
        for path in directory.rglob("*")
        if path.is_file() and ".dbxdelta" not in path.parts
    }


def memory_files(url: str) -> dict[str, bytes]:
    fs = fsspec.filesystem("memory")
    root = url.removeprefix("memory:/")
    return {
        path.removeprefix(root + "/").lower(): fs.cat_file(path)
        for path in fs.find(root)
        if "/.dbxdelta/" not in path
    }


def mutate(dbx: FakeDropbox, rng: random.Random) -> None:
    roll = rng.random()
    if roll < 0.6:
        depth = rng.randint(1, 3)
        path = "/Root/" + "/".join(rng.choice(NAMES) for _ in range(depth))
        key = path.lower()
        is_folder = any(existing.startswith(key + "/") for existing in dbx.files)
        parents = ["/".join(key.split("/")[:end]) for end in range(3, key.count("/") + 1)]
        under_a_file = any(parent in dbx.files for parent in parents)
        if not is_folder and not under_a_file:
            dbx.put(path, rng.randbytes(rng.randint(0, 64)))
    elif roll < 0.85 and dbx.files:
        dbx.remove(dbx.files[rng.choice(sorted(dbx.files))][0])
    elif dbx.files:
        display = dbx.files[rng.choice(sorted(dbx.files))][0]
        folder = display.rsplit("/", 1)[0]
        if folder != "/Root":
            dbx.remove(folder)


@pytest.mark.parametrize("delete", [True, False])
@pytest.mark.parametrize("kind", ["local", "memory"])
@pytest.mark.parametrize("seed", range(SEEDS))
def test_random_history_converges(seed, kind, delete, tmp_path):
    rng = random.Random(seed)
    dbx = FakeDropbox(page_size=rng.choice([1, 2, 3, 7, 100]))
    if kind == "local":
        destination, snapshot = tmp_path / "out", lambda: local_files(tmp_path / "out")
    else:
        url = f"memory://dbxdelta-{uuid.uuid4().hex}/out"
        destination, snapshot = url, lambda: memory_files(url)

    for _ in range(rng.randint(3, 8)):
        for _ in range(rng.randint(0, 12)):
            mutate(dbx, rng)
        if rng.random() < 0.15:
            dbx.expire_cursors()
        workers = rng.choice([1, 4])

        if dbx.files and rng.random() < 0.25:
            broken = rng.choice(sorted(dbx.files))
            dbx.failures[broken] = -1
            try:
                pull(dbx, "/Root", destination, delete=delete, workers=workers, retries=1)
            except requests.exceptions.ConnectionError:
                pass
            dbx.failures.clear()

        pull(dbx, "/Root", destination, delete=delete, workers=workers)
        stored, wanted = snapshot(), expected(dbx)
        if delete:
            assert stored == wanted
        else:
            # Deleted files may be kept, but every live file must be right.
            assert {name: stored.get(name) for name in wanted} == wanted

    quiet = pull(dbx, "/Root", destination, delete=delete)
    assert quiet.entries == []
