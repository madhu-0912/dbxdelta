"""The scripts in examples/ must keep working as the library changes."""

from __future__ import annotations

import ast
import importlib.util
import uuid
from pathlib import Path

import fsspec
import pytest

EXAMPLES = Path(__file__).parent.parent / "examples"


def load(name: str):
    spec = importlib.util.spec_from_file_location(f"example_{name}", EXAMPLES / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_cron_pull_processes_only_what_changed(dbx, tmp_path, capsys, monkeypatch):
    example = load("cron_pull")
    monkeypatch.setattr(example, "client_from_env", lambda: dbx)
    monkeypatch.setattr(example, "DESTINATION", tmp_path / "data")
    dbx.put("/Reports/a.csv", b"alpha")
    dbx.put("/Reports/b.csv", b"bravo")

    assert example.main() == 0
    first = capsys.readouterr().out
    dbx.put("/Reports/a.csv", b"alpha v2")
    dbx.remove("/Reports/b.csv")
    assert example.main() == 0
    second = capsys.readouterr().out

    assert first.count("processing") == 2
    assert second.count("processing") == 1
    assert "a.csv" in second
    assert "deleted in Dropbox: /Reports/b.csv" in second


def test_dropbox_to_s3_reports_new_objects(dbx, capsys, monkeypatch):
    example = load("dropbox_to_s3")
    url = f"memory://dbxdelta-{uuid.uuid4().hex}/landing"
    monkeypatch.setattr(example, "client_from_env", lambda: dbx)
    monkeypatch.setattr(example, "DESTINATION", url)
    dbx.put("/Reports/a.csv", b"alpha")
    dbx.put("/Reports/sub/b.csv", b"bravo")

    assert example.main() == 0

    out = capsys.readouterr().out
    assert "2 new or changed objects, 10 bytes" in out
    assert f"{url}/sub/b.csv" in out
    stored = fsspec.filesystem("memory").cat_file(url.removeprefix("memory:/") + "/a.csv")
    assert stored == b"alpha"


@pytest.mark.parametrize("path", sorted(EXAMPLES.glob("*.py")), ids=lambda p: p.name)
def test_example_is_valid_python_with_a_docstring(path):
    tree = ast.parse(path.read_text(encoding="utf-8"))

    assert ast.get_docstring(tree)
