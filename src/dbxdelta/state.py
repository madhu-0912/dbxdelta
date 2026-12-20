"""Persistent state kept between runs: the Dropbox cursor and a file index."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

STATE_VERSION = 1


class StateError(Exception):
    """The state file is unreadable or belongs to a different Dropbox folder."""


@dataclass
class State:
    """What the last run left behind.

    ``files`` maps Dropbox's lowercased path to the record of the copy on disk.
    It is what lets a deleted folder be expanded into the files that were under
    it, and lets a full re-listing be reconciled after a cursor expires.
    """

    path: Path
    root: str | None = None
    cursor: str | None = None
    files: dict[str, dict[str, Any]] = field(default_factory=dict)

    @classmethod
    def load(cls, path: Path) -> State:
        if not path.exists():
            return cls(path=path)
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise StateError(f"cannot read state file {path}: {exc}") from exc
        if raw.get("version") != STATE_VERSION:
            raise StateError(
                f"state file {path} has version {raw.get('version')!r}; "
                f"this release reads version {STATE_VERSION}"
            )
        return cls(path=path, root=raw.get("root"), cursor=raw.get("cursor"), files=raw["files"])

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "version": STATE_VERSION,
            "root": self.root,
            "cursor": self.cursor,
            "files": self.files,
        }
        tmp = self.path.with_name(self.path.name + ".tmp")
        tmp.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
        os.replace(tmp, self.path)
