"""Persistent state kept between runs: the Dropbox cursor and a file index."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

from .stores import Store

STATE_VERSION = 1
STATE_FILE = "state.json"


class StateError(Exception):
    """The state file is unreadable or belongs to a different Dropbox folder."""


@dataclass
class State:
    """What the last run left behind.

    ``files`` maps Dropbox's lowercased path to the record of the stored copy.
    It is what lets a deleted folder be expanded into the files that were under
    it, and lets a full re-listing be reconciled after a cursor expires.
    """

    store: Store
    root: str | None = None
    cursor: str | None = None
    files: dict[str, dict[str, Any]] = field(default_factory=dict)
    #: Files deleted in Dropbox whose stored copy was left in place, by
    #: lowercased Dropbox path. Remembered so a copy can be cleared if its name
    #: is later needed for a folder, or its folder's name for a file.
    kept: dict[str, str] = field(default_factory=dict)

    @property
    def location(self) -> str:
        return self.store.describe(STATE_FILE)

    @classmethod
    def load(cls, store: Store) -> State:
        text = store.read_text(STATE_FILE)
        if text is None:
            return cls(store=store)
        location = store.describe(STATE_FILE)
        try:
            raw = json.loads(text)
        except ValueError as exc:
            raise StateError(f"cannot read state file {location}: {exc}") from exc
        if raw.get("version") != STATE_VERSION:
            raise StateError(
                f"state file {location} has version {raw.get('version')!r}; "
                f"this release reads version {STATE_VERSION}"
            )
        return cls(
            store=store,
            root=raw.get("root"),
            cursor=raw.get("cursor"),
            files=raw["files"],
            kept=raw.get("kept", {}),
        )

    def save(self) -> None:
        payload = {
            "version": STATE_VERSION,
            "root": self.root,
            "cursor": self.cursor,
            "files": self.files,
            "kept": self.kept,
        }
        # Compact on purpose: this is rewritten often and can hold many files.
        self.store.write_text(STATE_FILE, json.dumps(payload, separators=(",", ":")))
