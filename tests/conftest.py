"""An in-memory stand-in for the Dropbox client."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pytest
from dropbox.exceptions import ApiError
from dropbox.files import (
    DeletedMetadata,
    FileMetadata,
    FolderMetadata,
    ListFolderContinueError,
    ListFolderResult,
)

from dbxdelta.hashing import content_hash_bytes


class FakeDropbox:
    """Keeps files in memory and a change log that cursors index into.

    Cursors look like ``"<generation>:<kind>:<position>"``. ``expire_cursors``
    bumps the generation, so older cursors fail the way Dropbox's do.
    """

    def __init__(self, page_size: int = 100) -> None:
        self.page_size = page_size
        self.files: dict[str, tuple[str, bytes, int]] = {}
        self.not_downloadable: set[str] = set()
        self.log: list = []
        self.generation = 0
        self.revision = 0
        self.downloads: list[str] = []
        self.list_calls = 0
        self.corrupt_downloads = False
        self._snapshots: dict[int, tuple[list, int]] = {}

    # --- test controls -------------------------------------------------

    def put(self, path: str, data: bytes, *, downloadable: bool = True) -> None:
        self.revision += 1
        self.files[path.lower()] = (path, data, self.revision)
        if not downloadable:
            self.not_downloadable.add(path.lower())
        self.log.append(self._metadata(path.lower()))

    def remove(self, path: str) -> None:
        key = path.lower()
        for existing in [k for k in self.files if k == key or k.startswith(key + "/")]:
            del self.files[existing]
        name = path.rsplit("/", 1)[-1]
        self.log.append(DeletedMetadata(name=name, path_lower=key, path_display=path))

    def expire_cursors(self) -> None:
        self.generation += 1

    # --- the client surface pull() uses --------------------------------

    def files_list_folder(self, path: str, recursive: bool = False) -> ListFolderResult:
        assert recursive
        self.list_calls += 1
        prefix = path.lower()
        entries: list = [FolderMetadata(name="sub", path_lower="/x", path_display="/x", id="id:f")]
        entries += [
            self._metadata(key)
            for key in sorted(self.files)
            if not prefix or key.startswith(prefix + "/")
        ]
        snapshot_id = len(self._snapshots)
        self._snapshots[snapshot_id] = (entries, len(self.log))
        return self._snapshot_page(snapshot_id, 0)

    def files_list_folder_continue(self, cursor: str) -> ListFolderResult:
        generation, kind, *rest = cursor.split(":")
        if int(generation) != self.generation:
            raise ApiError("request-id", ListFolderContinueError.reset, None, None)
        if kind == "snap":
            return self._snapshot_page(int(rest[0]), int(rest[1]))
        start = int(rest[0])
        entries = self.log[start : start + self.page_size]
        end = start + len(entries)
        return ListFolderResult(
            entries=entries, cursor=f"{self.generation}:log:{end}", has_more=end < len(self.log)
        )

    def files_download_to_file(self, download_path: str, path: str) -> FileMetadata:
        self.downloads.append(path)
        data = self.files[path.lower()][1]
        Path(download_path).write_bytes(data[:-1] if self.corrupt_downloads else data)
        return self._metadata(path.lower())

    # --- helpers --------------------------------------------------------

    def _snapshot_page(self, snapshot_id: int, offset: int) -> ListFolderResult:
        entries, log_position = self._snapshots[snapshot_id]
        chunk = entries[offset : offset + self.page_size]
        end = offset + len(chunk)
        if end < len(entries):
            return ListFolderResult(
                entries=chunk, cursor=f"{self.generation}:snap:{snapshot_id}:{end}", has_more=True
            )
        return ListFolderResult(
            entries=chunk, cursor=f"{self.generation}:log:{log_position}", has_more=False
        )

    def _metadata(self, key: str) -> FileMetadata:
        display, data, revision = self.files[key]
        return FileMetadata(
            name=display.rsplit("/", 1)[-1],
            id=f"id:{key}",
            client_modified=datetime(2026, 1, 2, 3, 4, 5),
            server_modified=datetime(2026, 1, 2, 3, 4, 6),
            rev=f"{revision:012x}",
            size=len(data),
            path_lower=key,
            path_display=display,
            content_hash=content_hash_bytes(data),
            is_downloadable=key not in self.not_downloadable,
        )


@pytest.fixture
def dbx() -> FakeDropbox:
    return FakeDropbox()
