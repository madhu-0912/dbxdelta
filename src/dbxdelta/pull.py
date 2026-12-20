"""Incremental pull of a Dropbox folder to local disk."""

from __future__ import annotations

import calendar
import json
import os
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import PurePosixPath
from typing import Any, Protocol

from dropbox.exceptions import ApiError
from dropbox.files import DeletedMetadata, FileMetadata, ListFolderContinueError

from .hashing import content_hash
from .state import State, StateError
from .stores import LocalStore, Store, open_store

STATE_DIRNAME = ".dbxdelta"

ADDED = "added"
MODIFIED = "modified"
DELETED = "deleted"
UNCHANGED = "unchanged"
SKIPPED = "skipped"
ACTIONS = (ADDED, MODIFIED, DELETED, UNCHANGED, SKIPPED)


class HashMismatchError(Exception):
    """A downloaded file's content hash differs from the one Dropbox reported."""


class DropboxClient(Protocol):
    """The part of ``dropbox.Dropbox`` that :func:`pull` uses."""

    def files_list_folder(self, path: str, recursive: bool = ...) -> Any: ...

    def files_list_folder_continue(self, cursor: str) -> Any: ...

    def files_download_to_file(self, download_path: str, path: str) -> Any: ...


@dataclass
class Entry:
    """One file's outcome in a run."""

    action: str
    path: str
    local_path: str | None = None
    size: int | None = None
    rev: str | None = None
    content_hash: str | None = None
    server_modified: str | None = None
    local_removed: bool | None = None
    reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {key: value for key, value in asdict(self).items() if value is not None}


@dataclass
class PullResult:
    """Everything one run did. Also the content of the manifest file."""

    root: str
    destination: str
    started_at: str
    finished_at: str | None = None
    full_listing: bool = False
    dry_run: bool = False
    entries: list[Entry] = field(default_factory=list)
    manifest_path: str | None = None

    @property
    def counts(self) -> dict[str, int]:
        counts = dict.fromkeys(ACTIONS, 0)
        for entry in self.entries:
            counts[entry.action] += 1
        return counts

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": 1,
            "root": self.root or "/",
            "destination": self.destination,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "full_listing": self.full_listing,
            "dry_run": self.dry_run,
            "counts": self.counts,
            "entries": [entry.to_dict() for entry in self.entries],
        }


def normalize_root(root: str) -> str:
    """Return ``root`` in the form the Dropbox API wants ("" for the account root)."""
    root = root.strip().rstrip("/")
    if not root:
        return ""
    return root if root.startswith("/") else "/" + root


def pull(
    client: DropboxClient,
    root: str,
    destination: str | os.PathLike[str] | Store,
    *,
    state_dir: str | os.PathLike[str] | None = None,
    delete: bool = False,
    dry_run: bool = False,
) -> PullResult:
    """Copy what changed under the Dropbox folder ``root`` into ``destination``.

    ``destination`` is a local directory, an fsspec URL such as
    ``s3://bucket/prefix``, or a :class:`~dbxdelta.stores.Store`. The cursor
    and manifests are kept in a ``.dbxdelta`` folder inside it unless
    ``state_dir`` names a local directory to use instead.

    The first run downloads everything. Later runs ask Dropbox only for changes
    since the saved cursor. Every download is verified against Dropbox's content
    hash before it replaces the stored copy.

    ``delete`` removes stored files whose Dropbox original was deleted; without
    it deletions are only reported. ``dry_run`` reports what would happen and
    changes nothing, in the destination or in the saved state.

    Raises :class:`HashMismatchError` if a download fails verification, and
    :class:`~dbxdelta.state.StateError` if the saved state belongs to a
    different Dropbox folder.
    """
    root = normalize_root(root)
    dest = open_store(destination)
    state_store = LocalStore(state_dir) if state_dir else dest.child(STATE_DIRNAME)
    state = State.load(state_store)
    if state.root is not None and state.root != root:
        raise StateError(
            f"{state.location} tracks Dropbox folder {state.root or '/'!r}, not {root or '/'!r}; "
            "use a different destination or state directory"
        )
    state.root = root

    run = _Run(
        client,
        root,
        dest,
        state_store,
        state,
        state_in_destination=state_dir is None,
        delete=delete,
        dry_run=dry_run,
    )
    return run.execute()


class _Run:
    def __init__(
        self,
        client: DropboxClient,
        root: str,
        dest: Store,
        state_store: Store,
        state: State,
        *,
        state_in_destination: bool,
        delete: bool,
        dry_run: bool,
    ) -> None:
        self.client = client
        self.root = root
        self.dest = dest
        self.state_store = state_store
        self.state = state
        self.state_in_destination = state_in_destination
        self.delete = delete
        self.dry_run = dry_run
        self.result = PullResult(
            root=root, destination=dest.describe(), started_at=_now(), dry_run=dry_run
        )

    def execute(self) -> PullResult:
        page = self._first_page()
        # A full listing over an existing index happens after Dropbox expires a
        # cursor. Files in the index that the listing no longer mentions were
        # deleted in the meantime; the cursor is only saved once that is known.
        reconcile = self.result.full_listing and bool(self.state.files)
        seen: set[str] = set()

        while True:
            for entry in page.entries:
                if isinstance(entry, FileMetadata):
                    if entry.path_lower:
                        seen.add(entry.path_lower)
                    self._handle_file(entry)
                elif isinstance(entry, DeletedMetadata) and entry.path_lower:
                    self._handle_deleted(entry.path_lower)
            if not reconcile:
                self._checkpoint(page.cursor)
            if not page.has_more:
                break
            page = self.client.files_list_folder_continue(page.cursor)

        if reconcile:
            for key in sorted(set(self.state.files) - seen):
                self._handle_deleted(key)
            self._checkpoint(page.cursor)

        self.result.finished_at = _now()
        if not self.dry_run:
            self.result.manifest_path = self._write_manifest()
        return self.result

    def _first_page(self) -> Any:
        if self.state.cursor is not None:
            try:
                return self.client.files_list_folder_continue(self.state.cursor)
            except ApiError as exc:
                if not _is_cursor_reset(exc):
                    raise
                self.state.cursor = None
        self.result.full_listing = True
        return self.client.files_list_folder(self.root, recursive=True)

    def _checkpoint(self, cursor: str) -> None:
        self.state.cursor = cursor
        if not self.dry_run:
            self.state.save()

    def _handle_file(self, entry: FileMetadata) -> None:
        display = entry.path_display or entry.path_lower
        if not entry.path_lower:
            self._record(Entry(SKIPPED, entry.name, reason="file has no path in this account"))
            return
        if getattr(entry, "is_downloadable", True) is False:
            self._record(
                Entry(SKIPPED, display, reason="not downloadable (for example a Google Doc)")
            )
            return
        relative = self._relative_path(display)
        if relative is None:
            self._record(Entry(SKIPPED, display, reason="path is not safe to write locally"))
            return
        if self.state_in_destination and relative.parts[0] == STATE_DIRNAME:
            self._record(Entry(SKIPPED, display, reason="path collides with the state directory"))
            return
        target = str(relative)

        previous = self.state.files.get(entry.path_lower)
        action = MODIFIED if previous else ADDED
        recorded = previous["content_hash"] if previous and previous["path"] == target else None
        meta = entry
        if self.dest.matches(target, entry.content_hash, recorded):
            action = UNCHANGED
        elif not self.dry_run:
            meta = self._download(entry, target)

        if previous and previous["path"] != target and not self.dry_run:
            # Same Dropbox file under a new spelling (a case-only rename).
            if not self.dest.same_file(previous["path"], target):
                self.dest.remove(previous["path"])

        record = {
            "path": str(relative),
            "dropbox_path": display,
            "rev": meta.rev,
            "content_hash": meta.content_hash,
            "size": meta.size,
            "server_modified": _iso(meta.server_modified),
        }
        self.state.files[entry.path_lower] = record
        self._record(
            Entry(
                action,
                display,
                local_path=record["path"],
                size=record["size"],
                rev=record["rev"],
                content_hash=record["content_hash"],
                server_modified=record["server_modified"],
            )
        )

    def _download(self, entry: FileMetadata, target: str) -> FileMetadata:
        partial = self.dest.stage(target)
        try:
            # The file can change between listing and download, so verify against
            # the metadata returned with the bytes, not the listing's.
            meta = self.client.files_download_to_file(str(partial), entry.path_lower)
            actual = content_hash(partial)
            if actual != meta.content_hash:
                raise HashMismatchError(
                    f"{entry.path_display or entry.path_lower}: downloaded content hash {actual} "
                    f"does not match Dropbox's {meta.content_hash}"
                )
            mtime = None
            if meta.client_modified is not None:
                mtime = calendar.timegm(meta.client_modified.timetuple())
            self.dest.commit(target, partial, mtime)
        finally:
            partial.unlink(missing_ok=True)
        return meta

    def _handle_deleted(self, path_lower: str) -> None:
        # A deleted folder arrives as one entry; expand it to the files under it.
        prefix = path_lower + "/"
        keys = [key for key in self.state.files if key == path_lower or key.startswith(prefix)]
        for key in sorted(keys):
            record = self.state.files.pop(key)
            removed = False
            if self.delete and not self.dry_run:
                removed = self.dest.remove(record["path"])
            self._record(
                Entry(
                    DELETED,
                    record.get("dropbox_path", key),
                    local_path=record["path"],
                    local_removed=removed,
                )
            )

    def _relative_path(self, display: str) -> PurePosixPath | None:
        relative = PurePosixPath(display[len(self.root) :].lstrip("/"))
        parts = relative.parts
        if not parts or relative.is_absolute():
            return None
        if any(part in ("..", ".") or "\\" in part or "\x00" in part for part in parts):
            return None
        return relative

    def _record(self, entry: Entry) -> None:
        self.result.entries.append(entry)

    def _write_manifest(self) -> str:
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S.%fZ")
        relative = f"manifests/run-{stamp}.json"
        self.state_store.write_text(relative, json.dumps(self.result.to_dict(), indent=2))
        return self.state_store.describe(relative)


def _is_cursor_reset(exc: ApiError) -> bool:
    error = exc.error
    return isinstance(error, ListFolderContinueError) and error.is_reset()


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.isoformat(timespec="seconds")
