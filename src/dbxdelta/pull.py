"""Incremental pull of a Dropbox folder to local disk."""

from __future__ import annotations

import calendar
import copy
import json
import os
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any, Protocol

from dropbox.exceptions import ApiError
from dropbox.files import DeletedMetadata, FileMetadata, ListFolderContinueError

from .hashing import content_hash
from .state import State, StateError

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
    destination: str | os.PathLike[str],
    *,
    state_dir: str | os.PathLike[str] | None = None,
    delete: bool = False,
    dry_run: bool = False,
) -> PullResult:
    """Copy what changed under the Dropbox folder ``root`` into ``destination``.

    The first run downloads everything. Later runs ask Dropbox only for changes
    since the saved cursor. Every download is verified against Dropbox's content
    hash before it replaces the file on disk.

    ``delete`` removes local files whose Dropbox original was deleted; without
    it deletions are only reported. ``dry_run`` reports what would happen and
    changes nothing, on disk or in the saved state.

    Raises :class:`HashMismatchError` if a download fails verification, and
    :class:`~dbxdelta.state.StateError` if the saved state belongs to a
    different Dropbox folder.
    """
    root = normalize_root(root)
    dest = Path(destination).absolute()
    state_path = Path(state_dir).absolute() if state_dir else dest / STATE_DIRNAME
    state = State.load(state_path / "state.json")
    if state.root is not None and state.root != root:
        raise StateError(
            f"{state.path} tracks Dropbox folder {state.root or '/'!r}, not {root or '/'!r}; "
            "use a different destination or state directory"
        )
    state.root = root
    if dry_run:
        state = copy.deepcopy(state)

    run = _Run(client, root, dest, state_path, state, delete=delete, dry_run=dry_run)
    return run.execute()


class _Run:
    def __init__(
        self,
        client: DropboxClient,
        root: str,
        dest: Path,
        state_dir: Path,
        state: State,
        *,
        delete: bool,
        dry_run: bool,
    ) -> None:
        self.client = client
        self.root = root
        self.dest = dest
        self.state_dir = state_dir
        self.state = state
        self.delete = delete
        self.dry_run = dry_run
        self.result = PullResult(
            root=root, destination=str(dest), started_at=_now(), dry_run=dry_run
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
            self.result.manifest_path = str(self._write_manifest())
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
        target = self.dest.joinpath(*relative.parts)
        if target == self.state_dir or self.state_dir in target.parents:
            self._record(Entry(SKIPPED, display, reason="path collides with the state directory"))
            return

        previous = self.state.files.get(entry.path_lower)
        action = MODIFIED if previous else ADDED
        meta = entry
        if target.is_file() and content_hash(target) == entry.content_hash:
            action = UNCHANGED
        elif not self.dry_run:
            meta = self._download(entry, target)

        if previous and previous["path"] != str(relative) and not self.dry_run:
            # Same Dropbox file under a new spelling (a case-only rename).
            old = self.dest / previous["path"]
            if old.is_file() and not (target.exists() and old.samefile(target)):
                old.unlink()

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

    def _download(self, entry: FileMetadata, target: Path) -> FileMetadata:
        target.parent.mkdir(parents=True, exist_ok=True)
        partial = target.with_name(f".{target.name}.part")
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
            if meta.client_modified is not None:
                mtime = calendar.timegm(meta.client_modified.timetuple())
                os.utime(partial, (mtime, mtime))
            os.replace(partial, target)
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
                local = self.dest / record["path"]
                if local.is_file():
                    local.unlink()
                    removed = True
                    self._prune_empty_dirs(local.parent)
            self._record(
                Entry(
                    DELETED,
                    record.get("dropbox_path", key),
                    local_path=record["path"],
                    local_removed=removed,
                )
            )

    def _prune_empty_dirs(self, directory: Path) -> None:
        while directory != self.dest and self.dest in directory.parents:
            try:
                directory.rmdir()
            except OSError:
                return
            directory = directory.parent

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

    def _write_manifest(self) -> Path:
        directory = self.state_dir / "manifests"
        directory.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S.%fZ")
        path = directory / f"run-{stamp}.json"
        payload = self.result.to_dict()
        path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        return path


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
