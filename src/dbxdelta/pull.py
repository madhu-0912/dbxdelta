"""Incremental pull of a Dropbox folder to a local directory or object store."""

from __future__ import annotations

import calendar
import json
import os
import time
from concurrent.futures import FIRST_EXCEPTION, Future, ThreadPoolExecutor, wait
from contextlib import closing, suppress
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import PurePosixPath
from typing import Any, Protocol

import requests
from dropbox.exceptions import ApiError, InternalServerError, RateLimitError
from dropbox.files import DeletedMetadata, DownloadError, FileMetadata, ListFolderContinueError

from .hashing import ContentHasher
from .state import State, StateError
from .stores import LocalStore, Store, open_store

STATE_DIRNAME = ".dbxdelta"
DEFAULT_WORKERS = 4
DEFAULT_RETRIES = 3

ADDED = "added"
MODIFIED = "modified"
DELETED = "deleted"
UNCHANGED = "unchanged"
SKIPPED = "skipped"
ACTIONS = (ADDED, MODIFIED, DELETED, UNCHANGED, SKIPPED)

_DOWNLOAD_CHUNK = 1024 * 1024
# Saving state rewrites the whole index, so during a long listing it is done at
# most this often. It is always saved at the end of a run and when one fails.
_SAVE_INTERVAL_SECONDS = 10.0
_MAX_BACKOFF_SECONDS = 30.0
_sleep = time.sleep


class HashMismatchError(Exception):
    """A downloaded file's content hash differs from the one Dropbox reported."""


# Failures worth another attempt: the bytes arrived damaged or the connection
# or service faltered. Anything else, such as a permission error, will not
# improve on retry.
_TRANSIENT = (
    HashMismatchError,
    requests.exceptions.ConnectionError,
    requests.exceptions.Timeout,
    InternalServerError,
    RateLimitError,
)


class DropboxClient(Protocol):
    """The part of ``dropbox.Dropbox`` that :func:`pull` uses."""

    def files_list_folder(self, path: str, recursive: bool = ...) -> Any: ...

    def files_list_folder_continue(self, cursor: str) -> Any: ...

    def files_download(self, path: str) -> Any: ...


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
    downloaded_files: int = 0
    downloaded_bytes: int = 0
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
            "downloaded_files": self.downloaded_files,
            "downloaded_bytes": self.downloaded_bytes,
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
    workers: int = DEFAULT_WORKERS,
    retries: int = DEFAULT_RETRIES,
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

    ``workers`` is how many files are transferred at once. ``retries`` is how
    many more times a file is attempted after a damaged download or a network
    or server fault.

    Raises :class:`HashMismatchError` if a download still fails verification
    after its retries, :class:`~dbxdelta.state.StateError` if the saved state
    belongs to a different Dropbox folder, and
    :class:`~dbxdelta.stores.StoreBusyError` if another run is using the same
    local state directory. When a run fails, the files it did finish are
    remembered, and the next run resumes from the last completed page of
    changes.
    """
    if workers < 1:
        raise ValueError("workers must be at least 1")
    if retries < 0:
        raise ValueError("retries must not be negative")
    root = normalize_root(root)
    dest = open_store(destination)
    state_store = LocalStore(state_dir) if state_dir else dest.child(STATE_DIRNAME)

    def run() -> PullResult:
        state = State.load(state_store)
        if state.root is not None and state.root != root:
            raise StateError(
                f"{state.location} tracks Dropbox folder {state.root or '/'!r}, "
                f"not {root or '/'!r}; use a different destination or state directory"
            )
        state.root = root
        return _Run(
            client,
            root,
            dest,
            state_store,
            state,
            state_in_destination=state_dir is None,
            delete=delete,
            dry_run=dry_run,
            workers=workers,
            retries=retries,
        ).execute()

    if dry_run:
        return run()
    with state_store.lock():
        return run()


@dataclass
class _Job:
    """A file from the listing that may need transferring."""

    entry: FileMetadata
    display: str
    target: str
    superseded: bool = False


@dataclass
class _Outcome:
    action: str
    meta: FileMetadata
    transferred_bytes: int = 0
    skip_reason: str | None = None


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
        workers: int,
        retries: int,
    ) -> None:
        self.client = client
        self.root = root
        self.dest = dest
        self.state_store = state_store
        self.state = state
        self.state_in_destination = state_in_destination
        self.delete = delete
        self.dry_run = dry_run
        self.workers = workers
        self.retries = retries
        self.result = PullResult(
            root=root, destination=dest.describe(), started_at=_now(), dry_run=dry_run
        )
        self._last_save = float("-inf")
        self._folders: set[str] | None = None

    def execute(self) -> PullResult:
        pool = ThreadPoolExecutor(self.workers, "dbxdelta") if self.workers > 1 else None
        try:
            self._execute(pool)
        except BaseException:
            # Keep the record of files that did finish. The cursor still points
            # at the last fully applied page, so that page is replayed next run.
            with suppress(Exception):
                self._save(force=True)
            raise
        finally:
            if pool is not None:
                pool.shutdown(wait=True, cancel_futures=True)
        return self.result

    def _execute(self, pool: ThreadPoolExecutor | None) -> None:
        page = self._first_page()
        # A full listing over an existing index happens after Dropbox expires a
        # cursor. Files in the index that the listing no longer mentions were
        # deleted in the meantime; the cursor is only saved once that is known.
        reconcile = self.result.full_listing and bool(self.state.files)
        seen: set[str] = set()

        while True:
            self._apply_page(page.entries, seen, pool)
            if not reconcile:
                self.state.cursor = page.cursor
            self._save(force=False)
            if not page.has_more:
                break
            page = self.client.files_list_folder_continue(page.cursor)

        if reconcile:
            for key in sorted(set(self.state.files) - seen):
                self.result.entries.extend(self._delete(key))
            self.state.cursor = page.cursor

        self._save(force=True)
        self.result.finished_at = _now()
        if not self.dry_run:
            self.result.manifest_path = self._write_manifest()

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

    def _save(self, *, force: bool) -> None:
        if self.dry_run:
            return
        now = time.monotonic()
        if force or now - self._last_save >= _SAVE_INTERVAL_SECONDS:
            self.state.save()
            self._last_save = now

    # --- one page of changes -------------------------------------------

    def _apply_page(
        self, entries: list[Any], seen: set[str], pool: ThreadPoolExecutor | None
    ) -> None:
        """Apply a page: deletions at once and in order, transfers in parallel.

        Dropbox requires entries to be applied in order. Transfers are
        deferred to the end of the page, so an entry that overrides an earlier
        one for the same path (a newer version, or a deletion) cancels it.
        """
        slots: list[Entry | _Job] = []
        pending: dict[str, _Job] = {}

        for entry in entries:
            if isinstance(entry, FileMetadata):
                key = entry.path_lower
                if key:
                    seen.add(key)
                planned = self._plan(entry)
                if isinstance(planned, _Job):
                    if key in pending:
                        pending[key].superseded = True
                    pending[key] = planned
                    slots.extend(self._clear_name_clashes(key))
                slots.append(planned)
            elif isinstance(entry, DeletedMetadata) and entry.path_lower:
                key = entry.path_lower
                prefix = key + "/"
                for pending_key in [k for k in pending if k == key or k.startswith(prefix)]:
                    pending.pop(pending_key).superseded = True
                slots.extend(self._delete(key))

        jobs = [slot for slot in slots if isinstance(slot, _Job) and not slot.superseded]
        outcomes, error = self._transfer_all(jobs, pool)

        for slot in slots:
            if isinstance(slot, Entry):
                self.result.entries.append(slot)
            elif id(slot) in outcomes:
                self.result.entries.append(self._finish(slot, outcomes[id(slot)]))
        if error is not None:
            raise error

    def _plan(self, entry: FileMetadata) -> Entry | _Job:
        display = entry.path_display or entry.path_lower
        if not entry.path_lower:
            return Entry(SKIPPED, entry.name, reason="file has no path in this account")
        if getattr(entry, "is_downloadable", True) is False:
            return Entry(SKIPPED, display, reason="not downloadable (for example a Google Doc)")
        relative = self._relative_path(display)
        if relative is None:
            return Entry(SKIPPED, display, reason="path is not safe to write locally")
        if self.state_in_destination and relative.parts[0] == STATE_DIRNAME:
            return Entry(SKIPPED, display, reason="path collides with the state directory")
        return _Job(entry, display, str(relative))

    def _transfer_all(
        self, jobs: list[_Job], pool: ThreadPoolExecutor | None
    ) -> tuple[dict[int, _Outcome], BaseException | None]:
        """Run the jobs; return what finished and the first failure, if any."""
        outcomes: dict[int, _Outcome] = {}
        # Read the index here, on the calling thread; workers never touch it.
        work = [(job, self.state.files.get(job.entry.path_lower)) for job in jobs]

        if pool is None or len(work) < 2:
            for job, previous in work:
                try:
                    outcomes[id(job)] = self._transfer(job, previous)
                except Exception as exc:
                    return outcomes, exc
            return outcomes, None

        futures: dict[Future[_Outcome], _Job] = {
            pool.submit(self._transfer, job, previous): job for job, previous in work
        }
        _, not_done = wait(futures, return_when=FIRST_EXCEPTION)
        for future in not_done:
            future.cancel()
        wait(futures)
        error: BaseException | None = None
        for future, job in futures.items():
            if future.cancelled():
                continue
            failure = future.exception()
            if failure is None:
                outcomes[id(job)] = future.result()
            elif error is None:
                error = failure
        return outcomes, error

    def _transfer(self, job: _Job, previous: dict[str, Any] | None) -> _Outcome:
        """Make the stored copy match the entry. Runs on a worker thread."""
        entry = job.entry
        recorded = None
        if previous and previous["path"] == job.target:
            recorded = previous["content_hash"]
        if self.dest.matches(job.target, entry.content_hash, recorded):
            return _Outcome(UNCHANGED, entry)
        action = MODIFIED if previous else ADDED
        if self.dry_run:
            return _Outcome(action, entry)

        attempt = 0
        while True:
            try:
                meta = self._download(job)
                return _Outcome(action, meta, transferred_bytes=meta.size)
            except ApiError as exc:
                if _is_not_found(exc):
                    # Deleted after it was listed; the deletion follows in a
                    # later page of changes.
                    return _Outcome(
                        SKIPPED, entry, skip_reason="deleted before it could be downloaded"
                    )
                raise
            except _TRANSIENT:
                if attempt >= self.retries:
                    raise
                _sleep(min(2.0**attempt, _MAX_BACKOFF_SECONDS))
                attempt += 1

    def _download(self, job: _Job) -> FileMetadata:
        partial = self.dest.stage(job.target)
        try:
            # The file can change between listing and download, so verify against
            # the metadata returned with the bytes, not the listing's.
            meta, response = self.client.files_download(job.entry.path_lower)
            hasher = ContentHasher()
            with closing(response), open(partial, "wb") as handle:
                for chunk in response.iter_content(_DOWNLOAD_CHUNK):
                    handle.write(chunk)
                    hasher.update(chunk)
            actual = hasher.hexdigest()
            if actual != meta.content_hash:
                raise HashMismatchError(
                    f"{job.display}: downloaded content hash {actual} "
                    f"does not match Dropbox's {meta.content_hash}"
                )
            mtime = None
            if meta.client_modified is not None:
                mtime = calendar.timegm(meta.client_modified.timetuple())
            self.dest.commit(job.target, partial, mtime)
        finally:
            self.dest.discard(job.target, partial)
        return meta

    def _finish(self, job: _Job, outcome: _Outcome) -> Entry:
        """Record a finished job in the index. Runs on the calling thread."""
        if outcome.action == SKIPPED:
            return Entry(SKIPPED, job.display, reason=outcome.skip_reason)
        key = job.entry.path_lower
        previous = self.state.files.get(key)
        if previous and previous["path"] != job.target and not self.dry_run:
            # Same Dropbox file under a new spelling (a case-only rename).
            if not self.dest.same_file(previous["path"], job.target):
                self.dest.remove(previous["path"])

        meta = outcome.meta
        record = {
            "path": job.target,
            "dropbox_path": job.display,
            "rev": meta.rev,
            "content_hash": meta.content_hash,
            "size": meta.size,
            "server_modified": _iso(meta.server_modified),
        }
        self.state.files[key] = record
        kept = self.state.kept.pop(key, None)
        if kept and kept != job.target and not self.dry_run:
            # A kept copy of this path under an older spelling is superseded.
            if not self.dest.same_file(kept, job.target):
                self.dest.remove(kept)
        if self._folders is not None:
            self._folders.update(_ancestors(key))
        if outcome.action in (ADDED, MODIFIED) and not self.dry_run:
            self.result.downloaded_files += 1
            self.result.downloaded_bytes += outcome.transferred_bytes
        return Entry(
            outcome.action,
            job.display,
            local_path=record["path"],
            size=record["size"],
            rev=record["rev"],
            content_hash=record["content_hash"],
            server_modified=record["server_modified"],
        )

    def _clear_name_clashes(self, path_lower: str) -> list[Entry]:
        """Drop recorded files that cannot coexist with a file at this path.

        A path cannot be a file and a folder at once. If the index holds a file
        where this path now needs a folder, or files under what is now this
        file, Dropbox has deleted them, even if that deletion has not been
        seen yet (as when a listing is being reconciled). Their stored copies
        would block the new file, so they are removed whatever ``delete`` says.
        """
        entries: list[Entry] = []
        for ancestor in _ancestors(path_lower):
            if ancestor in self.state.files:
                entries += self._delete(ancestor, force_remove=True, children=False)
        if path_lower in self._folder_index():
            entries += self._delete(path_lower, force_remove=True, itself=False)

        # The same goes for copies kept after an earlier deletion. Those were
        # reported as deleted at the time, so they add no entries now.
        kept = self.state.kept
        if kept:
            prefix = path_lower + "/"
            ancestors = set(_ancestors(path_lower))
            for key in [k for k in kept if k in ancestors or k.startswith(prefix)]:
                relative = kept.pop(key)
                if not self.dry_run:
                    self.dest.remove(relative)
        return entries

    def _folder_index(self) -> set[str]:
        if self._folders is None:
            self._folders = set()
            for key in self.state.files:
                self._folders.update(_ancestors(key))
        return self._folders

    def _delete(
        self,
        path_lower: str,
        *,
        force_remove: bool = False,
        itself: bool = True,
        children: bool = True,
    ) -> list[Entry]:
        """Drop a deleted file, or every file under a deleted folder."""
        keys = [path_lower] if itself and path_lower in self.state.files else []
        if children and path_lower in self._folder_index():
            # A deleted folder arrives as one entry; expand it to its files.
            prefix = path_lower + "/"
            keys += sorted(key for key in self.state.files if key.startswith(prefix))

        entries = []
        for key in keys:
            record = self.state.files.pop(key)
            removed = False
            if self.delete or force_remove:
                if not self.dry_run:
                    removed = self.dest.remove(record["path"])
            else:
                self.state.kept[key] = record["path"]
            entries.append(
                Entry(
                    DELETED,
                    record.get("dropbox_path", key),
                    local_path=record["path"],
                    local_removed=removed,
                )
            )
        return entries

    def _relative_path(self, display: str) -> PurePosixPath | None:
        relative = PurePosixPath(display[len(self.root) :].lstrip("/"))
        parts = relative.parts
        if not parts or relative.is_absolute():
            return None
        if any(part in ("..", ".") or "\\" in part or "\x00" in part for part in parts):
            return None
        return relative

    def _write_manifest(self) -> str:
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S.%fZ")
        relative = f"manifests/run-{stamp}.json"
        self.state_store.write_text(relative, json.dumps(self.result.to_dict(), indent=2))
        return self.state_store.describe(relative)


def _ancestors(path_lower: str) -> list[str]:
    """Return every folder above a path: "/a/b/c.csv" gives ["/a", "/a/b"]."""
    parts = path_lower.split("/")
    return ["/".join(parts[:end]) for end in range(2, len(parts))]


def _is_cursor_reset(exc: ApiError) -> bool:
    error = exc.error
    return isinstance(error, ListFolderContinueError) and error.is_reset()


def _is_not_found(exc: ApiError) -> bool:
    error = exc.error
    return isinstance(error, DownloadError) and error.is_path() and error.get_path().is_not_found()


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.isoformat(timespec="seconds")
