"""Where pulled files, state and manifests are written.

A store is a directory-like place addressed by POSIX-style relative paths.
:class:`LocalStore` is a directory on disk. :class:`FsspecStore` is anything
`fsspec <https://filesystem-spec.readthedocs.io>`_ can reach by URL, such as
``s3://bucket/prefix`` or ``gs://bucket/prefix``.
"""

from __future__ import annotations

import contextlib
import os
import sys
import tempfile
import threading
from abc import ABC, abstractmethod
from collections.abc import Iterator
from pathlib import Path, PurePosixPath
from typing import Any

from .hashing import content_hash


class StoreError(Exception):
    """The destination cannot be opened."""


class StoreBusyError(StoreError):
    """Another run holds the lock on this store."""


class Store(ABC):
    """A destination for files, addressed by relative POSIX paths."""

    @abstractmethod
    def describe(self, relative: str = "") -> str:
        """Return a human-readable location for the store or a path in it."""

    @abstractmethod
    def child(self, name: str) -> Store:
        """Return a store rooted at the subdirectory ``name``."""

    @abstractmethod
    def read_text(self, relative: str) -> str | None:
        """Return a file's text, or ``None`` if it does not exist."""

    @abstractmethod
    def write_text(self, relative: str, text: str) -> None:
        """Create or replace a text file."""

    @abstractmethod
    def matches(self, relative: str, expected_hash: str, recorded_hash: str | None) -> bool:
        """Return whether the stored file already has content ``expected_hash``.

        ``recorded_hash`` is the hash saved when this tool last wrote the file,
        for stores where reading the file back to hash it would be costly.
        """

    @abstractmethod
    def stage(self, relative: str) -> Path:
        """Return a local path to download into before :meth:`commit`."""

    @abstractmethod
    def commit(self, relative: str, staged: Path, mtime: int | None) -> None:
        """Put the verified file at ``staged`` in place as ``relative``."""

    @abstractmethod
    def discard(self, relative: str, staged: Path) -> None:
        """Clean up after :meth:`stage`, whether or not the file was committed."""

    @abstractmethod
    def remove(self, relative: str) -> bool:
        """Delete a file. Return whether there was one to delete."""

    @abstractmethod
    def same_file(self, first: str, second: str) -> bool:
        """Return whether two relative paths name the same stored file."""

    @contextlib.contextmanager
    def lock(self) -> Iterator[None]:
        """Hold an exclusive lock on the store, where the store supports one.

        Raises :class:`StoreBusyError` if another run already holds it. The
        default does nothing.
        """
        yield


class LocalStore(Store):
    """A directory on the local filesystem."""

    def __init__(self, root: str | os.PathLike[str]) -> None:
        self.root = Path(root).absolute()
        # Transfers run on several threads. Creating a file's folders and
        # pruning emptied ones must not interleave, or one thread can remove a
        # folder another has just made.
        self._folders_lock = threading.Lock()

    def describe(self, relative: str = "") -> str:
        return str(self._path(relative)) if relative else str(self.root)

    def child(self, name: str) -> LocalStore:
        return LocalStore(self.root / name)

    def read_text(self, relative: str) -> str | None:
        try:
            return self._path(relative).read_text(encoding="utf-8")
        except FileNotFoundError:
            return None

    def write_text(self, relative: str, text: str) -> None:
        path = self._path(relative)
        path.parent.mkdir(parents=True, exist_ok=True)
        partial = path.with_name(path.name + ".tmp")
        with open(partial, "w", encoding="utf-8") as handle:
            handle.write(text)
            handle.flush()
            # State must survive a crash right after the rename.
            os.fsync(handle.fileno())
        os.replace(partial, path)

    def matches(self, relative: str, expected_hash: str, recorded_hash: str | None) -> bool:
        # Local reads are cheap, so trust the bytes on disk over the record.
        path = self._path(relative)
        return path.is_file() and content_hash(path) == expected_hash

    def stage(self, relative: str) -> Path:
        # Same directory as the target, so the final rename is atomic.
        path = self._path(relative)
        partial = path.with_name(f".{path.name}.part")
        with self._folders_lock:
            try:
                path.parent.mkdir(parents=True, exist_ok=True)
            except (FileExistsError, NotADirectoryError) as exc:
                raise StoreError(
                    f"cannot create the folder for {path}: a file is in the way. "
                    "Move or delete it, then run again"
                ) from exc
            # Creating the file now keeps the folder from looking empty to a
            # concurrent prune.
            partial.touch()
        return partial

    def commit(self, relative: str, staged: Path, mtime: int | None) -> None:
        if mtime is not None:
            os.utime(staged, (mtime, mtime))
        path = self._path(relative)
        if path.is_dir():
            try:
                with self._folders_lock:
                    _remove_empty_tree(path)
            except OSError as exc:
                raise StoreError(
                    f"cannot write {path}: a folder that is not empty is in the way. "
                    "Move or delete it, then run again"
                ) from exc
        os.replace(staged, path)

    def discard(self, relative: str, staged: Path) -> None:
        with self._folders_lock:
            staged.unlink(missing_ok=True)
            # stage() may have created folders for a file that never arrived.
            self._prune_empty_folders(staged.parent)

    def remove(self, relative: str) -> bool:
        path = self._path(relative)
        if not path.is_file():
            return False
        with self._folders_lock:
            path.unlink()
            self._prune_empty_folders(path.parent)
        return True

    def _prune_empty_folders(self, directory: Path) -> None:
        while directory != self.root and self.root in directory.parents:
            try:
                directory.rmdir()
            except OSError:
                break
            directory = directory.parent

    def same_file(self, first: str, second: str) -> bool:
        a, b = self._path(first), self._path(second)
        return a.exists() and b.exists() and a.samefile(b)

    @contextlib.contextmanager
    def lock(self) -> Iterator[None]:
        self.root.mkdir(parents=True, exist_ok=True)
        with open(self.root / "lock", "a+b") as handle:
            try:
                _lock_file(handle.fileno())
            except OSError as exc:
                raise StoreBusyError(f"another dbxdelta run is already using {self.root}") from exc
            try:
                yield
            finally:
                _unlock_file(handle.fileno())

    def _path(self, relative: str) -> Path:
        return self.root.joinpath(*PurePosixPath(relative).parts)


class FsspecStore(Store):
    """A location reachable through fsspec, given as a URL.

    Needs the ``fsspec`` package and the backend for the URL's scheme, for
    example ``s3fs`` for ``s3://``. Extra keyword arguments are passed to the
    filesystem, as fsspec's ``storage_options``.
    """

    def __init__(self, url: str, **storage_options: Any) -> None:
        try:
            from fsspec.core import url_to_fs
        except ImportError as exc:
            raise StoreError(
                f"{url!r} needs fsspec; install it with the backend for your storage, "
                'for example: pip install "dbxdelta[s3]"'
            ) from exc
        try:
            self.fs, root = url_to_fs(url, **storage_options)
        except (ImportError, ValueError) as exc:
            raise StoreError(f"cannot open {url!r}: {exc}") from exc
        self.url = url.rstrip("/")
        self._root = root.rstrip("/")
        self._options = storage_options

    def describe(self, relative: str = "") -> str:
        return f"{self.url}/{relative}" if relative else self.url

    def child(self, name: str) -> FsspecStore:
        return FsspecStore(f"{self.url}/{name}", **self._options)

    def read_text(self, relative: str) -> str | None:
        try:
            data: bytes = self.fs.cat_file(self._path(relative))
            return data.decode("utf-8")
        except FileNotFoundError:
            return None

    def write_text(self, relative: str, text: str) -> None:
        path = self._path(relative)
        self.fs.makedirs(path.rsplit("/", 1)[0], exist_ok=True)
        self.fs.pipe_file(path, text.encode("utf-8"))

    def matches(self, relative: str, expected_hash: str, recorded_hash: str | None) -> bool:
        # Hashing would mean downloading the object again; rely on the record
        # of what was written, and on the object still being there.
        return recorded_hash == expected_hash and self.fs.exists(self._path(relative))

    def stage(self, relative: str) -> Path:
        handle, name = tempfile.mkstemp(prefix="dbxdelta-", suffix=".part")
        os.close(handle)
        return Path(name)

    def commit(self, relative: str, staged: Path, mtime: int | None) -> None:
        path = self._path(relative)
        self.fs.makedirs(path.rsplit("/", 1)[0], exist_ok=True)
        self.fs.put_file(str(staged), path)

    def discard(self, relative: str, staged: Path) -> None:
        staged.unlink(missing_ok=True)

    def remove(self, relative: str) -> bool:
        path = self._path(relative)
        if not self.fs.exists(path):
            return False
        self.fs.rm_file(path)
        # Filesystems with real directories keep the emptied ones, which would
        # block a file of the same name. Object stores have none to remove.
        parent = path.rsplit("/", 1)[0]
        while len(parent) > len(self._root):
            try:
                if self.fs.ls(parent, detail=False):
                    break
                self.fs.rmdir(parent)
            except Exception:
                break
            parent = parent.rsplit("/", 1)[0]
        return True

    def same_file(self, first: str, second: str) -> bool:
        return first == second

    def _path(self, relative: str) -> str:
        return f"{self._root}/{relative}"


def _remove_empty_tree(directory: Path) -> None:
    """Remove a folder that holds nothing but empty folders; else raise OSError."""
    for child in directory.iterdir():
        if not child.is_dir() or child.is_symlink():
            raise OSError(f"{directory} is not empty")
        _remove_empty_tree(child)
    directory.rmdir()


if sys.platform == "win32":
    import msvcrt

    def _lock_file(fd: int) -> None:
        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)

    def _unlock_file(fd: int) -> None:
        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)

else:
    import fcntl

    def _lock_file(fd: int) -> None:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def _unlock_file(fd: int) -> None:
        fcntl.flock(fd, fcntl.LOCK_UN)


def open_store(destination: str | os.PathLike[str] | Store) -> Store:
    """Return a store for a local path, an fsspec URL, or an existing store."""
    if isinstance(destination, Store):
        return destination
    if isinstance(destination, str) and "://" in destination:
        return FsspecStore(destination)
    return LocalStore(destination)
