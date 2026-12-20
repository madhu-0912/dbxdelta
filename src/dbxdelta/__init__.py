"""Incremental, verified ingestion of Dropbox folders."""

from .auth import CredentialsError, client_from_env
from .hashing import content_hash, content_hash_bytes, content_hash_stream
from .pull import Entry, HashMismatchError, PullResult, pull
from .state import StateError
from .stores import FsspecStore, LocalStore, Store, StoreError

__version__ = "0.1.0"

__all__ = [
    "CredentialsError",
    "Entry",
    "FsspecStore",
    "HashMismatchError",
    "LocalStore",
    "PullResult",
    "StateError",
    "Store",
    "StoreError",
    "__version__",
    "client_from_env",
    "content_hash",
    "content_hash_bytes",
    "content_hash_stream",
    "pull",
]
