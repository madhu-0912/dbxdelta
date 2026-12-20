"""Dropbox content hash.

Dropbox reports a ``content_hash`` for every file. It is computed by splitting
the file into 4 MiB blocks, taking the SHA-256 of each block, concatenating the
raw digests and taking the SHA-256 of that. Computing the same value locally
lets a download be verified without trusting the transfer.
"""

from __future__ import annotations

import hashlib
import os
from typing import BinaryIO

BLOCK_SIZE = 4 * 1024 * 1024
_READ_SIZE = 1024 * 1024


class ContentHasher:
    """Computes a Dropbox content hash from data fed in pieces of any size.

    Lets a download be hashed as it streams to disk, without a second read.
    """

    def __init__(self, *, block_size: int = BLOCK_SIZE) -> None:
        if block_size <= 0:
            raise ValueError("block_size must be positive")
        self._block_size = block_size
        self._overall = hashlib.sha256()
        self._block = hashlib.sha256()
        self._filled = 0

    def update(self, data: bytes | bytearray | memoryview) -> None:
        view = memoryview(data)
        while len(view):
            take = min(len(view), self._block_size - self._filled)
            self._block.update(view[:take])
            self._filled += take
            view = view[take:]
            if self._filled == self._block_size:
                self._overall.update(self._block.digest())
                self._block = hashlib.sha256()
                self._filled = 0

    def hexdigest(self) -> str:
        overall = self._overall.copy()
        if self._filled:
            overall.update(self._block.digest())
        return overall.hexdigest()


def content_hash_stream(stream: BinaryIO, *, block_size: int = BLOCK_SIZE) -> str:
    """Return the Dropbox content hash of a binary stream as lowercase hex."""
    hasher = ContentHasher(block_size=block_size)
    while chunk := stream.read(_READ_SIZE):
        hasher.update(chunk)
    return hasher.hexdigest()


def content_hash(path: str | os.PathLike[str], *, block_size: int = BLOCK_SIZE) -> str:
    """Return the Dropbox content hash of the file at ``path``."""
    with open(path, "rb") as stream:
        return content_hash_stream(stream, block_size=block_size)


def content_hash_bytes(data: bytes, *, block_size: int = BLOCK_SIZE) -> str:
    """Return the Dropbox content hash of an in-memory byte string."""
    overall = hashlib.sha256()
    for start in range(0, len(data), block_size):
        overall.update(hashlib.sha256(data[start : start + block_size]).digest())
    return overall.hexdigest()
