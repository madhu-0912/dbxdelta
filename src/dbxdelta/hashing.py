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


def content_hash_stream(stream: BinaryIO, *, block_size: int = BLOCK_SIZE) -> str:
    """Return the Dropbox content hash of a binary stream as lowercase hex."""
    overall = hashlib.sha256()
    while True:
        block = _read_block(stream, block_size)
        if not block:
            break
        overall.update(hashlib.sha256(block).digest())
    return overall.hexdigest()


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


def _read_block(stream: BinaryIO, block_size: int) -> bytes:
    # A single read() may return fewer bytes than asked for; block boundaries
    # must be exact, so keep reading until the block is full or the stream ends.
    parts = []
    remaining = block_size
    while remaining:
        chunk = stream.read(remaining)
        if not chunk:
            break
        parts.append(chunk)
        remaining -= len(chunk)
    return b"".join(parts)
