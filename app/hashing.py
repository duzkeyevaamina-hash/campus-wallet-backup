"""SHA-256 helpers.

SHA-256 is a cryptographic hash: any change in the bytes (even one bit)
gives a completely different 64-hex-character digest. If two digests are
equal, the files are byte-identical for all practical purposes.

Note: S3/MinIO ETags are NOT used for verification - for simple uploads
they are MD5, and for multipart uploads they are not a hash of the file
at all. We always re-read the bytes and compute SHA-256 ourselves.
"""
from __future__ import annotations

import hashlib
from typing import Iterable

CHUNK_SIZE = 1024 * 1024  # 1 MiB


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_chunks(chunks: Iterable[bytes]) -> str:
    """Hash a stream chunk by chunk, so big files never sit fully in memory."""
    digest = hashlib.sha256()
    for chunk in chunks:
        digest.update(chunk)
    return digest.hexdigest()


def sha256_file(path: str) -> str:
    with open(path, "rb") as fh:
        return sha256_chunks(iter(lambda: fh.read(CHUNK_SIZE), b""))
