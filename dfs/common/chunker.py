"""
File chunking and reassembly utilities.
"""

import hashlib
import os
from typing import Iterator


DEFAULT_CHUNK_SIZE = 1024 * 1024  # 1 MB


def chunk_file(filepath: str, chunk_size: int = DEFAULT_CHUNK_SIZE) -> Iterator[tuple[int, bytes, str]]:
    """
    Split a file into chunks.
    Yields (chunk_index, chunk_data, chunk_hash) tuples.
    """
    index = 0
    with open(filepath, "rb") as f:
        while True:
            data = f.read(chunk_size)
            if not data:
                break
            chunk_hash = hashlib.sha256(data).hexdigest()
            yield index, data, chunk_hash
            index += 1


def chunk_bytes(data: bytes, chunk_size: int = DEFAULT_CHUNK_SIZE) -> list[tuple[int, bytes, str]]:
    """Split bytes into chunks. Returns list of (index, data, hash)."""
    chunks = []
    for i in range(0, len(data), chunk_size):
        chunk = data[i : i + chunk_size]
        chunk_hash = hashlib.sha256(chunk).hexdigest()
        chunks.append((len(chunks), chunk, chunk_hash))
    return chunks


def reassemble_chunks(chunks: list[tuple[int, bytes]], output_path: str) -> str:
    """
    Reassemble ordered chunks into a file.
    chunks: list of (chunk_index, chunk_data) sorted by index.
    Returns the SHA-256 hash of the reassembled file.
    """
    os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
    file_hash = hashlib.sha256()
    sorted_chunks = sorted(chunks, key=lambda c: c[0])
    with open(output_path, "wb") as f:
        for _, data in sorted_chunks:
            f.write(data)
            file_hash.update(data)
    return file_hash.hexdigest()


def compute_file_hash(filepath: str) -> str:
    """Compute SHA-256 hash of a file."""
    h = hashlib.sha256()
    with open(filepath, "rb") as f:
        while True:
            data = f.read(65536)
            if not data:
                break
            h.update(data)
    return h.hexdigest()
