"""
Metadata manager for the distributed file system.
Tracks files (with versioning), chunks, node assignments, and replication state.
"""

import json
import os
import threading
import time
import uuid
import logging
from typing import Any

logger = logging.getLogger(__name__)


class FileMetadata:
    """Metadata for a single file version."""

    def __init__(self, filename: str, file_hash: str, total_chunks: int,
                 file_size: int, created_at: float | None = None,
                 version: int = 1, version_id: str | None = None):
        self.filename = filename
        self.file_hash = file_hash
        self.total_chunks = total_chunks
        self.file_size = file_size
        self.created_at = created_at or time.time()
        self.version = version
        self.version_id = version_id or str(uuid.uuid4())
        # chunk_index -> list of node_ids storing that chunk
        self.chunk_locations: dict[int, list[str]] = {}
        # chunk_index -> chunk_hash
        self.chunk_hashes: dict[int, str] = {}

    def to_dict(self) -> dict[str, Any]:
        return {
            "filename": self.filename,
            "file_hash": self.file_hash,
            "total_chunks": self.total_chunks,
            "file_size": self.file_size,
            "created_at": self.created_at,
            "version": self.version,
            "version_id": self.version_id,
            "chunk_locations": {str(k): v for k, v in self.chunk_locations.items()},
            "chunk_hashes": {str(k): v for k, v in self.chunk_hashes.items()},
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "FileMetadata":
        fm = cls(
            filename=data["filename"],
            file_hash=data["file_hash"],
            total_chunks=data["total_chunks"],
            file_size=data["file_size"],
            created_at=data.get("created_at"),
            version=data.get("version", 1),
            version_id=data.get("version_id"),
        )
        fm.chunk_locations = {int(k): v for k, v in data.get("chunk_locations", {}).items()}
        fm.chunk_hashes = {int(k): v for k, v in data.get("chunk_hashes", {}).items()}
        return fm

    def to_summary(self) -> dict[str, Any]:
        """Return lightweight summary for version listing."""
        return {
            "version": self.version,
            "version_id": self.version_id,
            "file_hash": self.file_hash,
            "file_size": self.file_size,
            "total_chunks": self.total_chunks,
            "stored_chunks": len(self.chunk_locations),
            "created_at": self.created_at,
        }


class StorageNodeInfo:
    """Tracks a storage node's state."""

    def __init__(self, node_id: str, host: str, port: int):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.alive = True
        self.last_heartbeat = time.time()
        self.stored_chunks: set[str] = set()  # set of "filename:chunk_index"
        self.available_space: int = 0  # bytes, reported by node
        # Integrity verification stats from this node
        self.integrity_stats: dict[str, Any] = {
            "verified_chunks": 0,
            "corrupt_chunks": 0,
            "last_checked": None,
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "host": self.host,
            "port": self.port,
            "alive": self.alive,
            "last_heartbeat": self.last_heartbeat,
            "stored_chunks": list(self.stored_chunks),
            "available_space": self.available_space,
            "integrity_stats": self.integrity_stats,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "StorageNodeInfo":
        node = cls(data["node_id"], data["host"], data["port"])
        node.alive = data.get("alive", True)
        node.last_heartbeat = data.get("last_heartbeat", time.time())
        node.stored_chunks = set(data.get("stored_chunks", []))
        node.available_space = data.get("available_space", 0)
        node.integrity_stats = data.get("integrity_stats", {
            "verified_chunks": 0,
            "corrupt_chunks": 0,
            "last_checked": None,
        })
        return node


class MetadataManager:
    """Thread-safe metadata manager with persistence and file versioning."""

    def __init__(self, persist_path: str):
        self.persist_path = persist_path
        self._lock = threading.RLock()
        self.files: dict[str, FileMetadata] = {}
        self.nodes: dict[str, StorageNodeInfo] = {}
        # Versions: filename -> list of older FileMetadata (newest-first in list = oldest version)
        self.file_versions: dict[str, list[FileMetadata]] = {}
        self._load()

    def _load(self) -> None:
        """Load metadata from disk."""
        if os.path.exists(self.persist_path):
            try:
                with open(self.persist_path, "r") as f:
                    data = json.load(f)
                for fname, fdata in data.get("files", {}).items():
                    self.files[fname] = FileMetadata.from_dict(fdata)
                for nid, ndata in data.get("nodes", {}).items():
                    self.nodes[nid] = StorageNodeInfo.from_dict(ndata)
                for fname, versions in data.get("file_versions", {}).items():
                    self.file_versions[fname] = [FileMetadata.from_dict(v) for v in versions]
                logger.info("Loaded metadata: %d files, %d nodes", len(self.files), len(self.nodes))
            except Exception as e:
                logger.error("Failed to load metadata: %s", e)

    def persist(self) -> None:
        """Save metadata to disk."""
        with self._lock:
            os.makedirs(os.path.dirname(self.persist_path) or ".", exist_ok=True)
            data = {
                "files": {k: v.to_dict() for k, v in self.files.items()},
                "nodes": {k: v.to_dict() for k, v in self.nodes.items()},
                "file_versions": {
                    fname: [v.to_dict() for v in versions]
                    for fname, versions in self.file_versions.items()
                },
            }
            tmp_path = self.persist_path + ".tmp"
            with open(tmp_path, "w") as f:
                json.dump(data, f, indent=2)
            os.replace(tmp_path, self.persist_path)

    # ── Node Management ────────────────────────────────────────

    def register_node(self, node_id: str, host: str, port: int) -> None:
        with self._lock:
            if node_id in self.nodes:
                self.nodes[node_id].host = host
                self.nodes[node_id].port = port
                self.nodes[node_id].alive = True
                self.nodes[node_id].last_heartbeat = time.time()
            else:
                self.nodes[node_id] = StorageNodeInfo(node_id, host, port)
            self.persist()

    def update_heartbeat(self, node_id: str, available_space: int = 0) -> None:
        with self._lock:
            if node_id in self.nodes:
                self.nodes[node_id].last_heartbeat = time.time()
                self.nodes[node_id].alive = True
                self.nodes[node_id].available_space = available_space

    def mark_node_dead(self, node_id: str) -> None:
        with self._lock:
            if node_id in self.nodes:
                self.nodes[node_id].alive = False
                logger.warning("Node %s marked as DEAD", node_id)
            self.persist()

    def remove_dead_nodes(self) -> list[str]:
        """Remove all dead node records. Returns list of removed node IDs."""
        with self._lock:
            dead = [nid for nid, n in self.nodes.items() if not n.alive]
            for nid in dead:
                del self.nodes[nid]
            if dead:
                self.persist()
            return dead

    def update_integrity_stats(self, node_id: str, stats: dict) -> None:
        with self._lock:
            if node_id in self.nodes:
                self.nodes[node_id].integrity_stats = stats

    def get_alive_nodes(self) -> list[StorageNodeInfo]:
        with self._lock:
            return [n for n in self.nodes.values() if n.alive]

    def select_nodes_for_storage(self, replication_factor: int) -> list[StorageNodeInfo]:
        """Select nodes for storing a chunk, preferring nodes with most space."""
        with self._lock:
            alive = self.get_alive_nodes()
            alive.sort(key=lambda n: n.available_space, reverse=True)
            return alive[:replication_factor]

    # ── File + Versioning ──────────────────────────────────────

    def register_file(self, filename: str, file_hash: str, total_chunks: int,
                      file_size: int) -> FileMetadata:
        """Register a file. If it already exists, the current becomes a version."""
        with self._lock:
            if filename in self.files:
                old = self.files[filename]
                if filename not in self.file_versions:
                    self.file_versions[filename] = []
                self.file_versions[filename].append(old)
                new_version = old.version + 1
            else:
                new_version = 1

            fm = FileMetadata(filename, file_hash, total_chunks, file_size,
                              version=new_version)
            self.files[filename] = fm
            self.persist()
            return fm

    def record_chunk_storage(self, filename: str, chunk_index: int,
                             chunk_hash: str, node_id: str) -> None:
        with self._lock:
            if filename not in self.files:
                return
            fm = self.files[filename]
            if chunk_index not in fm.chunk_locations:
                fm.chunk_locations[chunk_index] = []
            if node_id not in fm.chunk_locations[chunk_index]:
                fm.chunk_locations[chunk_index].append(node_id)
            fm.chunk_hashes[chunk_index] = chunk_hash
            if node_id in self.nodes:
                self.nodes[node_id].stored_chunks.add(f"{filename}:{chunk_index}")
            self.persist()

    def get_file_metadata(self, filename: str) -> FileMetadata | None:
        with self._lock:
            return self.files.get(filename)

    def get_versions(self, filename: str) -> list[dict[str, Any]]:
        """Return summaries of all versions (current + older), newest first."""
        with self._lock:
            result = []
            current = self.files.get(filename)
            if current:
                d = current.to_summary()
                d["is_current"] = True
                result.append(d)
            for old in reversed(self.file_versions.get(filename, [])):
                d = old.to_summary()
                d["is_current"] = False
                result.append(d)
            return result

    def get_file_metadata_by_version(self, filename: str,
                                     version_id: str) -> FileMetadata | None:
        """Return metadata for a specific version."""
        with self._lock:
            current = self.files.get(filename)
            if current and current.version_id == version_id:
                return current
            for fm in self.file_versions.get(filename, []):
                if fm.version_id == version_id:
                    return fm
            return None

    def delete_version(self, filename: str, version_id: str) -> FileMetadata | None:
        """
        Delete a specific version. If it's the current version, promote the
        most recent older version. Returns the deleted FileMetadata or None.
        """
        with self._lock:
            current = self.files.get(filename)
            if current and current.version_id == version_id:
                # Deleting current version — promote previous if any
                older = self.file_versions.get(filename, [])
                if older:
                    self.files[filename] = older.pop()
                    self.file_versions[filename] = older
                else:
                    del self.files[filename]
                    self.file_versions.pop(filename, None)
                self.persist()
                return current

            # Deleting an older version
            versions = self.file_versions.get(filename, [])
            for i, fm in enumerate(versions):
                if fm.version_id == version_id:
                    versions.pop(i)
                    self.file_versions[filename] = versions
                    self.persist()
                    return fm
            return None

    def delete_file(self, filename: str) -> FileMetadata | None:
        """Delete current version and all older versions."""
        with self._lock:
            fm = self.files.pop(filename, None)
            if fm:
                # Clean up node chunk tracking
                for idx, node_ids in fm.chunk_locations.items():
                    for nid in node_ids:
                        if nid in self.nodes:
                            self.nodes[nid].stored_chunks.discard(f"{filename}:{idx}")
                # Also purge all old versions' node tracking
                for old_fm in self.file_versions.pop(filename, []):
                    for idx, node_ids in old_fm.chunk_locations.items():
                        for nid in node_ids:
                            if nid in self.nodes:
                                self.nodes[nid].stored_chunks.discard(f"{filename}:{idx}")
                self.persist()
            return fm

    def list_files(self) -> list[dict[str, Any]]:
        with self._lock:
            result = []
            for fname, fm in self.files.items():
                stored_chunks = len(fm.chunk_locations)
                older_versions = len(self.file_versions.get(fname, []))
                result.append({
                    "filename": fname,
                    "size": fm.file_size,
                    "chunks": fm.total_chunks,
                    "stored_chunks": stored_chunks,
                    "hash": fm.file_hash,
                    "created_at": fm.created_at,
                    "version": fm.version,
                    "version_id": fm.version_id,
                    "older_versions": older_versions,
                })
            return result

    def get_under_replicated_chunks(self, replication_factor: int) -> list[dict[str, Any]]:
        """Find chunks that have fewer replicas than required."""
        with self._lock:
            results = []
            for fname, fm in self.files.items():
                for idx in range(fm.total_chunks):
                    locations = fm.chunk_locations.get(idx, [])
                    alive_locations = [nid for nid in locations if
                                       nid in self.nodes and self.nodes[nid].alive]
                    if len(alive_locations) < replication_factor:
                        results.append({
                            "filename": fname,
                            "chunk_index": idx,
                            "chunk_hash": fm.chunk_hashes.get(idx, ""),
                            "current_nodes": alive_locations,
                            "needed": replication_factor - len(alive_locations),
                        })
            return results

    def get_status(self) -> dict[str, Any]:
        with self._lock:
            alive = [n for n in self.nodes.values() if n.alive]
            dead = [n for n in self.nodes.values() if not n.alive]
            return {
                "total_files": len(self.files),
                "total_nodes": len(self.nodes),
                "alive_nodes": len(alive),
                "dead_nodes": len(dead),
                "nodes": {nid: n.to_dict() for nid, n in self.nodes.items()},
                "total_storage": sum(n.available_space for n in alive),
            }
