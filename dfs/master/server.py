"""
Master Server - coordinates the distributed file system.
Handles client requests, manages metadata, monitors storage nodes.
"""

import socket
import threading
import logging
import time
import os
import base64
import signal
import sys

from dfs.common.protocol import (
    send_message, recv_message, send_binary, recv_binary,
    MSG_UPLOAD_REQUEST, MSG_UPLOAD_RESPONSE,
    MSG_CHUNK_STORE, MSG_CHUNK_STORE_ACK,
    MSG_CHUNK_RETRIEVE, MSG_CHUNK_RETRIEVE_RESPONSE,
    MSG_DOWNLOAD_REQUEST, MSG_DOWNLOAD_RESPONSE,
    MSG_DELETE_REQUEST, MSG_DELETE_RESPONSE,
    MSG_LIST_REQUEST, MSG_LIST_RESPONSE,
    MSG_HEARTBEAT, MSG_HEARTBEAT_ACK,
    MSG_NODE_REGISTER, MSG_NODE_REGISTER_ACK,
    MSG_STATUS_REQUEST, MSG_STATUS_RESPONSE,
    MSG_CHUNK_DELETE, MSG_CHUNK_DELETE_ACK,
    MSG_LIST_VERSIONS_REQUEST, MSG_LIST_VERSIONS_RESPONSE,
    MSG_DELETE_VERSION_REQUEST, MSG_DELETE_VERSION_RESPONSE,
    MSG_EVENTS_REQUEST, MSG_EVENTS_RESPONSE,
    MSG_INTEGRITY_REPORT, MSG_INTEGRITY_ACK,
    MSG_ADMIN_REQUEST, MSG_ADMIN_RESPONSE,
    MSG_ERROR,
)
from dfs.common.vector_clock import VectorClock
from dfs.common.config import load_config
from dfs.master.metadata import MetadataManager
from dfs.master.activity_log import (
    ActivityLog,
    EV_FILE_UPLOADED, EV_FILE_DOWNLOADED, EV_FILE_DELETED, EV_FILE_VERSIONED,
    EV_NODE_JOINED, EV_NODE_DIED, EV_CHUNK_REPLICATED,
    EV_INTEGRITY_OK, EV_INTEGRITY_FAIL, EV_INTEGRITY_CORRUPT,
)

logger = logging.getLogger(__name__)


class MasterServer:
    def __init__(self, config_path: str | None = None):
        self.config = load_config(config_path)
        mc = self.config["master"]
        self.host = mc["host"]
        self.port = mc["port"]
        self.heartbeat_interval = mc["heartbeat_interval"]
        self.heartbeat_timeout = mc["heartbeat_timeout"]
        self.replication_factor = mc["replication_factor"]
        self.chunk_size = mc["chunk_size"]
        self.metadata = MetadataManager(mc["metadata_persist_path"])
        self.clock = VectorClock("master")
        self.activity_log = ActivityLog(log_file="./logs/activity.jsonl")
        self._running = False
        self._server_socket: socket.socket | None = None
        # Event for waking up replication monitor early
        self._repl_event = threading.Event()
        self._setup_logging()

    def _setup_logging(self):
        lc = self.config["logging"]
        os.makedirs(os.path.dirname(lc["file"]) or ".", exist_ok=True)
        logging.basicConfig(
            level=getattr(logging, lc["level"]),
            format=lc["format"],
            handlers=[
                logging.StreamHandler(),
                logging.FileHandler(lc["file"]),
            ],
        )

    def start(self):
        self._running = True
        self._server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_socket.bind((self.host, self.port))
        self._server_socket.listen(50)
        self._server_socket.settimeout(1.0)

        logger.info("Master server started on %s:%d", self.host, self.port)
        logger.info("Replication factor: %d, Chunk size: %d bytes",
                     self.replication_factor, self.chunk_size)

        threading.Thread(target=self._heartbeat_monitor, daemon=True).start()
        threading.Thread(target=self._replication_monitor, daemon=True).start()

        try:
            while self._running:
                try:
                    client_sock, addr = self._server_socket.accept()
                    t = threading.Thread(target=self._handle_connection,
                                         args=(client_sock, addr), daemon=True)
                    t.start()
                except socket.timeout:
                    continue
        except KeyboardInterrupt:
            logger.info("Shutting down master server...")
        finally:
            self.stop()

    def stop(self):
        self._running = False
        if self._server_socket:
            self._server_socket.close()
        self.metadata.persist()
        logger.info("Master server stopped.")

    def _handle_connection(self, sock: socket.socket, addr: tuple):
        try:
            msg = recv_message(sock)
            if not msg:
                return

            vc = msg.get("vector_clock") or msg.get("timestamp", 0)
            self.clock.receive_event(vc)
            msg_type = msg.get("type")

            handlers = {
                MSG_NODE_REGISTER:          self._handle_node_register,
                MSG_HEARTBEAT:              self._handle_heartbeat,
                MSG_UPLOAD_REQUEST:         self._handle_upload_request,
                MSG_DOWNLOAD_REQUEST:       self._handle_download_request,
                MSG_DELETE_REQUEST:         self._handle_delete_request,
                MSG_LIST_REQUEST:           self._handle_list_request,
                MSG_STATUS_REQUEST:         self._handle_status_request,
                MSG_CHUNK_STORE_ACK:        self._handle_chunk_store_ack,
                MSG_LIST_VERSIONS_REQUEST:  self._handle_list_versions,
                MSG_DELETE_VERSION_REQUEST: self._handle_delete_version,
                MSG_EVENTS_REQUEST:         self._handle_events_request,
                MSG_INTEGRITY_REPORT:       self._handle_integrity_report,
                MSG_ADMIN_REQUEST:          self._handle_admin_request,
            }

            handler = handlers.get(msg_type)
            if handler:
                handler(sock, msg)
            else:
                send_message(sock, {
                    "type": MSG_ERROR,
                    "error": f"Unknown message type: {msg_type}",
                    "vector_clock": self.clock.send_event(),
                })
        except Exception as e:
            logger.error("Error handling connection from %s: %s", addr, e)
        finally:
            sock.close()

    # ── Node Registration & Heartbeat ──────────────────────────

    def _handle_node_register(self, sock: socket.socket, msg: dict):
        node_id = msg["node_id"]
        host = msg["host"]
        port = msg["port"]
        self.metadata.register_node(node_id, host, port)
        logger.info("Storage node registered: %s at %s:%d", node_id, host, port)
        self.activity_log.log(EV_NODE_JOINED,
                              f"Node {node_id} registered at {host}:{port}",
                              node_id=node_id)
        send_message(sock, {
            "type": MSG_NODE_REGISTER_ACK,
            "status": "ok",
            "node_id": node_id,
            "vector_clock": self.clock.send_event(),
        })

    def _handle_heartbeat(self, sock: socket.socket, msg: dict):
        node_id = msg["node_id"]
        available_space = msg.get("available_space", 0)
        self.metadata.update_heartbeat(node_id, available_space)
        send_message(sock, {
            "type": MSG_HEARTBEAT_ACK,
            "status": "ok",
            "vector_clock": self.clock.send_event(),
        })

    # ── File Operations ────────────────────────────────────────

    def _handle_upload_request(self, sock: socket.socket, msg: dict):
        filename = msg["filename"]
        file_size = msg["file_size"]
        file_hash = msg["file_hash"]
        total_chunks = msg["total_chunks"]

        alive_nodes = self.metadata.get_alive_nodes()
        if len(alive_nodes) < 1:
            send_message(sock, {
                "type": MSG_ERROR,
                "error": "No storage nodes available",
                "vector_clock": self.clock.send_event(),
            })
            return

        repl_factor = min(self.replication_factor, len(alive_nodes))
        is_new_version = filename in self.metadata.files

        fm = self.metadata.register_file(filename, file_hash, total_chunks, file_size)

        chunk_assignments = {}
        for i in range(total_chunks):
            nodes = self.metadata.select_nodes_for_storage(repl_factor)
            chunk_assignments[i] = [
                {"node_id": n.node_id, "host": n.host, "port": n.port}
                for n in nodes
            ]

        logger.info("Upload plan for '%s' v%d: %d chunks, replication=%d",
                     filename, fm.version, total_chunks, repl_factor)

        if is_new_version:
            self.activity_log.log(
                EV_FILE_VERSIONED,
                f"New version {fm.version} of '{filename}' ({self._fmt(file_size)})",
                filename=filename,
                extra={"version": fm.version, "version_id": fm.version_id},
            )
        else:
            self.activity_log.log(
                EV_FILE_UPLOADED,
                f"Uploaded '{filename}' ({self._fmt(file_size)}, {total_chunks} chunks)",
                filename=filename,
                extra={"version_id": fm.version_id},
            )

        send_message(sock, {
            "type": MSG_UPLOAD_RESPONSE,
            "status": "ok",
            "filename": filename,
            "chunk_size": self.chunk_size,
            "chunk_assignments": chunk_assignments,
            "replication_factor": repl_factor,
            "version": fm.version,
            "version_id": fm.version_id,
            "vector_clock": self.clock.send_event(),
        })

    def _handle_chunk_store_ack(self, sock: socket.socket, msg: dict):
        filename = msg["filename"]
        chunk_index = msg["chunk_index"]
        chunk_hash = msg["chunk_hash"]
        node_id = msg["node_id"]
        self.metadata.record_chunk_storage(filename, chunk_index, chunk_hash, node_id)
        logger.debug("Chunk %s:%d stored on %s", filename, chunk_index, node_id)
        send_message(sock, {
            "type": MSG_CHUNK_STORE_ACK,
            "status": "ok",
            "vector_clock": self.clock.send_event(),
        })

    def _handle_download_request(self, sock: socket.socket, msg: dict):
        filename = msg["filename"]
        version_id = msg.get("version_id")

        if version_id:
            fm = self.metadata.get_file_metadata_by_version(filename, version_id)
        else:
            fm = self.metadata.get_file_metadata(filename)

        if not fm:
            send_message(sock, {
                "type": MSG_ERROR,
                "error": f"File not found: {filename}",
                "vector_clock": self.clock.send_event(),
            })
            return

        chunk_locations = {}
        for idx in range(fm.total_chunks):
            nodes = fm.chunk_locations.get(idx, [])
            alive = [nid for nid in nodes
                     if nid in self.metadata.nodes and self.metadata.nodes[nid].alive]
            if not alive:
                send_message(sock, {
                    "type": MSG_ERROR,
                    "error": f"Chunk {idx} of '{filename}' is unavailable (all nodes dead)",
                    "vector_clock": self.clock.send_event(),
                })
                return
            node_info = self.metadata.nodes[alive[0]]
            chunk_locations[idx] = {
                "node_id": node_info.node_id,
                "host": node_info.host,
                "port": node_info.port,
                "chunk_hash": fm.chunk_hashes.get(idx, ""),
            }

        self.activity_log.log(
            EV_FILE_DOWNLOADED,
            f"Downloaded '{filename}' v{fm.version} ({self._fmt(fm.file_size)})",
            filename=filename,
            extra={"version_id": fm.version_id},
        )

        send_message(sock, {
            "type": MSG_DOWNLOAD_RESPONSE,
            "status": "ok",
            "filename": filename,
            "file_hash": fm.file_hash,
            "total_chunks": fm.total_chunks,
            "file_size": fm.file_size,
            "version": fm.version,
            "version_id": fm.version_id,
            "chunk_locations": chunk_locations,
            "vector_clock": self.clock.send_event(),
        })

    def _handle_delete_request(self, sock: socket.socket, msg: dict):
        filename = msg["filename"]
        fm = self.metadata.get_file_metadata(filename)
        if not fm:
            send_message(sock, {
                "type": MSG_ERROR,
                "error": f"File not found: {filename}",
                "vector_clock": self.clock.send_event(),
            })
            return

        for idx, node_ids in fm.chunk_locations.items():
            for nid in node_ids:
                if nid in self.metadata.nodes and self.metadata.nodes[nid].alive:
                    node = self.metadata.nodes[nid]
                    try:
                        self._send_chunk_delete(node.host, node.port, filename, idx)
                    except Exception as e:
                        logger.error("Failed to delete chunk %s:%d from %s: %s",
                                     filename, idx, nid, e)

        self.metadata.delete_file(filename)
        self.activity_log.log(EV_FILE_DELETED, f"Deleted '{filename}'", filename=filename)
        logger.info("File '%s' deleted", filename)

        send_message(sock, {
            "type": MSG_DELETE_RESPONSE,
            "status": "ok",
            "filename": filename,
            "vector_clock": self.clock.send_event(),
        })

    def _send_chunk_delete(self, host: str, port: int, filename: str, chunk_index: int):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(5)
            s.connect((host, port))
            send_message(s, {
                "type": MSG_CHUNK_DELETE,
                "filename": filename,
                "chunk_index": chunk_index,
                "vector_clock": self.clock.send_event(),
            })
            return recv_message(s)

    def _handle_list_request(self, sock: socket.socket, msg: dict):
        files = self.metadata.list_files()
        send_message(sock, {
            "type": MSG_LIST_RESPONSE,
            "files": files,
            "vector_clock": self.clock.send_event(),
        })

    def _handle_status_request(self, sock: socket.socket, msg: dict):
        status = self.metadata.get_status()
        send_message(sock, {
            "type": MSG_STATUS_RESPONSE,
            "status": status,
            "vector_clock": self.clock.send_event(),
        })

    # ── Versioning ─────────────────────────────────────────────

    def _handle_list_versions(self, sock: socket.socket, msg: dict):
        filename = msg.get("filename", "")
        versions = self.metadata.get_versions(filename)
        send_message(sock, {
            "type": MSG_LIST_VERSIONS_RESPONSE,
            "filename": filename,
            "versions": versions,
            "vector_clock": self.clock.send_event(),
        })

    def _handle_delete_version(self, sock: socket.socket, msg: dict):
        filename = msg.get("filename", "")
        version_id = msg.get("version_id", "")
        fm = self.metadata.delete_version(filename, version_id)
        if not fm:
            send_message(sock, {
                "type": MSG_ERROR,
                "error": f"Version {version_id} not found for '{filename}'",
                "vector_clock": self.clock.send_event(),
            })
            return
        # Delete physical chunks from nodes
        for idx, node_ids in fm.chunk_locations.items():
            for nid in node_ids:
                if nid in self.metadata.nodes and self.metadata.nodes[nid].alive:
                    node = self.metadata.nodes[nid]
                    try:
                        self._send_chunk_delete(node.host, node.port, filename, idx)
                    except Exception:
                        pass
        send_message(sock, {
            "type": MSG_DELETE_VERSION_RESPONSE,
            "status": "ok",
            "filename": filename,
            "version_id": version_id,
            "vector_clock": self.clock.send_event(),
        })

    # ── Activity Log ───────────────────────────────────────────

    def _handle_events_request(self, sock: socket.socket, msg: dict):
        limit = msg.get("limit", 50)
        events = self.activity_log.get_recent(limit)
        send_message(sock, {
            "type": MSG_EVENTS_RESPONSE,
            "events": events,
            "vector_clock": self.clock.send_event(),
        })

    # ── Integrity Reports ──────────────────────────────────────

    def _handle_integrity_report(self, sock: socket.socket, msg: dict):
        node_id = msg.get("node_id", "unknown")
        stats = msg.get("stats", {})
        corrupt_chunks = msg.get("corrupt_chunks", [])

        self.metadata.update_integrity_stats(node_id, stats)

        if corrupt_chunks:
            for cc in corrupt_chunks:
                logger.error("CORRUPTION on %s: %s chunk %d",
                             node_id, cc.get("filename"), cc.get("chunk_index"))
                self.activity_log.log(
                    EV_INTEGRITY_CORRUPT,
                    f"Corrupt chunk {cc.get('filename')}:{cc.get('chunk_index')} on {node_id}",
                    node_id=node_id,
                    filename=cc.get("filename"),
                )
                # Trigger re-replication for corrupt chunk
                chunk_info = {
                    "filename": cc.get("filename"),
                    "chunk_index": cc.get("chunk_index"),
                    "chunk_hash": cc.get("expected_hash", ""),
                    "current_nodes": [n for n in
                                      self.metadata.files.get(
                                          cc.get("filename", ""), type("", (), {"chunk_locations": {}})()
                                      ).chunk_locations.get(cc.get("chunk_index", 0), [])
                                      if n != node_id],
                    "needed": 1,
                }
                try:
                    self._re_replicate_chunk(chunk_info)
                except Exception:
                    pass
        else:
            self.activity_log.log(
                EV_INTEGRITY_OK,
                f"Integrity check OK on {node_id}: {stats.get('verified_chunks', 0)} chunks verified",
                node_id=node_id,
            )

        send_message(sock, {
            "type": MSG_INTEGRITY_ACK,
            "status": "ok",
            "vector_clock": self.clock.send_event(),
        })

    # ── Admin Operations ───────────────────────────────────────

    def _handle_admin_request(self, sock: socket.socket, msg: dict):
        action = msg.get("action")

        if action == "get_under_replicated":
            chunks = self.metadata.get_under_replicated_chunks(self.replication_factor)
            send_message(sock, {
                "type": MSG_ADMIN_RESPONSE,
                "action": action,
                "under_replicated": chunks,
                "vector_clock": self.clock.send_event(),
            })

        elif action == "trigger_replication":
            self._repl_event.set()
            send_message(sock, {
                "type": MSG_ADMIN_RESPONSE,
                "action": action,
                "status": "triggered",
                "vector_clock": self.clock.send_event(),
            })

        elif action == "remove_dead_nodes":
            removed = self.metadata.remove_dead_nodes()
            send_message(sock, {
                "type": MSG_ADMIN_RESPONSE,
                "action": action,
                "removed": removed,
                "vector_clock": self.clock.send_event(),
            })

        elif action == "get_integrity_stats":
            stats = {
                nid: n.integrity_stats
                for nid, n in self.metadata.nodes.items()
            }
            send_message(sock, {
                "type": MSG_ADMIN_RESPONSE,
                "action": action,
                "integrity_stats": stats,
                "vector_clock": self.clock.send_event(),
            })

        else:
            send_message(sock, {
                "type": MSG_ERROR,
                "error": f"Unknown admin action: {action}",
                "vector_clock": self.clock.send_event(),
            })

    # ── Background Monitors ────────────────────────────────────

    def _heartbeat_monitor(self):
        while self._running:
            time.sleep(self.heartbeat_interval)
            now = time.time()
            for nid, node in list(self.metadata.nodes.items()):
                if node.alive and (now - node.last_heartbeat) > self.heartbeat_timeout:
                    logger.warning("Node %s heartbeat timeout (%.1fs)",
                                   nid, now - node.last_heartbeat)
                    self.metadata.mark_node_dead(nid)
                    self.activity_log.log(
                        EV_NODE_DIED,
                        f"Node {nid} timed out after {now - node.last_heartbeat:.1f}s",
                        node_id=nid,
                    )

    def _replication_monitor(self):
        while self._running:
            # Wait up to heartbeat*4 seconds, or until woken by admin trigger
            self._repl_event.wait(timeout=self.heartbeat_interval * 4)
            self._repl_event.clear()
            try:
                under_replicated = self.metadata.get_under_replicated_chunks(
                    self.replication_factor
                )
                if under_replicated:
                    logger.info("Found %d under-replicated chunks", len(under_replicated))
                    for chunk_info in under_replicated:
                        self._re_replicate_chunk(chunk_info)
            except Exception as e:
                logger.error("Replication monitor error: %s", e)

    def _re_replicate_chunk(self, chunk_info: dict):
        filename = chunk_info["filename"]
        chunk_index = chunk_info["chunk_index"]
        current_nodes = chunk_info["current_nodes"]

        if not current_nodes:
            logger.error("Cannot re-replicate %s:%d - no copies available!", filename, chunk_index)
            return

        source_nid = current_nodes[0]
        source_node = self.metadata.nodes.get(source_nid)
        if not source_node:
            return

        alive = self.metadata.get_alive_nodes()
        candidates = [n for n in alive if n.node_id not in current_nodes]
        if not candidates:
            return

        needed = chunk_info.get("needed", 1)
        targets = candidates[:needed]

        for target in targets:
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                    s.settimeout(30)
                    s.connect((source_node.host, source_node.port))
                    send_message(s, {
                        "type": MSG_CHUNK_RETRIEVE,
                        "filename": filename,
                        "chunk_index": chunk_index,
                        "vector_clock": self.clock.send_event(),
                    })
                    resp = recv_message(s)
                    if resp and resp.get("type") == MSG_CHUNK_RETRIEVE_RESPONSE:
                        chunk_data = base64.b64decode(resp["data"])
                        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as ts:
                            ts.settimeout(30)
                            ts.connect((target.host, target.port))
                            send_message(ts, {
                                "type": MSG_CHUNK_STORE,
                                "filename": filename,
                                "chunk_index": chunk_index,
                                "chunk_hash": chunk_info["chunk_hash"],
                                "vector_clock": self.clock.send_event(),
                            })
                            send_binary(ts, chunk_data)
                            ack = recv_message(ts)
                            if ack and ack.get("status") == "ok":
                                self.metadata.record_chunk_storage(
                                    filename, chunk_index,
                                    chunk_info["chunk_hash"], target.node_id
                                )
                                logger.info("Re-replicated %s:%d to %s",
                                            filename, chunk_index, target.node_id)
                                self.activity_log.log(
                                    EV_CHUNK_REPLICATED,
                                    f"Re-replicated {filename}:{chunk_index} → {target.node_id}",
                                    filename=filename,
                                    node_id=target.node_id,
                                )
            except Exception as e:
                logger.error("Re-replication failed for %s:%d to %s: %s",
                             filename, chunk_index, target.node_id, e)

    @staticmethod
    def _fmt(size: int) -> str:
        for unit in ["B", "KB", "MB", "GB"]:
            if size < 1024:
                return f"{size:.0f}{unit}"
            size /= 1024
        return f"{size:.1f}GB"


def main():
    import argparse
    parser = argparse.ArgumentParser(description="DFS Master Server")
    parser.add_argument("-c", "--config", default="config/settings.yaml")
    parser.add_argument("-p", "--port", type=int)
    args = parser.parse_args()

    server = MasterServer(args.config)
    if args.port:
        server.port = args.port

    def signal_handler(sig, frame):
        logger.info("Received signal %s, shutting down...", sig)
        server.stop()
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    server.start()


if __name__ == "__main__":
    main()
