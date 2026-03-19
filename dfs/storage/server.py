"""
Storage Node - stores and serves file chunks.
Registers with master, sends heartbeats, handles chunk operations.
Includes background chunk integrity verification.
"""

import socket
import threading
import logging
import time
import os
import hashlib
import base64
import shutil
import signal
import sys

from dfs.common.protocol import (
    send_message, recv_message, send_binary, recv_binary,
    MSG_CHUNK_STORE, MSG_CHUNK_STORE_ACK,
    MSG_CHUNK_RETRIEVE, MSG_CHUNK_RETRIEVE_RESPONSE,
    MSG_CHUNK_DELETE, MSG_CHUNK_DELETE_ACK,
    MSG_NODE_REGISTER, MSG_NODE_REGISTER_ACK,
    MSG_HEARTBEAT, MSG_HEARTBEAT_ACK,
    MSG_INTEGRITY_REPORT, MSG_INTEGRITY_ACK,
    MSG_ERROR,
)
from dfs.common.vector_clock import VectorClock
from dfs.common.config import load_config

logger = logging.getLogger(__name__)

# How often to run integrity checks (seconds)
INTEGRITY_CHECK_INTERVAL = 60


class StorageNode:
    def __init__(self, node_id: str, port: int, config_path: str | None = None):
        self.config = load_config(config_path)
        self.node_id = node_id
        self.port = port
        self.host = "0.0.0.0"
        sc = self.config["storage"]
        self.storage_path = os.path.join(sc["base_storage_path"], node_id)
        self.heartbeat_interval = sc["heartbeat_interval"]
        mc = self.config["master"]
        self.master_host = mc["host"]
        if self.master_host == "0.0.0.0":
            self.master_host = "localhost"
        self.master_port = mc["port"]
        self.clock = VectorClock(node_id)
        self._running = False
        self._server_socket: socket.socket | None = None
        self._setup_storage()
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

    def _setup_storage(self):
        os.makedirs(self.storage_path, exist_ok=True)

    def _get_chunk_path(self, filename: str, chunk_index: int) -> str:
        safe_name = filename.replace("/", "_").replace("\\", "_")
        chunk_dir = os.path.join(self.storage_path, safe_name)
        os.makedirs(chunk_dir, exist_ok=True)
        return os.path.join(chunk_dir, f"chunk_{chunk_index}")

    def _get_hash_sidecar_path(self, chunk_path: str) -> str:
        return chunk_path + ".hash"

    def _get_available_space(self) -> int:
        try:
            return shutil.disk_usage(self.storage_path).free
        except Exception:
            return 0

    def start(self):
        self._running = True
        self._server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_socket.bind((self.host, self.port))
        self._server_socket.listen(50)
        self._server_socket.settimeout(1.0)

        logger.info("Storage node '%s' started on port %d", self.node_id, self.port)
        logger.info("Storage path: %s", self.storage_path)

        self._register_with_master()

        threading.Thread(target=self._heartbeat_loop, daemon=True).start()
        threading.Thread(target=self._integrity_checker_loop, daemon=True).start()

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
            logger.info("Shutting down storage node %s...", self.node_id)
        finally:
            self.stop()

    def stop(self):
        self._running = False
        if self._server_socket:
            self._server_socket.close()
        logger.info("Storage node %s stopped.", self.node_id)

    def _register_with_master(self):
        for attempt in range(5):
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                    s.settimeout(10)
                    s.connect((self.master_host, self.master_port))
                    send_message(s, {
                        "type": MSG_NODE_REGISTER,
                        "node_id": self.node_id,
                        "host": self._get_external_host(),
                        "port": self.port,
                        "available_space": self._get_available_space(),
                        "vector_clock": self.clock.send_event(),
                    })
                    resp = recv_message(s)
                    if resp and resp.get("status") == "ok":
                        self.clock.receive_event(resp.get("vector_clock"))
                        logger.info("Registered with master server")
                        return
            except Exception as e:
                logger.warning("Registration attempt %d failed: %s", attempt + 1, e)
                time.sleep(2)
        logger.error("Failed to register with master after 5 attempts")

    def _get_external_host(self) -> str:
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
                s.connect((self.master_host, self.master_port))
                return s.getsockname()[0]
        except Exception:
            return "localhost"

    def _heartbeat_loop(self):
        while self._running:
            time.sleep(self.heartbeat_interval)
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                    s.settimeout(5)
                    s.connect((self.master_host, self.master_port))
                    send_message(s, {
                        "type": MSG_HEARTBEAT,
                        "node_id": self.node_id,
                        "available_space": self._get_available_space(),
                        "vector_clock": self.clock.send_event(),
                    })
                    resp = recv_message(s)
                    if resp:
                        self.clock.receive_event(resp.get("vector_clock"))
            except Exception as e:
                logger.warning("Heartbeat failed: %s", e)

    # ── Background Integrity Checker ───────────────────────────

    def _integrity_checker_loop(self):
        """
        Periodically walk all stored chunks, verify each against its .hash sidecar,
        and report results to the master.
        """
        # Stagger startup so nodes don't all check at once
        time.sleep(10 + hash(self.node_id) % 20)
        while self._running:
            try:
                self._run_integrity_check()
            except Exception as e:
                logger.error("Integrity check error: %s", e)
            time.sleep(INTEGRITY_CHECK_INTERVAL)

    def _run_integrity_check(self):
        verified = 0
        corrupt: list[dict] = []

        for file_dir_name in os.listdir(self.storage_path):
            file_dir = os.path.join(self.storage_path, file_dir_name)
            if not os.path.isdir(file_dir):
                continue
            for fname in os.listdir(file_dir):
                if not fname.startswith("chunk_") or fname.endswith(".hash"):
                    continue
                chunk_path = os.path.join(file_dir, fname)
                hash_path = self._get_hash_sidecar_path(chunk_path)

                if not os.path.exists(hash_path):
                    continue  # No sidecar — written before this feature

                try:
                    with open(hash_path, "r") as hf:
                        expected_hash = hf.read().strip()
                    with open(chunk_path, "rb") as cf:
                        data = cf.read()
                    actual_hash = hashlib.sha256(data).hexdigest()

                    chunk_index = int(fname.replace("chunk_", ""))
                    filename = file_dir_name  # safe filename (underscores)

                    if actual_hash != expected_hash:
                        logger.warning("Corruption detected: %s chunk %d", filename, chunk_index)
                        corrupt.append({
                            "filename": filename,
                            "chunk_index": chunk_index,
                            "expected_hash": expected_hash,
                            "actual_hash": actual_hash,
                        })
                    else:
                        verified += 1
                except Exception as e:
                    logger.debug("Error verifying %s: %s", chunk_path, e)

        stats = {
            "verified_chunks": verified,
            "corrupt_chunks": len(corrupt),
            "last_checked": time.time(),
        }
        logger.info("Integrity check complete: %d verified, %d corrupt", verified, len(corrupt))

        # Report to master
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(10)
                s.connect((self.master_host, self.master_port))
                send_message(s, {
                    "type": MSG_INTEGRITY_REPORT,
                    "node_id": self.node_id,
                    "stats": stats,
                    "corrupt_chunks": corrupt,
                    "vector_clock": self.clock.send_event(),
                })
                resp = recv_message(s)
                if resp:
                    self.clock.receive_event(resp.get("vector_clock"))
        except Exception as e:
            logger.warning("Failed to send integrity report: %s", e)

    # ── Connection Handling ────────────────────────────────────

    def _handle_connection(self, sock: socket.socket, addr: tuple):
        try:
            msg = recv_message(sock)
            if not msg:
                return
            vc = msg.get("vector_clock") or msg.get("timestamp", 0)
            self.clock.receive_event(vc)
            msg_type = msg.get("type")

            if msg_type == MSG_CHUNK_STORE:
                self._handle_chunk_store(sock, msg)
            elif msg_type == MSG_CHUNK_RETRIEVE:
                self._handle_chunk_retrieve(sock, msg)
            elif msg_type == MSG_CHUNK_DELETE:
                self._handle_chunk_delete(sock, msg)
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

    def _handle_chunk_store(self, sock: socket.socket, msg: dict):
        filename = msg["filename"]
        chunk_index = msg["chunk_index"]
        expected_hash = msg.get("chunk_hash", "")

        chunk_data = recv_binary(sock)
        if chunk_data is None:
            send_message(sock, {
                "type": MSG_ERROR,
                "error": "Failed to receive chunk data",
                "vector_clock": self.clock.send_event(),
            })
            return

        actual_hash = hashlib.sha256(chunk_data).hexdigest()
        if expected_hash and actual_hash != expected_hash:
            send_message(sock, {
                "type": MSG_ERROR,
                "error": f"Chunk hash mismatch: expected {expected_hash}, got {actual_hash}",
                "vector_clock": self.clock.send_event(),
            })
            return

        chunk_path = self._get_chunk_path(filename, chunk_index)
        with open(chunk_path, "wb") as f:
            f.write(chunk_data)

        # Write hash sidecar for integrity checking
        hash_path = self._get_hash_sidecar_path(chunk_path)
        with open(hash_path, "w") as hf:
            hf.write(actual_hash)

        logger.info("Stored chunk %s:%d (%d bytes)", filename, chunk_index, len(chunk_data))

        send_message(sock, {
            "type": MSG_CHUNK_STORE_ACK,
            "status": "ok",
            "filename": filename,
            "chunk_index": chunk_index,
            "chunk_hash": actual_hash,
            "node_id": self.node_id,
            "vector_clock": self.clock.send_event(),
        })

    def _handle_chunk_retrieve(self, sock: socket.socket, msg: dict):
        filename = msg["filename"]
        chunk_index = msg["chunk_index"]
        chunk_path = self._get_chunk_path(filename, chunk_index)

        if not os.path.exists(chunk_path):
            send_message(sock, {
                "type": MSG_ERROR,
                "error": f"Chunk not found: {filename}:{chunk_index}",
                "vector_clock": self.clock.send_event(),
            })
            return

        with open(chunk_path, "rb") as f:
            chunk_data = f.read()

        chunk_hash = hashlib.sha256(chunk_data).hexdigest()

        send_message(sock, {
            "type": MSG_CHUNK_RETRIEVE_RESPONSE,
            "filename": filename,
            "chunk_index": chunk_index,
            "chunk_hash": chunk_hash,
            "size": len(chunk_data),
            "data": base64.b64encode(chunk_data).decode("ascii"),
            "vector_clock": self.clock.send_event(),
        })
        logger.info("Served chunk %s:%d (%d bytes)", filename, chunk_index, len(chunk_data))

    def _handle_chunk_delete(self, sock: socket.socket, msg: dict):
        filename = msg["filename"]
        chunk_index = msg["chunk_index"]
        chunk_path = self._get_chunk_path(filename, chunk_index)

        if os.path.exists(chunk_path):
            os.remove(chunk_path)
            hash_path = self._get_hash_sidecar_path(chunk_path)
            if os.path.exists(hash_path):
                os.remove(hash_path)
            logger.info("Deleted chunk %s:%d", filename, chunk_index)

        chunk_dir = os.path.dirname(chunk_path)
        # Only remove dir if truly empty (no .hash sidecars either)
        if os.path.exists(chunk_dir) and not os.listdir(chunk_dir):
            os.rmdir(chunk_dir)

        send_message(sock, {
            "type": MSG_CHUNK_DELETE_ACK,
            "status": "ok",
            "filename": filename,
            "chunk_index": chunk_index,
            "vector_clock": self.clock.send_event(),
        })


def main():
    import argparse
    parser = argparse.ArgumentParser(description="DFS Storage Node")
    parser.add_argument("node_id", help="Unique node identifier")
    parser.add_argument("-p", "--port", type=int, required=True)
    parser.add_argument("-c", "--config", default="config/settings.yaml")
    args = parser.parse_args()

    node = StorageNode(args.node_id, args.port, args.config)

    def signal_handler(sig, frame):
        node.stop()
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    node.start()


if __name__ == "__main__":
    main()
