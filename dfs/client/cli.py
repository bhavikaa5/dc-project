"""
DFS Client - CLI tool for interacting with the distributed file system.
Supports upload, download, delete, list, and status commands.
"""

import socket
import os
import sys
import time
import hashlib
import base64
import argparse
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed

from dfs.common.protocol import (
    send_message, recv_message, send_binary, recv_binary,
    MSG_UPLOAD_REQUEST, MSG_UPLOAD_RESPONSE,
    MSG_CHUNK_STORE, MSG_CHUNK_STORE_ACK,
    MSG_CHUNK_RETRIEVE, MSG_CHUNK_RETRIEVE_RESPONSE,
    MSG_DOWNLOAD_REQUEST, MSG_DOWNLOAD_RESPONSE,
    MSG_DELETE_REQUEST, MSG_DELETE_RESPONSE,
    MSG_LIST_REQUEST, MSG_LIST_RESPONSE,
    MSG_STATUS_REQUEST, MSG_STATUS_RESPONSE,
    MSG_LIST_VERSIONS_REQUEST, MSG_LIST_VERSIONS_RESPONSE,
    MSG_ERROR,
)
from dfs.common.vector_clock import VectorClock
from dfs.common.chunker import chunk_file, reassemble_chunks, compute_file_hash
from dfs.common.config import load_config

logger = logging.getLogger(__name__)


class DFSClient:
    def __init__(self, config_path: str | None = None):
        self.config = load_config(config_path)
        cc = self.config["client"]
        self.master_host = cc["master_host"]
        self.master_port = cc["master_port"]
        self.download_path = cc["download_path"]
        self.max_retries = cc["max_retries"]
        self.retry_delay = cc["retry_delay"]
        self.clock = VectorClock("client")

    def _connect_master(self) -> socket.socket:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(30)
        sock.connect((self.master_host, self.master_port))
        return sock

    def upload(self, filepath: str, remote_name: str | None = None) -> bool:
        """Upload a file to the distributed file system."""
        if not os.path.exists(filepath):
            print(f"Error: File not found: {filepath}")
            return False

        filename = remote_name or os.path.basename(filepath)
        file_size = os.path.getsize(filepath)
        file_hash = compute_file_hash(filepath)

        print(f"Uploading '{filename}' ({self._format_size(file_size)})...")

        # Get chunk size from master and upload plan
        chunk_size = self.config["master"]["chunk_size"]
        total_chunks = (file_size + chunk_size - 1) // chunk_size if file_size > 0 else 1

        try:
            sock = self._connect_master()
            send_message(sock, {
                "type": MSG_UPLOAD_REQUEST,
                "filename": filename,
                "file_size": file_size,
                "file_hash": file_hash,
                "total_chunks": total_chunks,
                "vector_clock": self.clock.send_event(),
            })
            resp = recv_message(sock)
            sock.close()
        except Exception as e:
            print(f"Error connecting to master: {e}")
            return False

        if not resp or resp.get("type") == MSG_ERROR:
            print(f"Error: {resp.get('error', 'Unknown error') if resp else 'No response'}")
            return False

        self.clock.receive_event(resp.get("vector_clock") or resp.get("timestamp", 0))
        chunk_assignments = resp["chunk_assignments"]
        server_chunk_size = resp.get("chunk_size", chunk_size)

        # Upload chunks in parallel
        success_count = 0
        total = len(chunk_assignments)

        with ThreadPoolExecutor(max_workers=4) as executor:
            futures = {}
            for idx, chunk_data, chunk_hash in chunk_file(filepath, server_chunk_size):
                nodes = chunk_assignments.get(str(idx), chunk_assignments.get(idx, []))
                future = executor.submit(
                    self._upload_chunk, filename, idx, chunk_data, chunk_hash, nodes
                )
                futures[future] = idx

            for future in as_completed(futures):
                idx = futures[future]
                try:
                    if future.result():
                        success_count += 1
                        pct = (success_count / total) * 100
                        print(f"\r  Progress: {success_count}/{total} chunks ({pct:.0f}%)", end="")
                    else:
                        print(f"\n  Warning: Chunk {idx} upload failed")
                except Exception as e:
                    print(f"\n  Error uploading chunk {idx}: {e}")

        print()
        if success_count == total:
            print(f"Upload complete: '{filename}' ({total} chunks)")
            return True
        else:
            print(f"Upload incomplete: {success_count}/{total} chunks stored")
            return False

    def _upload_chunk(self, filename: str, chunk_index: int, chunk_data: bytes,
                      chunk_hash: str, nodes: list[dict]) -> bool:
        """Upload a single chunk to assigned storage nodes."""
        stored = False
        for node in nodes:
            for attempt in range(self.max_retries):
                try:
                    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                        s.settimeout(30)
                        s.connect((node["host"], node["port"]))
                        send_message(s, {
                            "type": MSG_CHUNK_STORE,
                            "filename": filename,
                            "chunk_index": chunk_index,
                            "chunk_hash": chunk_hash,
                            "vector_clock": self.clock.send_event(),
                        })
                        send_binary(s, chunk_data)
                        ack = recv_message(s)

                    if ack and ack.get("status") == "ok":
                        self.clock.receive_event(ack.get("timestamp", 0))
                        # Notify master of successful storage
                        self._notify_master_chunk_stored(
                            filename, chunk_index, chunk_hash, node["node_id"]
                        )
                        stored = True
                        break
                except Exception as e:
                    logger.debug("Chunk %d to %s attempt %d failed: %s",
                                 chunk_index, node["node_id"], attempt + 1, e)
                    if attempt < self.max_retries - 1:
                        time.sleep(self.retry_delay)

        return stored

    def _notify_master_chunk_stored(self, filename: str, chunk_index: int,
                                     chunk_hash: str, node_id: str):
        try:
            sock = self._connect_master()
            send_message(sock, {
                "type": MSG_CHUNK_STORE_ACK,
                "filename": filename,
                "chunk_index": chunk_index,
                "chunk_hash": chunk_hash,
                "node_id": node_id,
                "vector_clock": self.clock.send_event(),
            })
            resp = recv_message(sock)
            sock.close()
            if resp:
                self.clock.receive_event(resp.get("vector_clock") or resp.get("timestamp", 0))
        except Exception as e:
            logger.debug("Failed to notify master: %s", e)

    def download(self, filename: str, output_path: str | None = None,
                 version_id: str | None = None) -> bool:
        """Download a file from the distributed file system."""
        print(f"Downloading '{filename}'" + (f" (version {version_id})" if version_id else "") + "...")

        try:
            sock = self._connect_master()
            msg: dict = {
                "type": MSG_DOWNLOAD_REQUEST,
                "filename": filename,
                "vector_clock": self.clock.send_event(),
            }
            if version_id:
                msg["version_id"] = version_id
            send_message(sock, msg)
            resp = recv_message(sock)
            sock.close()
        except Exception as e:
            print(f"Error connecting to master: {e}")
            return False

        if not resp or resp.get("type") == MSG_ERROR:
            print(f"Error: {resp.get('error', 'Unknown error') if resp else 'No response'}")
            return False

        self.clock.receive_event(resp.get("vector_clock") or resp.get("timestamp", 0))
        total_chunks = resp["total_chunks"]
        expected_hash = resp["file_hash"]
        chunk_locations = resp["chunk_locations"]

        # Download chunks in parallel
        chunks = []
        lock = __import__("threading").Lock()

        with ThreadPoolExecutor(max_workers=4) as executor:
            futures = {}
            for idx_str, location in chunk_locations.items():
                idx = int(idx_str)
                future = executor.submit(self._download_chunk, filename, idx, location)
                futures[future] = idx

            success = 0
            for future in as_completed(futures):
                idx = futures[future]
                try:
                    result = future.result()
                    if result:
                        with lock:
                            chunks.append((idx, result))
                        success += 1
                        pct = (success / total_chunks) * 100
                        print(f"\r  Progress: {success}/{total_chunks} chunks ({pct:.0f}%)", end="")
                    else:
                        print(f"\n  Error: Failed to download chunk {idx}")
                        return False
                except Exception as e:
                    print(f"\n  Error downloading chunk {idx}: {e}")
                    return False

        print()

        if len(chunks) != total_chunks:
            print(f"Error: Retrieved {len(chunks)}/{total_chunks} chunks")
            return False

        # Reassemble
        if output_path is None:
            os.makedirs(self.download_path, exist_ok=True)
            output_path = os.path.join(self.download_path, filename)

        os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
        actual_hash = reassemble_chunks(chunks, output_path)

        if actual_hash != expected_hash:
            print(f"Warning: File hash mismatch!")
            print(f"  Expected: {expected_hash}")
            print(f"  Actual:   {actual_hash}")

        file_size = os.path.getsize(output_path)
        print(f"Download complete: '{output_path}' ({self._format_size(file_size)})")
        return True

    def _download_chunk(self, filename: str, chunk_index: int, location: dict) -> bytes | None:
        """Download a single chunk from a storage node."""
        for attempt in range(self.max_retries):
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                    s.settimeout(30)
                    s.connect((location["host"], location["port"]))
                    send_message(s, {
                        "type": MSG_CHUNK_RETRIEVE,
                        "filename": filename,
                        "chunk_index": chunk_index,
                        "vector_clock": self.clock.send_event(),
                    })
                    resp = recv_message(s)

                if resp and resp.get("type") == MSG_CHUNK_RETRIEVE_RESPONSE:
                    self.clock.receive_event(resp.get("vector_clock") or resp.get("timestamp", 0))
                    data = base64.b64decode(resp["data"])
                    # Verify hash
                    actual_hash = hashlib.sha256(data).hexdigest()
                    if resp.get("chunk_hash") and actual_hash != resp["chunk_hash"]:
                        logger.warning("Chunk %d hash mismatch, retrying...", chunk_index)
                        continue
                    return data
            except Exception as e:
                logger.debug("Download chunk %d attempt %d failed: %s",
                             chunk_index, attempt + 1, e)
                if attempt < self.max_retries - 1:
                    time.sleep(self.retry_delay)

        return None

    def delete(self, filename: str) -> bool:
        """Delete a file from the distributed file system."""
        print(f"Deleting '{filename}'...")
        try:
            sock = self._connect_master()
            send_message(sock, {
                "type": MSG_DELETE_REQUEST,
                "filename": filename,
                "vector_clock": self.clock.send_event(),
            })
            resp = recv_message(sock)
            sock.close()
        except Exception as e:
            print(f"Error: {e}")
            return False

        if not resp or resp.get("type") == MSG_ERROR:
            print(f"Error: {resp.get('error', 'Unknown error') if resp else 'No response'}")
            return False

        print(f"Deleted '{filename}'")
        return True

    def list_files(self) -> bool:
        """List all files in the distributed file system."""
        try:
            sock = self._connect_master()
            send_message(sock, {
                "type": MSG_LIST_REQUEST,
                "vector_clock": self.clock.send_event(),
            })
            resp = recv_message(sock)
            sock.close()
        except Exception as e:
            print(f"Error: {e}")
            return False

        if not resp or resp.get("type") == MSG_ERROR:
            print(f"Error: {resp.get('error', 'Unknown error') if resp else 'No response'}")
            return False

        files = resp.get("files", [])
        if not files:
            print("No files stored.")
            return True

        print(f"\n{'Filename':<38} {'Size':>10} {'Ver':>4} {'Chunks':>7} {'Stored':>7} {'Hash':>10}")
        print("-" * 82)
        for f in files:
            versions = f.get("older_versions", 0) + 1
            print(f"{f['filename']:<38} {self._format_size(f['size']):>10} "
                  f"{versions:>4} {f['chunks']:>7} {f['stored_chunks']:>7} {f['hash'][:10]:>10}")
        print(f"\nTotal: {len(files)} file(s)")
        return True

    def versions(self, filename: str) -> bool:
        """List all versions of a file."""
        try:
            sock = self._connect_master()
            send_message(sock, {
                "type": MSG_LIST_VERSIONS_REQUEST,
                "filename": filename,
                "vector_clock": self.clock.send_event(),
            })
            resp = recv_message(sock)
            sock.close()
        except Exception as e:
            print(f"Error: {e}")
            return False

        if not resp or resp.get("type") == MSG_ERROR:
            print(f"Error: {resp.get('error', 'Unknown error') if resp else 'No response'}")
            return False

        vers = resp.get("versions", [])
        if not vers:
            print(f"No versions found for '{filename}'")
            return True

        print(f"\nVersions of '{filename}':")
        print(f"{'Ver':>4} {'Version ID':<38} {'Size':>10} {'Created':<22} {'Current'}")
        print("-" * 85)
        for v in vers:
            created = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(v.get("created_at", 0)))
            current = "* current" if v.get("is_current") else ""
            print(f"{v['version']:>4} {v['version_id']:<38} "
                  f"{self._format_size(v['file_size']):>10} {created:<22} {current}")
        return True

    def status(self) -> bool:
        """Show system status."""
        try:
            sock = self._connect_master()
            send_message(sock, {
                "type": MSG_STATUS_REQUEST,
                "vector_clock": self.clock.send_event(),
            })
            resp = recv_message(sock)
            sock.close()
        except Exception as e:
            print(f"Error: {e}")
            return False

        if not resp or resp.get("type") == MSG_ERROR:
            print(f"Error: {resp.get('error', 'Unknown error') if resp else 'No response'}")
            return False

        status = resp.get("status", {})
        print("\n=== DFS System Status ===")
        print(f"Files:       {status.get('total_files', 0)}")
        print(f"Total Nodes: {status.get('total_nodes', 0)}")
        print(f"Alive Nodes: {status.get('alive_nodes', 0)}")
        print(f"Dead Nodes:  {status.get('dead_nodes', 0)}")

        nodes = status.get("nodes", {})
        if nodes:
            print(f"\n{'Node ID':<20} {'Host:Port':<25} {'Status':<10} {'Space':>12}")
            print("-" * 70)
            for nid, ninfo in nodes.items():
                addr = f"{ninfo['host']}:{ninfo['port']}"
                state = "ALIVE" if ninfo["alive"] else "DEAD"
                space = self._format_size(ninfo.get("available_space", 0))
                print(f"{nid:<20} {addr:<25} {state:<10} {space:>12}")
        return True

    @staticmethod
    def _format_size(size_bytes: int) -> str:
        for unit in ["B", "KB", "MB", "GB", "TB"]:
            if size_bytes < 1024:
                return f"{size_bytes:.1f} {unit}"
            size_bytes /= 1024
        return f"{size_bytes:.1f} PB"


def main():
    parser = argparse.ArgumentParser(
        description="DFS Client - Distributed File Storage System",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python -m dfs.client.cli upload myfile.txt
  python -m dfs.client.cli upload myfile.txt --name backup.txt
  python -m dfs.client.cli download myfile.txt
  python -m dfs.client.cli download myfile.txt -o /tmp/myfile.txt
  python -m dfs.client.cli delete myfile.txt
  python -m dfs.client.cli list
  python -m dfs.client.cli status
        """
    )
    parser.add_argument("-c", "--config", default="config/settings.yaml",
                        help="Path to config file")
    parser.add_argument("--master-host", help="Master server host")
    parser.add_argument("--master-port", type=int, help="Master server port")

    subparsers = parser.add_subparsers(dest="command", help="Command to execute")

    # Upload
    up = subparsers.add_parser("upload", help="Upload a file")
    up.add_argument("filepath", help="Local file path")
    up.add_argument("--name", help="Remote filename (default: same as local)")

    # Download
    dl = subparsers.add_parser("download", help="Download a file")
    dl.add_argument("filename", help="Remote filename")
    dl.add_argument("-o", "--output", help="Output path")
    dl.add_argument("--version-id", help="Download a specific version ID")

    # Delete
    rm = subparsers.add_parser("delete", help="Delete a file")
    rm.add_argument("filename", help="Remote filename")

    # List
    subparsers.add_parser("list", help="List all files")

    # Versions
    ver = subparsers.add_parser("versions", help="List all versions of a file")
    ver.add_argument("filename", help="Remote filename")

    # Status
    subparsers.add_parser("status", help="Show system status")

    args = parser.parse_args()

    if not args.command:
        parser.print_help()
        return

    client = DFSClient(args.config)
    if args.master_host:
        client.master_host = args.master_host
    if args.master_port:
        client.master_port = args.master_port

    commands = {
        "upload": lambda: client.upload(args.filepath, getattr(args, "name", None)),
        "download": lambda: client.download(
            args.filename,
            getattr(args, "output", None),
            getattr(args, "version_id", None),
        ),
        "delete": lambda: client.delete(args.filename),
        "list": lambda: client.list_files(),
        "versions": lambda: client.versions(args.filename),
        "status": lambda: client.status(),
    }

    success = commands[args.command]()
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()
