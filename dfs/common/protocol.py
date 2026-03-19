"""
Wire protocol for communication between DFS components.
All messages are JSON-encoded with a 4-byte length prefix (big-endian).
"""

import json
import struct
import socket
from typing import Any


HEADER_SIZE = 4
MAX_MESSAGE_SIZE = 100 * 1024 * 1024  # 100 MB

# Message types
MSG_UPLOAD_REQUEST = "upload_request"
MSG_UPLOAD_RESPONSE = "upload_response"
MSG_CHUNK_STORE = "chunk_store"
MSG_CHUNK_STORE_ACK = "chunk_store_ack"
MSG_CHUNK_RETRIEVE = "chunk_retrieve"
MSG_CHUNK_RETRIEVE_RESPONSE = "chunk_retrieve_response"
MSG_DOWNLOAD_REQUEST = "download_request"
MSG_DOWNLOAD_RESPONSE = "download_response"
MSG_DELETE_REQUEST = "delete_request"
MSG_DELETE_RESPONSE = "delete_response"
MSG_LIST_REQUEST = "list_request"
MSG_LIST_RESPONSE = "list_response"
MSG_HEARTBEAT = "heartbeat"
MSG_HEARTBEAT_ACK = "heartbeat_ack"
MSG_NODE_REGISTER = "node_register"
MSG_NODE_REGISTER_ACK = "node_register_ack"
MSG_REPLICATE_CHUNK = "replicate_chunk"
MSG_REPLICATE_ACK = "replicate_ack"
MSG_STATUS_REQUEST = "status_request"
MSG_STATUS_RESPONSE = "status_response"
MSG_CHUNK_DELETE = "chunk_delete"
MSG_CHUNK_DELETE_ACK = "chunk_delete_ack"
MSG_ERROR = "error"

# File versioning
MSG_LIST_VERSIONS_REQUEST = "list_versions_request"
MSG_LIST_VERSIONS_RESPONSE = "list_versions_response"
MSG_DELETE_VERSION_REQUEST = "delete_version_request"
MSG_DELETE_VERSION_RESPONSE = "delete_version_response"

# Activity / event log
MSG_EVENTS_REQUEST = "events_request"
MSG_EVENTS_RESPONSE = "events_response"

# Chunk integrity reporting (storage → master)
MSG_INTEGRITY_REPORT = "integrity_report"
MSG_INTEGRITY_ACK = "integrity_ack"

# Admin operations
MSG_ADMIN_REQUEST = "admin_request"
MSG_ADMIN_RESPONSE = "admin_response"


def send_message(sock: socket.socket, message: dict[str, Any]) -> None:
    """Send a length-prefixed JSON message over a socket."""
    data = json.dumps(message).encode("utf-8")
    if len(data) > MAX_MESSAGE_SIZE:
        raise ValueError(f"Message too large: {len(data)} bytes")
    header = struct.pack("!I", len(data))
    sock.sendall(header + data)


def recv_message(sock: socket.socket) -> dict[str, Any] | None:
    """Receive a length-prefixed JSON message from a socket."""
    header = _recv_exact(sock, HEADER_SIZE)
    if header is None:
        return None
    (length,) = struct.unpack("!I", header)
    if length > MAX_MESSAGE_SIZE:
        raise ValueError(f"Message too large: {length} bytes")
    data = _recv_exact(sock, length)
    if data is None:
        return None
    return json.loads(data.decode("utf-8"))


def _recv_exact(sock: socket.socket, num_bytes: int) -> bytes | None:
    """Receive exactly num_bytes from socket."""
    chunks = []
    received = 0
    while received < num_bytes:
        chunk = sock.recv(min(num_bytes - received, 65536))
        if not chunk:
            return None
        chunks.append(chunk)
        received += len(chunk)
    return b"".join(chunks)


def send_binary(sock: socket.socket, data: bytes) -> None:
    """Send binary data with a 4-byte length prefix."""
    header = struct.pack("!I", len(data))
    sock.sendall(header + data)


def recv_binary(sock: socket.socket) -> bytes | None:
    """Receive binary data with a 4-byte length prefix."""
    header = _recv_exact(sock, HEADER_SIZE)
    if header is None:
        return None
    (length,) = struct.unpack("!I", header)
    return _recv_exact(sock, length)
