"""
Activity / Audit Log for the DFS master server.

Records all significant system events in an in-memory circular buffer
(max 500 events) with optional file persistence.

Event types:
  FILE_UPLOADED, FILE_DOWNLOADED, FILE_DELETED, FILE_VERSIONED
  NODE_JOINED, NODE_DIED, CHUNK_REPLICATED
  INTEGRITY_OK, INTEGRITY_FAIL, INTEGRITY_CORRUPT
"""

import json
import os
import threading
import time
import uuid
from collections import deque
from typing import Any

# ── Event type constants ──────────────────────────────────────
EV_FILE_UPLOADED    = "FILE_UPLOADED"
EV_FILE_DOWNLOADED  = "FILE_DOWNLOADED"
EV_FILE_DELETED     = "FILE_DELETED"
EV_FILE_VERSIONED   = "FILE_VERSIONED"
EV_NODE_JOINED      = "NODE_JOINED"
EV_NODE_DIED        = "NODE_DIED"
EV_CHUNK_REPLICATED = "CHUNK_REPLICATED"
EV_INTEGRITY_OK     = "INTEGRITY_OK"
EV_INTEGRITY_FAIL   = "INTEGRITY_FAIL"
EV_INTEGRITY_CORRUPT = "INTEGRITY_CORRUPT"


class ActivityLog:
    """Thread-safe, bounded in-memory audit log with optional file append."""

    MAX_EVENTS = 500

    def __init__(self, log_file: str | None = None):
        self._events: deque[dict[str, Any]] = deque(maxlen=self.MAX_EVENTS)
        self._lock = threading.Lock()
        self._log_file = log_file
        if log_file:
            os.makedirs(os.path.dirname(log_file) or ".", exist_ok=True)

    def log(
        self,
        event_type: str,
        details: str = "",
        filename: str | None = None,
        node_id: str | None = None,
        extra: dict | None = None,
    ) -> dict[str, Any]:
        """Record an event. Returns the event dict."""
        event: dict[str, Any] = {
            "id": str(uuid.uuid4())[:8],
            "timestamp": time.time(),
            "event_type": event_type,
            "details": details,
        }
        if filename:
            event["filename"] = filename
        if node_id:
            event["node_id"] = node_id
        if extra:
            event.update(extra)

        with self._lock:
            self._events.append(event)
            if self._log_file:
                try:
                    with open(self._log_file, "a") as f:
                        f.write(json.dumps(event) + "\n")
                except OSError:
                    pass

        return event

    def get_recent(self, limit: int = 50) -> list[dict[str, Any]]:
        """Return the most recent `limit` events (newest first)."""
        with self._lock:
            events = list(self._events)
        return list(reversed(events))[:limit]

    def clear(self) -> None:
        with self._lock:
            self._events.clear()
