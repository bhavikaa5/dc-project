"""
Lamport Logical Clock implementation for ordering distributed events.
"""

import threading


class LamportClock:
    """Thread-safe Lamport logical clock."""

    def __init__(self, node_id: str = "unknown"):
        self._time = 0
        self._lock = threading.Lock()
        self.node_id = node_id

    @property
    def time(self) -> int:
        with self._lock:
            return self._time

    def tick(self) -> int:
        """Increment clock for a local event. Returns new time."""
        with self._lock:
            self._time += 1
            return self._time

    def send_event(self) -> int:
        """Increment clock before sending a message. Returns timestamp to attach."""
        return self.tick()

    def receive_event(self, received_time: int) -> int:
        """Update clock on receiving a message. Returns new time."""
        with self._lock:
            self._time = max(self._time, received_time) + 1
            return self._time

    def __repr__(self) -> str:
        return f"LamportClock(node={self.node_id}, time={self.time})"
