"""
Vector Clock implementation for distributed event ordering.

A vector clock tracks causality across multiple nodes. Each node maintains
a counter for every known node. This allows detection of:
  - Causally ordered events (A happened-before B)
  - Concurrent events (neither A nor B happened-before the other)

Unlike Lamport clocks, vector clocks capture the full causal history.
"""

import threading
from typing import Any


class VectorClock:
    """Thread-safe vector clock for distributed systems."""

    def __init__(self, node_id: str):
        self.node_id = node_id
        self._clock: dict[str, int] = {node_id: 0}
        self._lock = threading.Lock()

    def increment(self) -> dict[str, int]:
        """Increment this node's counter (local event). Returns snapshot."""
        with self._lock:
            self._clock[self.node_id] = self._clock.get(self.node_id, 0) + 1
            return dict(self._clock)

    def send_event(self) -> dict[str, int]:
        """Increment before sending a message. Returns snapshot to attach to message."""
        return self.increment()

    def receive_event(self, remote: dict[str, int] | int | None) -> None:
        """
        Merge a received vector clock snapshot.
        For each component: take max(local, remote), then increment own counter.
        Accepts an int or None for backward compatibility with Lamport timestamps.
        """
        if not remote or isinstance(remote, (int, float)):
            # Backward-compat: treat as Lamport scalar — just bump our own counter
            self.increment()
            return
        with self._lock:
            for nid, ts in remote.items():
                self._clock[nid] = max(self._clock.get(nid, 0), ts)
            self._clock[self.node_id] = self._clock.get(self.node_id, 0) + 1

    def snapshot(self) -> dict[str, int]:
        """Return a copy of the current clock state."""
        with self._lock:
            return dict(self._clock)

    # ── Causality comparisons ──────────────────────────────

    @staticmethod
    def happens_before(a: dict[str, int], b: dict[str, int]) -> bool:
        """
        Return True if event A causally precedes event B.
        A < B iff ∀i: A[i] <= B[i]  AND  ∃i: A[i] < B[i]
        """
        all_keys = set(a) | set(b)
        le = all(a.get(k, 0) <= b.get(k, 0) for k in all_keys)
        lt = any(a.get(k, 0) < b.get(k, 0) for k in all_keys)
        return le and lt

    @staticmethod
    def concurrent(a: dict[str, int], b: dict[str, int]) -> bool:
        """
        Return True if events A and B are concurrent (neither happened-before the other).
        """
        return (not VectorClock.happens_before(a, b) and
                not VectorClock.happens_before(b, a))

    def __repr__(self) -> str:
        return f"VectorClock({self.node_id}, {self._clock})"
