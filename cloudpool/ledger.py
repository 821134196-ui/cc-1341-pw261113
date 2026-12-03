"""Durable append-only event ledger (write-ahead journal).

Every controller state change is recorded as one JSON line before/alongside
the in-memory mutation. The ledger is the source from which a restarted
controller rebuilds its books; cloud ``disk_id`` identities then reconcile
the journal against the external cloud.
"""

from __future__ import annotations

import json
import os
import threading
from typing import Any, Optional


class Ledger:
    def __init__(self, path: Optional[str] = None):
        self.path = path
        self.events: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        if path is not None and os.path.exists(path):
            self._load()

    def _load(self) -> None:
        with open(self.path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    self.events.append(json.loads(line))

    def append(self, kind: str, now: float, **payload: Any) -> dict[str, Any]:
        """Append an event and durably flush when a path is configured."""
        event = {
            "seq": len(self.events) + 1,
            "kind": kind,
            "ts": float(now),
            **payload,
        }
        with self._lock:
            self.events.append(event)
            if self.path is not None:
                with open(self.path, "a", encoding="utf-8") as fh:
                    fh.write(json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n")
                    fh.flush()
                    os.fsync(fh.fileno())
        return event

    def kinds(self) -> list[str]:
        return [e["kind"] for e in self.events]

    def count(self, kind: str) -> int:
        return sum(1 for e in self.events if e["kind"] == kind)

    def last(self, kind: Optional[str] = None) -> Optional[dict[str, Any]]:
        for e in reversed(self.events):
            if kind is None or e["kind"] == kind:
                return e
        return None

    def snapshot(self) -> list[dict[str, Any]]:
        return list(self.events)
