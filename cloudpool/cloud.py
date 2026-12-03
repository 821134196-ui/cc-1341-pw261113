"""Simulated cloud control plane for disks/snapshots.

The backend is the external ground truth that survives a controller crash.
It models the exact failure semantics the task requires:

* clone/delete calls are asynchronous operations. The *caller* may time out
  (the controller schedules its own timeout), but the operation keeps
  executing and a receipt / confirmation becomes available later — a late
  receipt that reconciliation picks up by disk identity or client token.
* clone requests carry an idempotency ``client_token`` (the controller
  request_id): re-driving the same token returns the same disk, never a
  second one.
* ``list_disks`` is the identity source used by recovery reconciliation.

This module has no clock of its own: completion times are planned at submit
time from a deterministic RNG and a :class:`FaultPlan`; the simulation heap
delivers the callbacks at those times.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Optional


@dataclass
class FaultPlan:
    """Deterministic fault script.

    ``clone_delay_by_ordinal`` / ``delete_delay_by_ordinal`` override the
    latency (seconds) of the n-th clone/delete operation (1-based). A delay
    longer than the controller client timeout produces a caller timeout while
    the op continues.
    """

    clone_delay_range: tuple[float, float] = (8.0, 22.0)
    delete_delay_range: tuple[float, float] = (1.0, 4.0)
    reset_delay_range: tuple[float, float] = (3.0, 8.0)
    clone_delay_by_ordinal: dict[int, float] = field(default_factory=dict)
    delete_delay_by_ordinal: dict[int, float] = field(default_factory=dict)
    clone_fail_ordinals: set[int] = field(default_factory=set)
    delete_fail_ordinals: set[int] = field(default_factory=set)


@dataclass
class CloudDiskRecord:
    disk_id: str
    client_token: str
    snapshot_id: str
    generation: int
    size_gb: int
    created_at: float
    # creating -> available -> deleting -> deleted (tombstone retained)
    state: str = "creating"
    available_at: Optional[float] = None
    completes_at: Optional[float] = None
    tags: dict[str, str] = field(default_factory=dict)


@dataclass
class CloudOp:
    token: str
    kind: str  # 'clone' | 'delete'
    status: str  # 'running' | 'done' | 'failed'
    disk_id: Optional[str]
    submitted_at: float
    completes_at: float
    error: Optional[str] = None


class CloudBackend:
    def __init__(self, seed: int = 1, fault: Optional[FaultPlan] = None):
        self.rng = random.Random(seed)
        self.fault = fault or FaultPlan()
        self.disks: dict[str, CloudDiskRecord] = {}
        self.ops: dict[str, CloudOp] = {}          # token -> op (clone token = request_id)
        self.delete_ops: dict[str, CloudOp] = {}   # disk_id -> latest delete op
        self._disk_seq = 0
        self._clone_ordinal = 0
        self._delete_ordinal = 0
        self.transitions: list[dict] = []

    # ------------------------------------------------------------------ clone
    def begin_clone(
        self,
        *,
        token: str,
        snapshot_id: str,
        generation: int,
        size_gb: int,
        now: float,
        tags: Optional[dict[str, str]] = None,
    ) -> CloudOp:
        """Accept a clone request. Idempotent on ``token``."""
        if token in self.ops:
            return self.ops[token]
        self._clone_ordinal += 1
        ordinal = self._clone_ordinal
        if ordinal in self.fault.clone_delay_by_ordinal:
            delay = self.fault.clone_delay_by_ordinal[ordinal]
        else:
            lo, hi = self.fault.clone_delay_range
            delay = self.rng.uniform(lo, hi)
        self._disk_seq += 1
        disk_id = f"disk-{self._disk_seq:05d}"
        completes_at = now + max(0.0, delay)
        record = CloudDiskRecord(
            disk_id=disk_id,
            client_token=token,
            snapshot_id=snapshot_id,
            generation=generation,
            size_gb=size_gb,
            created_at=now,
            state="creating",
            completes_at=completes_at,
            tags=dict(tags or {}),
        )
        self.disks[disk_id] = record
        failed = ordinal in self.fault.clone_fail_ordinals
        op = CloudOp(
            token=token,
            kind="clone",
            status="failed" if failed else "running",
            disk_id=disk_id,
            submitted_at=now,
            completes_at=completes_at if not failed else now,
            error="injected clone failure" if failed else None,
        )
        self.ops[token] = op
        self.transitions.append(
            {"at": now, "op": "clone_submit", "disk_id": disk_id, "token": token,
             "completes_at": completes_at, "ordinal": ordinal}
        )
        return op

    def finish_clone(self, token: str, now: float) -> CloudDiskRecord:
        """Mark a clone op complete at/after its planned completion."""
        op = self.ops[token]
        rec = self.disks[op.disk_id]
        if op.status == "failed":
            rec.state = "failed"
            return rec
        op.status = "done"
        rec.state = "available"
        rec.available_at = now
        return rec

    def receipt_for_token(self, token: str, now: float) -> Optional[CloudDiskRecord]:
        """Return the clone disk record, finalizing it if its time has come."""
        op = self.ops.get(token)
        if op is None or op.kind != "clone":
            return None
        rec = self.disks.get(op.disk_id or "")
        if rec is None:
            return None
        if op.status == "running" and now >= op.completes_at:
            return self.finish_clone(token, now)
        if op.status == "failed":
            rec.state = "failed"
        return rec

    # ----------------------------------------------------------------- delete
    def begin_delete(self, disk_id: str, now: float) -> CloudOp:
        """Request deletion. Idempotent per disk."""
        rec = self.disks.get(disk_id)
        if rec is None:
            # Unknown identity: model as an immediately-failed op.
            op = CloudOp(token=f"del-{disk_id}", kind="delete", status="failed",
                         disk_id=disk_id, submitted_at=now, completes_at=now,
                         error="unknown disk")
            self.delete_ops[disk_id] = op
            return op
        existing = self.delete_ops.get(disk_id)
        if existing is not None and existing.status == "running":
            return existing
        self._delete_ordinal += 1
        ordinal = self._delete_ordinal
        if ordinal in self.fault.delete_delay_by_ordinal:
            delay = self.fault.delete_delay_by_ordinal[ordinal]
        else:
            lo, hi = self.fault.delete_delay_range
            delay = self.rng.uniform(lo, hi)
        completes_at = now + max(0.0, delay)
        rec.state = "deleting"
        failed = ordinal in self.fault.delete_fail_ordinals
        op = CloudOp(
            token=f"del-{disk_id}-{self._delete_ordinal}",
            kind="delete",
            status="failed" if failed else "running",
            disk_id=disk_id,
            submitted_at=now,
            completes_at=completes_at if not failed else now,
            error="injected delete failure" if failed else None,
        )
        self.delete_ops[disk_id] = op
        self.transitions.append(
            {"at": now, "op": "delete_submit", "disk_id": disk_id,
             "completes_at": completes_at, "ordinal": ordinal}
        )
        return op

    def finish_delete(self, disk_id: str, now: float) -> CloudDiskRecord:
        op = self.delete_ops[disk_id]
        rec = self.disks[disk_id]
        if op.status == "failed":
            rec.state = "available"  # delete did not happen; disk still there
            return rec
        op.status = "done"
        rec.state = "deleted"
        return rec

    def delete_status(self, disk_id: str, now: float) -> CloudDiskRecord:
        """Finalize a due delete and return the record."""
        rec = self.disks.get(disk_id)
        op = self.delete_ops.get(disk_id)
        if rec is None:
            raise KeyError(disk_id)
        if op is not None and op.status == "running" and now >= op.completes_at:
            return self.finish_delete(disk_id, now)
        if op is not None and op.status == "failed":
            rec.state = "available"
        return rec

    # ------------------------------------------------------------ inspection
    def finalize_due(self, now: float) -> None:
        """Advance the cloud timeline: finalize every operation whose planned
        completion time has passed. Called by the simulator at each event so
        cloud work completes even while the controller is down."""
        for token, op in list(self.ops.items()):
            if op.kind == "clone" and op.status == "running" and now >= op.completes_at:
                self.finish_clone(token, now)
        for disk_id, op in list(self.delete_ops.items()):
            if op.kind == "delete" and op.status == "running" and now >= op.completes_at:
                self.finish_delete(disk_id, now)

    def list_disks(self) -> dict[str, CloudDiskRecord]:
        """Ground-truth inventory keyed by cloud disk_id (tombstones kept)."""
        return dict(self.disks)

    def get_clone_op(self, token: str) -> Optional[CloudOp]:
        return self.ops.get(token)

    def stats(self) -> dict:
        states: dict[str, int] = {}
        for d in self.disks.values():
            states[d.state] = states.get(d.state, 0) + 1
        return {"disks_total": len(self.disks), "states": states,
                "clone_ops": self._clone_ordinal, "delete_ops": self._delete_ordinal}
