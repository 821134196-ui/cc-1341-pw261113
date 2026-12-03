"""Domain model: states, identity records and event-kind constants.

Identity model (the backbone of recovery reconciliation):

* ``request_id``  — controller-side idempotency token for a clone intent,
  also passed to the cloud as the client token. Stable from the moment the
  replenisher decides to clone, so a timed-out call / lost receipt / crash
  can never produce a second clone for the same intent.
* ``disk_id``      — cloud-assigned stable disk identity. Unknown to the
  controller until a receipt (sync or late) or reconciliation proves it.
* ``snapshot_id`` + ``generation`` — provenance of every disk. A disk is
  dispatchable only when its source snapshot is the current active one.
"""

from __future__ import annotations

import enum
from dataclasses import dataclass, field
from typing import Any, Optional


# ---- scheduled event kinds (simulation heap -> controller handlers) -------
EV_CLONE_RETURN = "clone_return"      # clone call returned within timeout (receipt)
EV_CLONE_TIMEOUT = "clone_timeout"    # clone call exceeded client timeout
EV_CLONE_LATE = "clone_late"          # late clone receipt after timeout/outage
EV_DELETE_RETURN = "delete_return"
EV_DELETE_TIMEOUT = "delete_timeout"
EV_DELETE_LATE = "delete_late"
EV_RESET_COMPLETE = "reset_complete"
EV_JOB_COMPLETE = "job_complete"
EV_TICK = "tick"


class DiskState(str, enum.Enum):
    CLONING = "cloning"            # clone intent journaled; identity not yet confirmed
    READY = "ready"                # cloud receipt confirmed; idle and claimable
    LEASED = "leased"              # claimed by a job; only now writable
    RESETTING = "resetting"        # returned disk being restored to snapshot image
    DELETING = "deleting"          # delete requested; outcome may be unknown
    DELETED = "deleted"            # delete confirmed (tombstone kept in ledger)
    FAILED = "failed"              # clone/reset terminally failed
    QUARANTINED = "quarantined"    # identity/source mismatch; never dispatched


class LeaseState(str, enum.Enum):
    ACTIVE = "active"
    RETURNED = "returned"


class SnapshotState(str, enum.Enum):
    ACTIVE = "active"              # read-only and eligible as clone source
    INVALIDATED = "invalidated"    # source retired; disks from it are stale


@dataclass
class Snapshot:
    snapshot_id: str
    generation: int
    size_gb: int
    created_at: float
    state: SnapshotState = SnapshotState.ACTIVE
    note: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "snapshot_id": self.snapshot_id,
            "generation": self.generation,
            "size_gb": self.size_gb,
            "created_at": self.created_at,
            "state": self.state.value,
            "note": self.note,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Snapshot":
        return cls(
            snapshot_id=d["snapshot_id"],
            generation=int(d["generation"]),
            size_gb=int(d["size_gb"]),
            created_at=float(d["created_at"]),
            state=SnapshotState(d.get("state", SnapshotState.ACTIVE.value)),
            note=d.get("note", ""),
        )


@dataclass
class Disk:
    """One clone disk. Keyed in the controller by ``request_id`` until a
    cloud ``disk_id`` is known; ``disk_id`` is the reconciliation key."""

    request_id: str
    batch_id: str
    source_snapshot_id: str
    generation: int
    size_gb: int
    created_at: float
    disk_id: Optional[str] = None
    state: DiskState = DiskState.CLONING
    ready_at: Optional[float] = None
    receipt_at: Optional[float] = None
    receipt_late: bool = False
    lease_id: Optional[str] = None
    job_id: Optional[str] = None
    claimed_at: Optional[float] = None
    released_at: Optional[float] = None
    reset_started_at: Optional[float] = None
    reset_complete_at: Optional[float] = None
    delete_requested_at: Optional[float] = None
    delete_confirmed_at: Optional[float] = None
    delete_in_flight: bool = False
    reclaim_on_ready: bool = False
    clone_attempts: int = 0
    delete_attempts: int = 0
    clone_call_timed_out: bool = False
    delete_call_timed_out: bool = False
    write_count: int = 0
    write_bytes: int = 0
    last_reason: str = ""
    quarantine_reason: str = ""
    tags: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "batch_id": self.batch_id,
            "source_snapshot_id": self.source_snapshot_id,
            "generation": self.generation,
            "size_gb": self.size_gb,
            "created_at": self.created_at,
            "disk_id": self.disk_id,
            "state": self.state.value,
            "ready_at": self.ready_at,
            "receipt_at": self.receipt_at,
            "receipt_late": self.receipt_late,
            "lease_id": self.lease_id,
            "job_id": self.job_id,
            "claimed_at": self.claimed_at,
            "released_at": self.released_at,
            "reset_started_at": self.reset_started_at,
            "reset_complete_at": self.reset_complete_at,
            "delete_requested_at": self.delete_requested_at,
            "delete_confirmed_at": self.delete_confirmed_at,
            "delete_in_flight": self.delete_in_flight,
            "reclaim_on_ready": self.reclaim_on_ready,
            "clone_attempts": self.clone_attempts,
            "delete_attempts": self.delete_attempts,
            "clone_call_timed_out": self.clone_call_timed_out,
            "delete_call_timed_out": self.delete_call_timed_out,
            "write_count": self.write_count,
            "write_bytes": self.write_bytes,
            "last_reason": self.last_reason,
            "quarantine_reason": self.quarantine_reason,
            "tags": self.tags,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Disk":
        return cls(
            request_id=d["request_id"],
            batch_id=d["batch_id"],
            source_snapshot_id=d["source_snapshot_id"],
            generation=int(d["generation"]),
            size_gb=int(d["size_gb"]),
            created_at=float(d["created_at"]),
            disk_id=d.get("disk_id"),
            state=DiskState(d.get("state", DiskState.CLONING.value)),
            ready_at=d.get("ready_at"),
            receipt_at=d.get("receipt_at"),
            receipt_late=bool(d.get("receipt_late", False)),
            lease_id=d.get("lease_id"),
            job_id=d.get("job_id"),
            claimed_at=d.get("claimed_at"),
            released_at=d.get("released_at"),
            reset_started_at=d.get("reset_started_at"),
            reset_complete_at=d.get("reset_complete_at"),
            delete_requested_at=d.get("delete_requested_at"),
            delete_confirmed_at=d.get("delete_confirmed_at"),
            delete_in_flight=bool(d.get("delete_in_flight", False)),
            reclaim_on_ready=bool(d.get("reclaim_on_ready", False)),
            clone_attempts=int(d.get("clone_attempts", 0)),
            delete_attempts=int(d.get("delete_attempts", 0)),
            clone_call_timed_out=bool(d.get("clone_call_timed_out", False)),
            delete_call_timed_out=bool(d.get("delete_call_timed_out", False)),
            write_count=int(d.get("write_count", 0)),
            write_bytes=int(d.get("write_bytes", 0)),
            last_reason=d.get("last_reason", ""),
            quarantine_reason=d.get("quarantine_reason", ""),
            tags=dict(d.get("tags", {})),
        )


@dataclass
class Lease:
    lease_id: str
    job_id: str
    disk_id: str
    request_id: str
    generation: int
    source_snapshot_id: str
    arrived_at: float
    claimed_at: float
    service_seconds: float
    state: LeaseState = LeaseState.ACTIVE
    released_at: Optional[float] = None
    wait_seconds: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "lease_id": self.lease_id,
            "job_id": self.job_id,
            "disk_id": self.disk_id,
            "request_id": self.request_id,
            "generation": self.generation,
            "source_snapshot_id": self.source_snapshot_id,
            "arrived_at": self.arrived_at,
            "claimed_at": self.claimed_at,
            "service_seconds": self.service_seconds,
            "state": self.state.value,
            "released_at": self.released_at,
            "wait_seconds": self.wait_seconds,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Lease":
        return cls(
            lease_id=d["lease_id"],
            job_id=d["job_id"],
            disk_id=d["disk_id"],
            request_id=d["request_id"],
            generation=int(d["generation"]),
            source_snapshot_id=d["source_snapshot_id"],
            arrived_at=float(d["arrived_at"]),
            claimed_at=float(d["claimed_at"]),
            service_seconds=float(d["service_seconds"]),
            state=LeaseState(d.get("state", LeaseState.ACTIVE.value)),
            released_at=d.get("released_at"),
            wait_seconds=float(d.get("wait_seconds", 0.0)),
        )


@dataclass
class JobWait:
    job_id: str
    arrived_at: float
    service_seconds: float


@dataclass
class ClaimRecord:
    lease_id: str
    job_id: str
    request_id: str
    disk_id: str
    generation: int
    source_snapshot_id: str
    arrived_at: float
    claimed_at: float
    wait_seconds: float
    strategy: str = ""

    def to_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class ScheduledEvent:
    """An event in the simulation heap."""

    at: float
    kind: str
    seq: int
    data: dict[str, Any] = field(default_factory=dict)


class InvariantViolation(RuntimeError):
    """Raised when a pool invariant is broken (programming/fault bug)."""


class WriteBeforeClaimError(RuntimeError):
    """A job tried to write to a disk that is not actively leased."""
