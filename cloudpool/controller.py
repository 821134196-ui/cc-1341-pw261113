"""Pool controller: the brain of the auto-replenishing clone pool.

Flows wired together here:

* **Snapshot publish**  -> new generation becomes the only dispatchable source;
  the rollover strategy (staged / big-bang) drives eviction + replenishment.
* **Capacity quota**    -> every clone reserves GB before the cloud call;
  receipts convert reservation to occupancy; delete confirmations release it.
  Replenishment only issues what quota admits, and a quota shortage triggers
  reclamation of stale idle disks first.
* **Reclamation**       -> idle disks of non-current / invalidated sources are
  deleted immediately; cloned-but-stale intents are marked for deletion on
  receipt; LEASED stale disks are pinned and deleted only after release.
* **External call faults** -> clone/delete calls schedule timeout + continued
  completion/late-receipt callbacks; outcomes are applied idempotently by
  request token / disk identity.
* **Recovery**          -> a restored controller replays the JSONL ledger and
  reconciles its books against ``CloudBackend.list_disks()`` keyed by disk
  identity and client token.
"""

from __future__ import annotations

import random
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Optional, Protocol

from .cloud import CloudBackend
from .ledger import Ledger
from .model import (
    ClaimRecord,
    Disk,
    DiskState,
    InvariantViolation,
    JobWait,
    Lease,
    LeaseState,
    Snapshot,
    SnapshotState,
    WriteBeforeClaimError,
    EV_CLONE_RETURN,
    EV_CLONE_TIMEOUT,
    EV_CLONE_LATE,
    EV_DELETE_RETURN,
    EV_DELETE_TIMEOUT,
    EV_DELETE_LATE,
    EV_RESET_COMPLETE,
    EV_JOB_COMPLETE,
)
from .quota import Quota
from .strategies import RolloverStrategy, StagedStrategy, build_strategy


class Scheduler(Protocol):
    def schedule_at(self, at: float, kind: str, **data: Any) -> None: ...


class NullScheduler:
    """Drops future callbacks; used by direct unit tests that invoke handlers."""

    def schedule_at(self, at: float, kind: str, **data: Any) -> None:
        return None


@dataclass
class PoolConfig:
    target_idle: int = 4              # desired READY+CLONING+RESETTING current-gen disks
    batch_size: int = 2              # clones per replenishment batch
    disk_size_gb: int = 100
    client_timeout: float = 6.0      # caller-side timeout for cloud clone/delete calls
    clone_delay_range: tuple[float, float] = (8.0, 22.0)
    delete_delay_range: tuple[float, float] = (1.0, 4.0)
    reset_delay_range: tuple[float, float] = (3.0, 8.0)
    tick_interval: float = 5.0
    max_inflight_clones: int = 12
    reuse_returned: bool = True       # reset returned current-gen disks instead of deleting
    price_per_gb_hour: float = 0.01  # abstract cost units per GB-hour
    clone_unit_cost: float = 0.20     # per clone request
    reset_unit_cost: float = 0.02     # per sanitize/reset
    sla_wait_seconds: float = 120.0
    strategy: str = "staged"


@dataclass
class ReconcileReport:
    adopted_identities: int = 0       # intents matched to a cloud disk_id while still creating
    adopted_receipts: int = 0         # missed READY receipts applied from cloud truth
    token_matches: int = 0           # cloud disks matched to a ledger intent via client token
    delete_confirmed: int = 0        # lost delete confirmations recovered
    quarantined: int = 0             # unknown / mismatched cloud disks
    mismatched: int = 0
    missing_in_cloud: int = 0
    clone_failed: int = 0
    active_leases: int = 0
    leased_disks: int = 0
    quota_after: dict[str, Any] = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


class PoolController:
    def __init__(
        self,
        ledger: Ledger,
        backend: CloudBackend,
        quota: Quota,
        config: Optional[PoolConfig] = None,
        scheduler: Optional[Scheduler] = None,
        rng: Optional[random.Random] = None,
        strategy: Optional[RolloverStrategy] = None,
    ):
        self.ledger = ledger
        self.backend = backend
        self.quota = quota
        self.cfg = config or PoolConfig()
        self.sched: Scheduler = scheduler or NullScheduler()
        self.rng = rng or random.Random(0)
        self.strategy = strategy or build_strategy(self.cfg.strategy)

        # --- authoritative in-memory state (rebuilt by replay on restore) ---
        self.snapshots: dict[str, Snapshot] = {}
        self.current_snapshot_id: Optional[str] = None
        self.disks: dict[str, Disk] = {}            # request_id -> Disk
        self.disk_id_index: dict[str, str] = {}    # cloud disk_id -> request_id
        self.leases: dict[str, Lease] = {}
        self.job_waits: dict[str, JobWait] = {}
        self.queue: deque[str] = deque()                  # FIFO job ids awaiting a disk
        self.audit: list[ClaimRecord] = []
        self.samples: list[dict[str, Any]] = []
        self.counters: dict[str, int] = {}
        self.reconcile_reports: list[ReconcileReport] = []

        # big-bang clear gate
        self.clear_gate = False
        self.clear_generation: Optional[int] = None
        self.clear_opened_at: Optional[float] = None
        self.rollover: Optional[dict[str, Any]] = None  # {old_gen,new_gen,publish_at}

        # sequence counters (rebuilt from events on replay)
        self._clone_seq = 0
        self._lease_seq = 0
        self._batch_seq = 0
        self._last_quota_block_log = -1.0

    # ============================================================== logging
    def _log(self, kind: str, now: float, **payload: Any) -> dict[str, Any]:
        return self.ledger.append(kind, now, **payload)

    def _count(self, key: str, delta: int = 1) -> None:
        self.counters[key] = self.counters.get(key, 0) + delta

    # ============================================================ snapshots
    def current_generation(self) -> int:
        snap = self.snapshots.get(self.current_snapshot_id) if self.current_snapshot_id else None
        return snap.generation if snap else 0

    def publish_snapshot(
        self,
        snapshot_id: str,
        now: float,
        generation: Optional[int] = None,
        size_gb: Optional[int] = None,
        note: str = "",
    ) -> Snapshot:
        if snapshot_id in self.snapshots:
            return self.snapshots[snapshot_id]
        if generation is None:
            generation = max((s.generation for s in self.snapshots.values()), default=0) + 1
        size = int(size_gb or self.cfg.disk_size_gb)
        old_id = self.current_snapshot_id
        old_gen = self.current_generation()
        snap = Snapshot(snapshot_id=snapshot_id, generation=generation, size_gb=size,
                        created_at=now, state=SnapshotState.ACTIVE, note=note)
        self.snapshots[snapshot_id] = snap
        self.current_snapshot_id = snapshot_id
        if old_id is not None and generation > old_gen:
            self.rollover = {"old_snapshot": old_id, "old_gen": old_gen,
                             "new_snapshot": snapshot_id, "new_gen": generation,
                             "publish_at": now}
        self._log("snapshot_published", now, snapshot=snap.to_dict())
        self._count("snapshots_published")
        self.strategy.on_publish(self, now, old_id)
        self.sample(now)
        return snap

    def invalidate_snapshot(self, snapshot_id: str, now: float) -> Snapshot:
        snap = self.snapshots.get(snapshot_id)
        if snap is None:
            raise KeyError(f"unknown snapshot {snapshot_id}")
        if snap.state == SnapshotState.INVALIDATED:
            return snap
        snap.state = SnapshotState.INVALIDATED
        self._log("snapshot_invalidated", now, snapshot_id=snapshot_id,
                  generation=snap.generation)
        self._count("snapshots_invalidated")
        self.reclaim_stale(now, reason="snapshot-invalidated")
        self._dispatch(now)
        self.sample(now)
        return snap

    def _is_stale(self, disk: Disk) -> bool:
        """A disk is stale when its source is no longer the current active
        snapshot (generation routing) or its source was invalidated."""
        snap = self.snapshots.get(disk.source_snapshot_id)
        if snap is None:
            return True
        if snap.state == SnapshotState.INVALIDATED:
            return True
        if disk.source_snapshot_id != self.current_snapshot_id:
            return True
        return False

    def is_dispatchable(self, disk: Disk) -> bool:
        """Hard dispatch predicate: READY + provenance == current active
        snapshot + generation agrees. This is the guard that guarantees no
        old-generation / invalidated-source disk is ever dispatched."""
        if disk.state != DiskState.READY:
            return False
        snap = self.snapshots.get(disk.source_snapshot_id)
        if snap is None or snap.state != SnapshotState.ACTIVE:
            return False
        if disk.source_snapshot_id != self.current_snapshot_id:
            return False
        cur = self.snapshots.get(self.current_snapshot_id or "")
        if cur is None or disk.generation != cur.generation:
            return False
        return True

    # =============================================================== jobs
    def arrive_job(self, job_id: str, now: float, service_seconds: float,
                   arrived_at: Optional[float] = None) -> Optional[Lease]:
        """External job arrival. Returns an existing lease if the job was
        already served (idempotent retry), else queues the job.

        ``arrived_at`` lets recovery re-submit jobs that arrived during an
        outage while preserving their original wait start; dispatch itself
        happens at ``now``.
        """
        existing = self._lease_for_job(job_id)
        if existing is not None:
            return existing
        if job_id in self.job_waits:
            return None
        started_at = arrived_at if arrived_at is not None else now
        self.job_waits[job_id] = JobWait(job_id=job_id, arrived_at=started_at,
                                         service_seconds=service_seconds)
        self.queue.append(job_id)
        self._log("job_arrived", now, job_id=job_id, service_seconds=service_seconds,
                  arrived_at=started_at)
        self._count("jobs_arrived")
        self._dispatch(now)
        self.sample(now)
        return self._lease_for_job(job_id)

    def _lease_for_job(self, job_id: str) -> Optional[Lease]:
        for lease in self.leases.values():
            if lease.job_id == job_id:
                return lease
        return None

    def _pick_eligible(self) -> Optional[Disk]:
        candidates = [d for d in self.disks.values() if self.is_dispatchable(d)]
        if not candidates:
            return None
        # Oldest ready first: deterministic FIFO, drains the warmest disks.
        candidates.sort(key=lambda d: (d.ready_at if d.ready_at is not None else d.created_at,
                                        d.request_id))
        return candidates[0]

    def _dispatch(self, now: float) -> None:
        while self.queue:
            job_id = self.queue[0]
            wait = self.job_waits.get(job_id)
            if wait is None:
                self.queue.popleft()
                continue
            disk = self._pick_eligible()
            if disk is None:
                break
            self.queue.popleft()
            self._claim(disk, wait, now)

    def _claim(self, disk: Disk, wait: JobWait, now: float) -> Lease:
        if disk.disk_id is None:
            raise InvariantViolation(f"cannot claim disk {disk.request_id} without cloud identity")
        if not self.is_dispatchable(disk):
            raise InvariantViolation(
                f"refuse claim of non-dispatchable disk {disk.disk_id} "
                f"(gen={disk.generation}, source={disk.source_snapshot_id})")
        self._lease_seq += 1
        lease_id = f"lease-{self._lease_seq:05d}"
        wait_seconds = max(0.0, now - wait.arrived_at)
        lease = Lease(
            lease_id=lease_id, job_id=wait.job_id, disk_id=disk.disk_id,
            request_id=disk.request_id, generation=disk.generation,
            source_snapshot_id=disk.source_snapshot_id, arrived_at=wait.arrived_at,
            claimed_at=now, service_seconds=wait.service_seconds,
            wait_seconds=wait_seconds,
        )
        disk.state = DiskState.LEASED
        disk.lease_id = lease_id
        disk.job_id = wait.job_id
        disk.claimed_at = now
        self.leases[lease_id] = lease
        self.audit.append(ClaimRecord(
            lease_id=lease_id, job_id=wait.job_id, request_id=disk.request_id,
            disk_id=disk.disk_id, generation=disk.generation,
            source_snapshot_id=disk.source_snapshot_id, arrived_at=wait.arrived_at,
            claimed_at=now, wait_seconds=wait_seconds, strategy=self.strategy.name,
        ))
        self._log("lease_claimed", now, lease=lease.to_dict())
        self._count("claims")
        # The job runs on the leased disk; its completion drives the return.
        self.sched.schedule_at(now + wait.service_seconds, EV_JOB_COMPLETE,
                               lease_id=lease_id)
        return lease

    def write_data(self, lease_id: str, n_bytes: int, now: float) -> bool:
        """Data-plane gate: writes are accepted only while the lease is active
        and the disk is in LEASED state. Before claim this raises."""
        lease = self.leases.get(lease_id)
        if lease is None or lease.state != LeaseState.ACTIVE:
            raise WriteBeforeClaimError(f"lease {lease_id} is not active")
        disk = self.disks.get(lease.request_id)
        if disk is None or disk.state != DiskState.LEASED or disk.lease_id != lease_id:
            raise WriteBeforeClaimError(
                f"disk for lease {lease_id} is not in LEASED state "
                f"(disk={disk.state if disk else None})")
        disk.write_count += 1
        disk.write_bytes += int(n_bytes)
        self._log("data_written", now, lease_id=lease_id, request_id=disk.request_id,
                  disk_id=disk.disk_id, bytes=int(n_bytes))
        self._count("data_writes")
        return True

    def release_lease(self, lease_id: str, now: float) -> bool:
        lease = self.leases.get(lease_id)
        if lease is None:
            return False
        if lease.state == LeaseState.RETURNED:
            return False  # idempotent release
        lease.state = LeaseState.RETURNED
        lease.released_at = now
        disk = self.disks.get(lease.request_id)
        self._log("lease_released", now, lease=lease.to_dict())
        self._count("leases_returned")
        if disk is not None:
            disk.released_at = now
            stale = self._is_stale(disk) or not self.cfg.reuse_returned
            if stale:
                reason = ("release:old-generation-pinned" if self._is_stale(disk)
                           else "release:no-reuse-policy")
                # Transition out of LEASED before the delete path.
                disk.state = DiskState.DELETING
                disk.lease_id = None
                self._delete_disk(disk, now, reason)
            else:
                disk.state = DiskState.RESETTING
                disk.reset_started_at = now
                self._log("reset_started", now, request_id=disk.request_id,
                          disk_id=disk.disk_id, until=now + self._reset_delay())
                self.sched.schedule_at(now + self._reset_delay(), EV_RESET_COMPLETE,
                                      request_id=disk.request_id)
        self._maybe_open_clear_gate(now)
        self._dispatch(now)
        self.sample(now)
        return True

    def _reset_delay(self) -> float:
        lo, hi = self.cfg.reset_delay_range
        return self.rng.uniform(lo, hi)

    # =========================================================== replenish
    def replenish(self, now: float, reason: str = "tick") -> int:
        if not self.strategy.allow_new_generation_clones(self, now):
            self._count("replenish_gate_blocked")
            return 0
        snap = self.snapshots.get(self.current_snapshot_id or "")
        if snap is None or snap.state != SnapshotState.ACTIVE:
            return 0
        cur_gen = snap.generation
        pipeline_states = {DiskState.CLONING, DiskState.READY, DiskState.RESETTING}
        pipeline = [d for d in self.disks.values()
                    if d.generation == cur_gen
                    and d.source_snapshot_id == snap.snapshot_id
                    and d.state in pipeline_states]
        need = self.cfg.target_idle - len(pipeline)
        if need <= 0:
            return 0
        inflight = sum(1 for d in pipeline if d.state == DiskState.CLONING)
        issued = 0
        guard = 0
        while need > 0 and inflight < self.cfg.max_inflight_clones and guard < 64:
            guard += 1
            n = min(self.cfg.batch_size, need,
                    self.cfg.max_inflight_clones - inflight)
            self._batch_seq += 1
            batch_id = f"batch-g{cur_gen}-{int(now)}-{self._batch_seq:03d}"
            made = 0
            for _ in range(n):
                size = snap.size_gb
                if not self.quota.can_reserve(size):
                    # Quota pressure: reclaim reclaimable stale disks first and
                    # retry once; leased old disks pin their quota until return.
                    self.reclaim_stale(now, reason="quota-pressure")
                    if not self.quota.can_reserve(size):
                        self._count("quota_blocked")
                        if self._last_quota_block_log != now:
                            self._last_quota_block_log = now
                            self._log("quota_blocked", now, want_gb=size,
                                      free_gb=self.quota.free_gb,
                                      committed_gb=self.quota.committed_gb,
                                      reason=reason)
                        break
                self._clone_one(snap, batch_id, now)
                made += 1
                issued += 1
                need -= 1
                inflight += 1
            if made == 0:
                break
        if issued:
            self._count("batches_issued")
        return issued

    def _clone_one(self, snap: Snapshot, batch_id: str, now: float) -> Disk:
        self._clone_seq += 1
        request_id = f"req-g{snap.generation}-{self._clone_seq:05d}"
        tags = {"generation": str(snap.generation), "batch_id": batch_id,
                "request_id": request_id, "source_snapshot": snap.snapshot_id}
        disk = Disk(request_id=request_id, batch_id=batch_id,
                    source_snapshot_id=snap.snapshot_id, generation=snap.generation,
                    size_gb=snap.size_gb, created_at=now, tags=tags)
        disk.clone_attempts = 1
        self.disks[request_id] = disk
        self.quota.reserve(snap.size_gb)
        self._log("clone_requested", now, disk=disk.to_dict())
        op = self.backend.begin_clone(
            token=request_id, snapshot_id=snap.snapshot_id,
            generation=snap.generation, size_gb=snap.size_gb, now=now, tags=tags)
        self._schedule_clone_call(disk, now, op.completes_at)
        self._count("clones_requested")
        return disk

    # =========================================================== reclamation
    def reclaim_stale(self, now: float, reason: str = "reclaim") -> dict[str, int]:
        """Evict every reclaimable stale disk.

        READY stale disks are deleted now; CLONING/RESETTING stale disks are
        marked so they are deleted the moment they become ready; LEASED stale
        disks are pinned and untouched (their return path deletes them).
        """
        counts = {"ready_deleted": 0, "cloning_marked": 0,
                  "resetting_marked": 0, "leased_pinned": 0, "deleting": 0}
        for disk in list(self.disks.values()):
            if disk.state in (DiskState.DELETED, DiskState.QUARANTINED, DiskState.FAILED):
                continue
            if not self._is_stale(disk):
                continue
            if disk.state == DiskState.LEASED:
                counts["leased_pinned"] += 1
                self._count("old_leased_pinned")
            elif disk.state == DiskState.READY:
                self._delete_disk(disk, now, reason)
                counts["ready_deleted"] += 1
            elif disk.state == DiskState.CLONING:
                if not disk.reclaim_on_ready:
                    disk.reclaim_on_ready = True
                    self._log("reclaim_marked", now, request_id=disk.request_id,
                              reason=reason)
                counts["cloning_marked"] += 1
            elif disk.state == DiskState.RESETTING:
                disk.reclaim_on_ready = True
                counts["resetting_marked"] += 1
            elif disk.state == DiskState.DELETING:
                counts["deleting"] += 1
        return counts

    def _delete_disk(self, disk: Disk, now: float, reason: str) -> None:
        """Issue (or idempotently re-drive) a cloud delete."""
        if disk.state == DiskState.DELETED:
            return
        if disk.state == DiskState.DELETING and disk.delete_in_flight:
            return
        if disk.disk_id is None:
            # Identity unconfirmed (late clone receipt): defer until receipt.
            disk.reclaim_on_ready = True
            self._log("reclaim_marked", now, request_id=disk.request_id, reason=reason)
            return
        disk.state = DiskState.DELETING
        if disk.delete_requested_at is None:
            disk.delete_requested_at = now
        disk.delete_attempts += 1
        disk.delete_in_flight = True
        disk.last_reason = reason
        self._log("delete_requested", now, request_id=disk.request_id,
                  disk_id=disk.disk_id, reason=reason, attempt=disk.delete_attempts)
        op = self.backend.begin_delete(disk.disk_id, now)
        self._schedule_delete_call(disk, now, op.completes_at)
        self._count("delete_requested")

    def _maybe_open_clear_gate(self, now: float) -> None:
        if not self.clear_gate:
            return
        cur_gen = self.current_generation()
        remaining = [d for d in self.disks.values()
                      if d.generation < cur_gen
                      and d.state not in (DiskState.DELETED, DiskState.QUARANTINED)]
        if remaining:
            return
        self.clear_gate = False
        self.clear_opened_at = now
        self._log("clear_gate", now, open=True, generation=cur_gen)
        self._count("clear_gate_opened")
        self.replenish(now, reason="clear-complete-rebuild")

    # ============================================ cloud call timeout semantics
    def _schedule_clone_call(self, disk: Disk, now: float, completion_at: float) -> None:
        timeout_at = now + self.cfg.client_timeout
        if completion_at <= timeout_at:
            self.sched.schedule_at(completion_at, EV_CLONE_RETURN,
                                   request_id=disk.request_id)
        else:
            # Caller times out; the cloud op continues and its receipt arrives late.
            self.sched.schedule_at(timeout_at, EV_CLONE_TIMEOUT,
                                   request_id=disk.request_id)
            self.sched.schedule_at(completion_at, EV_CLONE_LATE,
                                   request_id=disk.request_id)

    def _schedule_delete_call(self, disk: Disk, now: float, completion_at: float) -> None:
        timeout_at = now + self.cfg.client_timeout
        if completion_at <= timeout_at:
            self.sched.schedule_at(completion_at, EV_DELETE_RETURN,
                                  disk_id=disk.disk_id, request_id=disk.request_id)
        else:
            self.sched.schedule_at(timeout_at, EV_DELETE_TIMEOUT,
                                   disk_id=disk.disk_id, request_id=disk.request_id)
            self.sched.schedule_at(completion_at, EV_DELETE_LATE,
                                  disk_id=disk.disk_id, request_id=disk.request_id)

    # ------------------------------------------------- cloud callback handlers
    def on_clone_return(self, request_id: str, now: float) -> None:
        disk = self.disks.get(request_id)
        if disk is None:
            return
        rec = self.backend.receipt_for_token(request_id, now)
        if rec is None:
            return
        if rec.state == "failed":
            self._clone_failed(disk, now, rec.error or "clone failed")
        else:
            self._apply_clone_receipt(disk, rec.disk_id, now, late=False)

    def on_clone_timeout(self, request_id: str, now: float) -> None:
        disk = self.disks.get(request_id)
        if disk is None:
            return
        disk.clone_call_timed_out = True
        self._log("clone_call_timeout", now, request_id=request_id)
        self._count("clone_call_timeout")

    def on_clone_late(self, request_id: str, now: float) -> None:
        disk = self.disks.get(request_id)
        if disk is None:
            return
        rec = self.backend.receipt_for_token(request_id, now)
        if rec is None:
            return
        if rec.state == "failed":
            self._clone_failed(disk, now, rec.error or "clone failed")
        else:
            self._apply_clone_receipt(disk, rec.disk_id, now, late=True)

    def _clone_failed(self, disk: Disk, now: float, error: str) -> None:
        if disk.state == DiskState.FAILED:
            return
        disk.state = DiskState.FAILED
        disk.last_error = error
        self._log("clone_failed", now, request_id=disk.request_id,
                  disk_id=disk.disk_id, error=error)
        self.quota.release_reservation(disk.size_gb)
        self._count("clone_failed")
        self.replenish(now, reason="clone-failed")

    def _apply_clone_receipt(self, disk: Disk, disk_id: str, now: float,
                             late: bool, reconciled: bool = False) -> None:
        # Idempotent: duplicate/late delivery of an already-applied receipt.
        if disk.disk_id is not None and disk.disk_id != disk_id:
            self._quarantine(disk, now, f"identity conflict: ledger {disk.disk_id} "
                                        f"vs receipt {disk_id}")
            return
        mapped = self.disk_id_index.get(disk_id)
        if mapped is not None and mapped != disk.request_id:
            other = self.disks.get(mapped)
            self._quarantine(disk, now, f"disk_id {disk_id} already bound to {mapped}")
            if other is not None:
                self._quarantine(other, now, f"disk_id {disk_id} double-bound")
            return
        disk.disk_id = disk_id
        self.disk_id_index[disk_id] = disk.request_id
        if disk.state == DiskState.CLONING:
            # This receipt is the first *usable* confirmation of the intent,
            # whether or not the cloud identity was attached early during
            # reconciliation. Reservation -> occupied exactly once.
            self.quota.confirm(disk.size_gb)
            disk.state = DiskState.READY
            disk.ready_at = now
            disk.receipt_at = now
            disk.receipt_late = late or disk.receipt_late
            self._log("clone_receipt", now, request_id=disk.request_id, disk_id=disk_id,
                      late=late, reconciled=reconciled)
            self._count("clone_receipt_late" if late else "clone_receipt")
        else:
            self._count("duplicate_receipt")
        # A receipt for a stale source must never enter the eligible pool.
        self.reclaim_stale(now, reason="receipt:stale-source")
        self._dispatch(now)
        self.sample(now)

    def _quarantine(self, disk: Disk, now: float, reason: str) -> None:
        disk.state = DiskState.QUARANTINED
        disk.quarantine_reason = reason
        self._log("reconcile_quarantine", now, request_id=disk.request_id,
                  disk_id=disk.disk_id, reason=reason)
        self._count("quarantined")

    def on_delete_return(self, disk_id: str, request_id: str, now: float) -> None:
        rec = self.backend.delete_status(disk_id, now)
        if rec.state == "deleted":
            self._apply_delete_confirmed(disk_id, now, late=False)
        elif rec.state == "available":
            # Delete op failed server-side; disk still exists -> re-drive.
            disk = self._disk_by_id(disk_id)
            if disk is not None:
                disk.delete_in_flight = False
                self._delete_disk(disk, now, reason="delete-failed-redrive")

    def on_delete_timeout(self, disk_id: str, request_id: str, now: float) -> None:
        disk = self._disk_by_id(disk_id)
        if disk is not None:
            disk.delete_call_timed_out = True
        self._log("delete_call_timeout", now, disk_id=disk_id, request_id=request_id)
        self._count("delete_call_timeout")

    def on_delete_late(self, disk_id: str, request_id: str, now: float) -> None:
        rec = self.backend.delete_status(disk_id, now)
        if rec.state == "deleted":
            self._apply_delete_confirmed(disk_id, now, late=True)
        elif rec.state == "available":
            disk = self._disk_by_id(disk_id)
            if disk is not None:
                disk.delete_in_flight = False
                self._delete_disk(disk, now, reason="delete-late-failed-redrive")

    def _apply_delete_confirmed(self, disk_id: str, now: float, late: bool) -> None:
        rid = self.disk_id_index.get(disk_id)
        disk = self.disks.get(rid) if rid else None
        if disk is None:
            self._log("delete_confirmed_unknown", now, disk_id=disk_id, late=late)
            return
        if disk.state == DiskState.DELETED:
            self._count("duplicate_delete_confirm")
            return
        disk.state = DiskState.DELETED
        disk.delete_confirmed_at = now
        disk.delete_in_flight = False
        self._log("delete_confirmed", now, request_id=disk.request_id, disk_id=disk_id,
                  late=late)
        self.quota.release_used(disk.size_gb)
        self._count("delete_confirmed_late" if late else "delete_confirmed")
        self._maybe_open_clear_gate(now)
        self.reclaim_stale(now, reason="delete-confirmed")
        self.replenish(now, reason="delete-confirmed-quota-release")
        self._dispatch(now)
        self.sample(now)

    def on_reset_complete(self, request_id: str, now: float) -> None:
        disk = self.disks.get(request_id)
        if disk is None or disk.state != DiskState.RESETTING:
            return
        disk.reset_complete_at = now
        self._count("reset_done")
        self._log("reset_complete", now, request_id=request_id, disk_id=disk.disk_id)
        if self._is_stale(disk) or disk.reclaim_on_ready:
            self._delete_disk(disk, now, reason="reset-done:stale-source")
        else:
            disk.state = DiskState.READY
            disk.ready_at = now
            disk.write_count = disk.write_count  # history retained in ledger
            self._dispatch(now)
        self.sample(now)

    def on_job_complete(self, lease_id: str, now: float) -> None:
        self.release_lease(lease_id, now)

    def tick(self, now: float) -> None:
        self.reclaim_stale(now, reason="tick")
        self.replenish(now, reason="tick")
        self._dispatch(now)
        self.sample(now)

    def _disk_by_id(self, disk_id: str) -> Optional[Disk]:
        rid = self.disk_id_index.get(disk_id)
        return self.disks.get(rid) if rid else None

    def sample(self, now: float) -> None:
        ready_cur = cloning_cur = resetting_cur = leased = old_alive = new_ready = 0
        cur_gen = self.current_generation()
        cur_snap = self.current_snapshot_id
        for d in self.disks.values():
            if d.state == DiskState.READY:
                if d.source_snapshot_id == cur_snap and d.generation == cur_gen:
                    ready_cur += 1
                    new_ready += 1
                elif d.generation < cur_gen:
                    old_alive += 1
            elif d.state == DiskState.CLONING:
                if d.generation == cur_gen:
                    cloning_cur += 1
                elif d.generation < cur_gen:
                    old_alive += 1
            elif d.state == DiskState.RESETTING:
                if d.generation == cur_gen:
                    resetting_cur += 1
                else:
                    old_alive += 1
            elif d.state == DiskState.LEASED:
                leased += 1
                if d.generation < cur_gen:
                    old_alive += 1
            elif d.state == DiskState.DELETING:
                if d.generation < cur_gen:
                    old_alive += 1
        self.samples.append({
            "t": round(now, 3), "ready_current": ready_cur,
            "cloning_current": cloning_cur, "resetting_current": resetting_cur,
            "leased": leased, "queue": len(self.queue), "old_alive": old_alive,
            "rollover_new_receipts": sum(
                1 for d in self.disks.values()
                if self.rollover is not None
                and d.generation == self.rollover["new_gen"]
                and d.receipt_at is not None),
            "quota_used": self.quota.used_gb, "quota_reserved": self.quota.reserved_gb,
        })

    # ========================================================== recovery
    @classmethod
    def from_ledger(
        cls,
        ledger_path: str,
        backend: CloudBackend,
        quota_limit_gb: int,
        config: Optional[PoolConfig] = None,
        scheduler: Optional[Scheduler] = None,
        rng: Optional[random.Random] = None,
        strategy: Optional[RolloverStrategy] = None,
    ) -> "PoolController":
        ledger = Ledger(ledger_path)
        ctrl = cls(ledger=ledger, backend=backend, quota=Quota(quota_limit_gb),
                   config=config, scheduler=scheduler, rng=rng, strategy=strategy)
        ctrl.replay()
        return ctrl

    def replay(self) -> None:
        """Rebuild all in-memory state by folding the durable event log."""
        queued_job_ids: list[str] = []
        for e in self.ledger.events:
            kind = e["kind"]
            if kind == "snapshot_published":
                snap = Snapshot.from_dict(e["snapshot"])
                self.snapshots[snap.snapshot_id] = snap
                self.current_snapshot_id = snap.snapshot_id
            elif kind == "snapshot_invalidated":
                snap = self.snapshots.get(e["snapshot_id"])
                if snap is not None:
                    snap.state = SnapshotState.INVALIDATED
            elif kind == "job_arrived":
                jid = e["job_id"]
                self.job_waits[jid] = JobWait(jid, float(e["ts"]),
                                              float(e.get("service_seconds", 0.0)))
                queued_job_ids.append(jid)
            elif kind == "clone_requested":
                disk = Disk.from_dict(e["disk"])
                self.disks[disk.request_id] = disk
                self.quota.reserve(disk.size_gb)
                seq = self._seq_suffix(disk.request_id)
                self._clone_seq = max(self._clone_seq, seq)
                if disk.batch_id:
                    bseq = self._seq_suffix(disk.batch_id.split("-")[-1] if False else disk.batch_id)
                    self._batch_seq = max(self._batch_seq, bseq)
            elif kind == "clone_call_timeout":
                d = self.disks.get(e["request_id"])
                if d:
                    d.clone_call_timed_out = True
            elif kind == "clone_receipt":
                d = self.disks.get(e["request_id"])
                if d is not None:
                    d.disk_id = e["disk_id"]
                    self.disk_id_index[e["disk_id"]] = d.request_id
                    if d.state == DiskState.CLONING:
                        self.quota.confirm(d.size_gb)
                        d.state = DiskState.READY
                        d.ready_at = float(e["ts"])
                        d.receipt_at = float(e["ts"])
                        d.receipt_late = bool(e.get("late", False))
            elif kind == "clone_failed":
                d = self.disks.get(e["request_id"])
                if d is not None:
                    if d.state != DiskState.FAILED:
                        self.quota.release_reservation(d.size_gb)
                    d.state = DiskState.FAILED
                    d.last_error = e.get("error")
            elif kind == "lease_claimed":
                lease = Lease.from_dict(e["lease"])
                self.leases[lease.lease_id] = lease
                seq = self._seq_suffix(lease.lease_id)
                self._lease_seq = max(self._lease_seq, seq)
                d = self.disks.get(lease.request_id)
                if d is not None:
                    d.state = DiskState.LEASED
                    d.lease_id = lease.lease_id
                    d.job_id = lease.job_id
                    d.claimed_at = lease.claimed_at
                queued_job_ids = [j for j in queued_job_ids if j != lease.job_id]
            elif kind == "data_written":
                d = self.disks.get(e["request_id"])
                if d is not None:
                    d.write_count += 1
                    d.write_bytes += int(e.get("bytes", 0))
            elif kind == "lease_released":
                lease = self.leases.get(e["lease"]["lease_id"]) if "lease" in e else None
                if lease is not None:
                    ld = e["lease"]
                    lease.state = LeaseState.RETURNED
                    lease.released_at = ld.get("released_at")
                jid = e.get("lease", {}).get("job_id")
                # disk transition is reproduced by the following reset/delete events
            elif kind == "reset_started":
                d = self.disks.get(e["request_id"])
                if d is not None:
                    d.state = DiskState.RESETTING
                    d.reset_started_at = float(e["ts"])
            elif kind == "reset_complete":
                d = self.disks.get(e["request_id"])
                if d is not None and d.state == DiskState.RESETTING:
                    d.state = DiskState.READY
                    d.reset_complete_at = float(e["ts"])
                    d.ready_at = float(e["ts"])
            elif kind == "delete_requested":
                d = self.disks.get(e["request_id"])
                if d is not None:
                    if e.get("disk_id"):
                        d.disk_id = e["disk_id"]
                        self.disk_id_index[e["disk_id"]] = d.request_id
                    d.state = DiskState.DELETING
                    d.delete_requested_at = float(e["ts"])
                    d.delete_attempts = int(e.get("attempt", d.delete_attempts + 1))
                    d.delete_in_flight = True
                    d.last_reason = e.get("reason", "")
            elif kind == "delete_call_timeout":
                d = self._disk_by_id(e["disk_id"])
                if d is not None:
                    d.delete_call_timed_out = True
            elif kind == "delete_confirmed":
                d = self.disks.get(e["request_id"])
                if d is not None:
                    d.state = DiskState.DELETED
                    d.delete_confirmed_at = float(e["ts"])
                    d.delete_in_flight = False
                    self.quota.release_used(d.size_gb)
            elif kind == "reclaim_marked":
                d = self.disks.get(e["request_id"])
                if d is not None:
                    d.reclaim_on_ready = True
            elif kind == "clear_gate":
                self.clear_gate = not bool(e.get("open", False))
                if e.get("open"):
                    self.clear_opened_at = float(e["ts"])
            elif kind == "reconcile_quarantine":
                d = self.disks.get(e["request_id"])
                if d is not None:
                    d.state = DiskState.QUARANTINED
                    d.quarantine_reason = e.get("reason", "")
            elif kind == "unknown_cloud_disk":
                rec = e["disk"]
                rid = f"orphan-{rec['disk_id']}"
                d = Disk(request_id=rid, batch_id="orphan",
                          source_snapshot_id=rec["snapshot_id"],
                          generation=int(rec["generation"]), size_gb=int(rec["size_gb"]),
                          created_at=float(rec["created_at"]), disk_id=rec["disk_id"],
                          state=DiskState.QUARANTINED,
                          quarantine_reason="cloud disk without ledger intent")
                self.disks[rid] = d
                self.disk_id_index[rec["disk_id"]] = rid
            # counters are rebuilt lazily via audit/events where needed.

        # Rebuild FIFO queue from jobs that never got a lease.
        leased_jobs = {l.job_id for l in self.leases.values()}
        self.queue = deque(jid for jid in queued_job_ids if jid not in leased_jobs)
        # Rebuild dispatch audit from claimed leases.
        strategy_name = self.strategy.name
        self.audit = [
            ClaimRecord(
                lease_id=l.lease_id, job_id=l.job_id, request_id=l.request_id,
                disk_id=l.disk_id, generation=l.generation,
                source_snapshot_id=l.source_snapshot_id, arrived_at=l.arrived_at,
                claimed_at=l.claimed_at, wait_seconds=l.wait_seconds,
                strategy=strategy_name)
            for l in sorted(self.leases.values(), key=lambda l: l.claimed_at)
            if l.state in (LeaseState.ACTIVE, LeaseState.RETURNED)
        ]
        # Rebuild rollover marker from published snapshots.
        pubs = [s for s in self.snapshots.values()]
        if len(pubs) >= 2:
            pubs.sort(key=lambda s: s.generation)
            old, new = pubs[-2], pubs[-1]
            self.rollover = {"old_snapshot": old.snapshot_id, "old_gen": old.generation,
                             "new_snapshot": new.snapshot_id, "new_gen": new.generation,
                             "publish_at": new.created_at}

    @staticmethod
    def _seq_suffix(token: str) -> int:
        tail = token.rsplit("-", 1)[-1]
        try:
            return int(tail)
        except ValueError:
            return 0

    def recover(self, now: float) -> ReconcileReport:
        """Reconcile the ledger against cloud identity truth after restart."""
        report = ReconcileReport()
        cloud = self.backend.list_disks()

        # ---- A. Cloud disks vs ledger, keyed by disk_id then client token ----
        for disk_id, rec in cloud.items():
            rid = self.disk_id_index.get(disk_id)
            disk = self.disks.get(rid) if rid else None
            if disk is None:
                # Identity fallback: the clone client token is the request_id.
                token_disk = self.disks.get(rec.client_token)
                if token_disk is not None and token_disk.disk_id in (None, disk_id):
                    disk = token_disk
                    rid = disk.request_id
                    self.disk_id_index[disk_id] = rid
                    report.token_matches += 1
                else:
                    # Truly unknown cloud disk: quarantine, never dispatch.
                    orphan = Disk(
                        request_id=f"orphan-{disk_id}", batch_id="orphan",
                        source_snapshot_id=rec.snapshot_id, generation=rec.generation,
                        size_gb=rec.size_gb, created_at=rec.created_at, disk_id=disk_id,
                        state=DiskState.QUARANTINED,
                        quarantine_reason="unknown cloud disk at reconciliation",
                        tags=dict(rec.tags))
                    self.disks[orphan.request_id] = orphan
                    self.disk_id_index[disk_id] = orphan.request_id
                    self._log("unknown_cloud_disk", now, disk=orphan.to_dict())
                    report.quarantined += 1
                    report.notes.append(f"unknown cloud disk {disk_id} quarantined")
                    continue

            # Identity attribute cross-check.
            if (disk.source_snapshot_id != rec.snapshot_id
                    or disk.generation != rec.generation):
                self._quarantine(disk, now,
                                 f"identity attribute mismatch ledger="
                                 f"({disk.source_snapshot_id},g{disk.generation}) "
                                 f"cloud=({rec.snapshot_id},g{rec.generation})")
                report.mismatched += 1
                report.quarantined += 1
                continue

            if rec.state == "deleted":
                if disk.state != DiskState.DELETED:
                    self._apply_delete_confirmed(disk_id, now, late=True)
                    report.delete_confirmed += 1
            elif rec.state == "failed":
                if disk.state == DiskState.CLONING:
                    self._clone_failed(disk, now, "cloud reports clone failed")
                    report.clone_failed += 1
            elif rec.state == "available":
                if disk.state == DiskState.CLONING:
                    # Receipt was never applied (timeout + crash/outage).
                    self._apply_clone_receipt(disk, disk_id, now, late=True,
                                              reconciled=True)
                    report.adopted_receipts += 1
                elif disk.disk_id is None:
                    disk.disk_id = disk_id
                    report.adopted_identities += 1
            elif rec.state == "creating":
                if disk.disk_id is None:
                    disk.disk_id = disk_id
                    self.disk_id_index[disk_id] = disk.request_id
                    self._log("reconcile_identity_adopted", now,
                              request_id=disk.request_id, disk_id=disk_id,
                              cloud_state="creating")
                    report.adopted_identities += 1
            elif rec.state == "deleting":
                if disk.state == DiskState.DELETING and not disk.delete_in_flight:
                    disk.delete_in_flight = True
                    self._delete_disk(disk, now, reason="reconcile-redrive-delete")

        # ---- B. Ledger confirmed disks missing from cloud inventory ----------
        for disk in list(self.disks.values()):
            if disk.disk_id is None or disk.state in (
                    DiskState.DELETED, DiskState.QUARANTINED, DiskState.FAILED):
                continue
            if disk.disk_id not in cloud:
                self._quarantine(disk, now, "ledger disk absent from cloud inventory")
                report.missing_in_cloud += 1
                report.quarantined += 1

        # ---- C. Occupancy / lease identity check ---------------------------
        active_leases = [l for l in self.leases.values() if l.state == LeaseState.ACTIVE]
        leased_disks = [d for d in self.disks.values() if d.state == DiskState.LEASED]
        report.active_leases = len(active_leases)
        report.leased_disks = len(leased_disks)
        lease_disk_ids = {l.disk_id for l in active_leases}
        leased_disk_ids = {d.disk_id for d in leased_disks}
        if lease_disk_ids != leased_disk_ids:
            report.notes.append(
                f"occupancy mismatch: active lease disks {sorted(lease_disk_ids)} "
                f"vs LEASED disks {sorted(leased_disk_ids)}")

        report.quota_after = self.quota.as_dict()
        self.reconcile_reports.append(report)
        self._log("controller_reconciled", now, report=report.as_dict())

        # Resume all connected flows from reconciled truth.
        self.reclaim_stale(now, reason="post-reconcile")
        self._maybe_open_clear_gate(now)
        self.replenish(now, reason="post-reconcile")
        self._dispatch(now)
        self.sample(now)
        return report

    # =========================================================== metrics
    def compute_metrics(self, end_time: float, cfg: Optional[PoolConfig] = None) -> dict[str, Any]:
        cfg = cfg or self.cfg
        waits = [c.wait_seconds for c in self.audit]
        unresolved = [jid for jid in self.queue]
        unresolved_wait = [max(0.0, end_time - self.job_waits[jid].arrived_at)
                           for jid in unresolved if jid in self.job_waits]
        all_waits = waits + unresolved_wait

        def pct(xs: list[float], q: float) -> float:
            if not xs:
                return 0.0
            xs = sorted(xs)
            idx = min(len(xs) - 1, int(round(q * (len(xs) - 1))))
            return xs[idx]

        # Cost from disk identity lifetimes (billed from creation to delete
        # confirmation, or to the horizon for still-live disks).
        holding_gb_hours = 0.0
        for d in self.disks.values():
            if d.state == DiskState.FAILED:
                continue
            end = d.delete_confirmed_at if d.delete_confirmed_at is not None else end_time
            start = d.created_at
            if end > start:
                holding_gb_hours += (end - start) / 3600.0 * d.size_gb
        holding_cost = holding_gb_hours * cfg.price_per_gb_hour
        clone_count = self.counters.get("clones_requested", 0)
        reset_count = self.counters.get("reset_done", 0)
        clone_cost = clone_count * cfg.clone_unit_cost
        reset_cost = reset_count * cfg.reset_unit_cost
        total_cost = holding_cost + clone_cost + reset_cost

        roll = self.rollover or {}
        pub_at = roll.get("publish_at")
        new_gen = roll.get("new_gen")
        new_receipts = [d.receipt_at for d in self.disks.values()
                        if new_gen is not None and d.generation == new_gen
                        and d.receipt_at is not None]
        old_deletes = [d.delete_confirmed_at for d in self.disks.values()
                       if roll.get("old_gen") is not None
                       and d.generation == roll["old_gen"]
                       and d.delete_confirmed_at is not None]
        new_claims = [c.claimed_at for c in self.audit
                      if new_gen is not None and c.generation == new_gen]
        old_alive_at_end = sum(
            1 for d in self.disks.values()
            if roll.get("old_gen") is not None and d.generation == roll["old_gen"]
            and d.state not in (DiskState.DELETED, DiskState.QUARANTINED))

        sla_breaches = sum(1 for w in waits if w > cfg.sla_wait_seconds)
        return {
            "strategy": self.strategy.name,
            "jobs_arrived": self.counters.get("jobs_arrived", len(self.job_waits)),
            "claims": len(self.audit),
            "unresolved": len(unresolved),
            "wait_mean": sum(waits) / len(waits) if waits else 0.0,
            "wait_p50": pct(waits, 0.50),
            "wait_p95": pct(waits, 0.95),
            "wait_max": max(waits) if waits else 0.0,
            "wait_total": sum(waits),
            "sla_breaches": sla_breaches,
            "sla_breach_rate": (sla_breaches / len(waits)) if waits else 0.0,
            "unresolved_wait_max": max(unresolved_wait) if unresolved_wait else 0.0,
            "holding_gb_hours": holding_gb_hours,
            "holding_cost": holding_cost,
            "clone_count": clone_count,
            "reset_count": reset_count,
            "clone_cost": clone_cost,
            "reset_cost": reset_cost,
            "total_cost": total_cost,
            "clone_call_timeouts": self.counters.get("clone_call_timeout", 0),
            "delete_call_timeouts": self.counters.get("delete_call_timeout", 0),
            "late_receipts": self.counters.get("clone_receipt_late", 0),
            "quota_blocked": self.counters.get("quota_blocked", 0),
            "gate_blocked": self.counters.get("replenish_gate_blocked", 0),
            "clear_gate_opened_at": self.clear_opened_at,
            "rollover_publish_at": pub_at,
            "new_gen_first_ready_at": min(new_receipts) if new_receipts else None,
            "new_gen_first_claim_at": min(new_claims) if new_claims else None,
            "old_gen_reclaimed_at": max(old_deletes) if old_deletes else None,
            "old_gen_alive_at_end": old_alive_at_end,
            "switchover_gap": (max(old_deletes) - pub_at)
            if old_deletes and pub_at is not None else None,
            "cost_breakdown": {
                "holding": round(holding_cost, 4),
                "clone": round(clone_cost, 4),
                "reset": round(reset_cost, 4),
            },
            "quota_final": self.quota.as_dict(),
            "backend_stats": self.backend.stats(),
        }


def check_invariants(ctrl: PoolController, now: float) -> list[str]:
    """Return a list of violated invariants (empty = healthy)."""
    violations: list[str] = []
    q = ctrl.quota
    if q.used_gb < 0 or q.reserved_gb < 0:
        violations.append(f"negative quota: {q.as_dict()}")
    if q.committed_gb > q.limit_gb:
        violations.append(f"quota overcommit at t={now}: {q.as_dict()}")
    if len(ctrl.disk_id_index) != len(set(ctrl.disk_id_index.values())):
        violations.append("disk_id_index maps two disk_ids to one request")
    seen_disk_ids: set[str] = set()
    for d in ctrl.disks.values():
        if d.disk_id:
            if d.disk_id in seen_disk_ids:
                violations.append(f"duplicate disk_id {d.disk_id}")
            seen_disk_ids.add(d.disk_id)
        if d.state == DiskState.LEASED:
            lease = ctrl.leases.get(d.lease_id or "")
            if lease is None or lease.state != LeaseState.ACTIVE:
                violations.append(f"disk {d.disk_id} LEASED without active lease {d.lease_id}")
            elif lease.disk_id != d.disk_id or lease.request_id != d.request_id:
                violations.append(f"lease {lease.lease_id} identity mismatch with disk {d.request_id}")
        if d.state == DiskState.READY and not ctrl.is_dispatchable(d):
            violations.append(
                f"READY disk {d.disk_id} (gen={d.generation},src={d.source_snapshot_id}) "
                f"is not dispatchable at t={now}")
    for lease in ctrl.leases.values():
        if lease.state == LeaseState.ACTIVE:
            d = ctrl.disks.get(lease.request_id)
            if d is None or d.state != DiskState.LEASED or d.disk_id != lease.disk_id:
                violations.append(f"active lease {lease.lease_id} not backed by LEASED disk")
    # Dispatch audit must never contain a non-current provenance at claim time
    # is checked by scenarios against the timeline; here check uniqueness.
    lease_ids = [c.lease_id for c in ctrl.audit]
    if len(lease_ids) != len(set(lease_ids)):
        violations.append("duplicate claim records")
    return violations
