"""Executable verification of the task's hard requirements.

Each check is a self-contained deterministic scenario with injected faults:

1. write-gate ordering      — data is written only after a claim/active lease;
2. late creation receipt    — caller timeout + continued op + late receipt,
                              exactly one cloud disk per idempotent intent;
3. crash + identity reconcile — restart from JSONL ledger, reconcile by
                              disk_id / client token, occupancy not lost,
                              slow delete redriven/confirmed;
4. snapshot invalidation    — a late old-generation receipt whose source is
                              invalidated is reclaimed and never dispatched;
5. quota <-> publish <-> reclaim — quota full forces reclamation first;
                              a leased old disk pins quota until returned;
6. big-bang gate            — no new-generation clone while old generation
                              still has live disks;
7. unknown cloud disk       — an unledgered cloud identity is quarantined.

Run:  python -m cloudpool.verify
"""

from __future__ import annotations

import os
import tempfile
import time
import traceback
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from .cloud import FaultPlan, CloudBackend
from .controller import PoolConfig, PoolController, check_invariants
from .ledger import Ledger
from .model import DiskState
from .quota import Quota
from .sim import Arrival, Scenario, Simulation, TimelineEvent
from .strategies import StagedStrategy, BigBangStrategy


@dataclass
class CheckResult:
    name: str
    ok: bool
    detail: str = ""
    elapsed: float = 0.0
    evidence: dict[str, Any] = field(default_factory=dict)


def _tmp_ledger() -> str:
    d = tempfile.mkdtemp(prefix="cloudpool-verify-")
    return os.path.join(d, "ledger.jsonl")


def _run(spec: Scenario) -> Simulation:
    sim = Simulation(spec)
    res = sim.run()
    # Convenience mirrors of the RunResult for scenario inspection.
    sim.result = res  # type: ignore[attr-defined]
    sim.audit = res.audit  # type: ignore[attr-defined]
    sim.reconcile_reports = res.reconcile_reports  # type: ignore[attr-defined]
    sim.metrics = res.metrics  # type: ignore[attr-defined]
    return sim


def _assert(cond: bool, msg: str, failures: list[str]) -> None:
    if not cond:
        failures.append(msg)


# ---------------------------------------------------------------- check 1
def check_write_gate_ordering() -> CheckResult:
    """Direct controller drive: writes are rejected before claim and after
    release; a reset disk is clean and reusable."""
    failures: list[str] = []
    ledger = Ledger()
    backend = _backend_fast()
    quota = _quota(2000)
    cfg = PoolConfig(target_idle=1, batch_size=1, client_timeout=100.0,
                     clone_delay_range=(1.0, 1.0), delete_delay_range=(1, 1),
                     reset_delay_range=(1.0, 1.0), reuse_returned=True)
    ctrl = PoolController(ledger, backend, quota, cfg, scheduler=_DropSched(),
                          strategy=StagedStrategy())
    ctrl.publish_snapshot("snap-g1", 0.0, generation=1, size_gb=100)
    disk = next(iter(ctrl.disks.values()))
    op = backend.get_clone_op(disk.request_id)
    backend.finish_clone(disk.request_id, op.completes_at)
    ctrl.on_clone_return(disk.request_id, op.completes_at)
    _assert(disk.state == DiskState.READY, "disk should be READY after receipt", failures)

    # Before any claim, even a well-formed lease id is rejected.
    rejected_before = False
    try:
        ctrl.write_data("lease-does-not-exist", 1024, 1.0)
    except Exception:
        rejected_before = True
    _assert(rejected_before, "write before claim must be rejected", failures)

    lease = ctrl.arrive_job("job-write-1", 10.0, 100.0)
    _assert(lease is not None, "job should be claimed", failures)
    assert lease is not None
    _assert(disk.state == DiskState.LEASED and disk.lease_id == lease.lease_id,
            "disk must be LEASED to the job", failures)
    # A post-claim write must succeed and be journaled AFTER lease_claimed.
    ok_write = ctrl.write_data(lease.lease_id, 4 * 1024 ** 3, 10.5)
    _assert(ok_write and disk.write_bytes == 4 * 1024 ** 3,
            "post-claim write must succeed and be accounted", failures)
    kinds = ledger.kinds()
    _assert("data_written" in kinds, "data write must be recorded", failures)
    first_write_seq = next(e["seq"] for e in ledger.events if e["kind"] == "data_written")
    claim_seq = next(e["seq"] for e in ledger.events if e["kind"] == "lease_claimed")
    _assert(claim_seq < first_write_seq, "data write must be journaled after claim", failures)

    ctrl.release_lease(lease.lease_id, 110.0)
    _assert(disk.state == DiskState.RESETTING, "returned disk should reset for reuse", failures)
    rejected_after = False
    try:
        ctrl.write_data(lease.lease_id, 1, 111.0)
    except Exception:
        rejected_after = True
    _assert(rejected_after, "write after release must be rejected", failures)

    ctrl.on_reset_complete(disk.request_id, 112.0)
    _assert(disk.state == DiskState.READY, "reset completion returns disk to READY", failures)
    lease2 = ctrl.arrive_job("job-write-2", 120.0, 50.0)
    _assert(lease2 is not None and lease2.disk_id == disk.disk_id,
            "reset disk must be reused by the next job with same identity", failures)
    _assert(len(ctrl.audit) == 2, "two claims expected", failures)
    return CheckResult("write-gate-ordering", not failures,
                       "; ".join(failures) or "writes gated strictly after active claim; reset reuse OK",
                       evidence={"claims": len(ctrl.audit), "write_bytes": disk.write_bytes})


# ---------------------------------------------------------------- check 2
def check_late_creation_receipt() -> CheckResult:
    """Clone call times out at the client but the cloud op completes later;
    the late receipt is applied exactly once and no duplicate disk is born."""
    failures: list[str] = []
    ledger_path = _tmp_ledger()
    cfg = PoolConfig(target_idle=1, batch_size=1, client_timeout=3.0,
                     clone_delay_range=(2.0, 4.0), delete_delay_range=(1.0, 2.0),
                     tick_interval=1000.0, reuse_returned=False)
    fault = FaultPlan(clone_delay_range=(2.0, 4.0),
                      clone_delay_by_ordinal={1: 60.0},
                      delete_delay_range=(1.0, 2.0))
    arrivals = [Arrival(at=10.0, job_id="job-late-1", service_seconds=40.0)]
    timeline = [TimelineEvent(at=0.0, kind="publish", snapshot_id="snap-late",
                              generation=1, size_gb=100)]
    spec = Scenario(name="late-receipt", horizon=130.0, seed=21, strategy="staged",
                    config=cfg, quota_gb=1000, arrivals=arrivals, timeline=timeline,
                    fault=fault, ledger_path=ledger_path, workload_writes=True)
    sim = _run(spec)
    ctrl = sim.ctrl
    m = sim.metrics
    slow = next(d for d in ctrl.disks.values() if d.request_id.startswith("req-"))
    _assert(m["clone_call_timeouts"] >= 1, "expected a clone call timeout", failures)
    _assert(m["late_receipts"] >= 1, "expected a late receipt applied", failures)
    _assert(slow.disk_id is not None and slow.state == DiskState.DELETED,
            f"slow disk should be reclaimed after the one job, state={slow.state}", failures)
    # Per-intent identity uniqueness: exactly one cloud disk/op carries the
    # slow intent's client token; the later spare is a separate replenishment.
    token_records = [r for r in sim.backend.list_disks().values()
                     if r.client_token == slow.request_id]
    _assert(len(token_records) == 1 and token_records[0].disk_id == slow.disk_id,
            f"late intent must map to exactly one cloud disk: {token_records}", failures)
    intent_events = [e for e in ctrl.ledger.events
                     if e["kind"] == "clone_requested" and e["disk"]["request_id"] == slow.request_id]
    receipt_events = [e for e in ctrl.ledger.events
                      if e["kind"] == "clone_receipt" and e["request_id"] == slow.request_id]
    _assert(len(intent_events) == 1, "slow intent journaled exactly once", failures)
    _assert(len(receipt_events) == 1 and receipt_events[0].get("late") is True,
            "exactly one late receipt for the slow intent", failures)
    _assert(sim.backend.stats()["clone_ops"] ==
           sum(1 for e in ctrl.ledger.events if e["kind"] == "clone_requested"),
            "cloud clone ops must equal journaled intents (no hidden duplicates)", failures)
    _assert(len(sim.violations) == 0, f"invariant violations: {sim.violations[:3]}", failures)
    _assert(len(ctrl.audit) == 1, "the waiting job must be served once", failures)
    claim = ctrl.audit[0]
    _assert(59.0 <= claim.claimed_at <= 63.0,
            f"claim should happen at late receipt ~60s, got {claim.claimed_at}", failures)
    _assert(claim.wait_seconds >= 48.0, "job wait must reflect the late clone", failures)
    return CheckResult("late-creation-receipt", not failures,
                       "; ".join(failures) or
                       f"timeout@3s, receipt@60s, claim@{claim.claimed_at:.1f}s, "
                       f"single disk {slow.disk_id} for intent {slow.request_id}, no duplicate",
                       evidence={"disk_id": slow.disk_id, "claimed_at": claim.claimed_at,
                                 "wait": claim.wait_seconds,
                                 "timeouts": m["clone_call_timeouts"],
                                 "backend": sim.backend.stats()})


# ---------------------------------------------------------------- check 3
def check_recovery_identity_reconcile() -> CheckResult:
    """Crash mid-flight with a late clone, a slow delete and two active
    leases; restart from the ledger and reconcile by disk identity."""
    failures: list[str] = []
    ledger_path = _tmp_ledger()
    # No periodic ticks: the scripted timeline (publish / callbacks / recover)
    # drives everything so clone ordinals map exactly to the fault script.
    cfg = PoolConfig(target_idle=3, batch_size=2, client_timeout=3.0,
                     clone_delay_range=(3.0, 6.0), delete_delay_range=(2.0, 5.0),
                     reset_delay_range=(2.0, 4.0), tick_interval=100000.0,
                     reuse_returned=False, sla_wait_seconds=120.0)
    fault = FaultPlan(clone_delay_range=(3.0, 6.0),
                      delete_delay_range=(2.0, 5.0),
                      clone_delay_by_ordinal={4: 60.0},
                      delete_delay_by_ordinal={1: 40.0})
    arrivals = [
        Arrival(at=5.0, job_id="job-rec-A", service_seconds=500.0),
        Arrival(at=6.0, job_id="job-rec-B", service_seconds=500.0),
        Arrival(at=25.0, job_id="job-rec-C", service_seconds=200.0),
    ]
    timeline = [
        TimelineEvent(at=0.0, kind="publish", snapshot_id="snap-r1", generation=1, size_gb=100),
        TimelineEvent(at=10.0, kind="publish", snapshot_id="snap-r2", generation=2, size_gb=100),
        TimelineEvent(at=12.0, kind="crash"),
        TimelineEvent(at=20.0, kind="recover"),
    ]
    spec = Scenario(name="recovery-reconcile", horizon=700.0, seed=33, strategy="staged",
                    config=cfg, quota_gb=3000, arrivals=arrivals, timeline=timeline,
                    fault=fault, ledger_path=ledger_path, workload_writes=True)
    sim = _run(spec)
    ctrl = sim.ctrl
    reports = sim.reconcile_reports
    _assert(len(reports) == 1, f"expected 1 reconcile report, got {len(reports)}", failures)
    rep = reports[0] if reports else {}
    _assert(rep.get("active_leases") == 2 and rep.get("leased_disks") == 2,
            f"occupancy at recovery must be 2/2, report={rep}", failures)
    _assert(rep.get("adopted_receipts", 0) >= 2,
            f"missed gen2 receipts should be adopted from cloud truth: {rep}", failures)
    _assert(rep.get("adopted_identities", 0) >= 1,
            f"still-creating clone identity should be attached: {rep}", failures)
    _assert(rep.get("token_matches", 0) >= 3,
            f"all three gen2 intents should match cloud disks by token/id: {rep}", failures)
    _assert(rep.get("quarantined", 0) == 0 and not rep.get("notes"),
            f"no quarantine/notes expected in clean recovery: {rep}", failures)
    _assert(len(sim.violations) == 0, f"invariant violations: {sim.violations[:5]}", failures)

    # Routing audit: claims before the gen2 publish are gen1 (A,B); every
    # claim at/after t=10 must be gen2 from snap-r2.
    for c in sim.audit:
        if c["claimed_at"] >= 10.0:
            _assert(c["generation"] == 2 and c["source_snapshot_id"] == "snap-r2",
                    f"old disk dispatched after publish: {c['job_id']} gen={c['generation']} "
                    f"src={c['source_snapshot_id']} at {c['claimed_at']:.1f}", failures)
    jobs = {c["job_id"]: c for c in sim.audit}
    _assert({"job-rec-A", "job-rec-B", "job-rec-C"} <= set(jobs),
            "all three jobs must be served (occupancy not lost)", failures)
    _assert(jobs["job-rec-A"]["generation"] == 1 and jobs["job-rec-B"]["generation"] == 1,
            "A/B were claimed on gen1 before the upgrade and must keep their disks", failures)
    _assert(jobs["job-rec-C"]["generation"] == 2, "C must be served on gen2 after recovery", failures)

    # The slow-evicted gen1 READY disk (delete ordinal 1, completes t=50) is gone.
    gen1 = [d for d in ctrl.disks.values() if d.generation == 1]
    _assert(all(d.state == DiskState.DELETED for d in gen1),
            f"all gen1 disks must be reclaimed by horizon: "
            f"{[(d.disk_id, d.state.value) for d in gen1]}", failures)
    # The slow gen2 clone is backend ordinal 4 (60s delay from t=10 -> receipt
    # ~70): its late receipt must land and its disk must not be duplicated.
    slow_gen2 = [d for d in ctrl.disks.values()
                 if d.generation == 2 and d.receipt_at is not None and d.receipt_at >= 69.0]
    _assert(len(slow_gen2) >= 1, "the 60s-late gen2 receipt must be applied at ~70s", failures)
    _assert(sim.backend.stats()["clone_ops"] == len([e for e in ctrl.ledger.events
                                                     if e["kind"] == "clone_requested"]),
            "cloud clone ops must match journaled intents (no duplicates)", failures)
    # Ledger file must be parseable and contain the recovery marker.
    on_disk = Ledger(ledger_path)
    _assert(on_disk.count("controller_reconciled") == 1, "ledger must record recovery", failures)
    _assert(len(on_disk.events) >= len(ctrl.ledger.events) - 0,
            "restored controller appends to the same durable ledger", failures)
    return CheckResult(
        "recovery-identity-reconcile", not failures,
        "; ".join(failures) or
        f"crash@12 recover@20; reconcile adopted receipts={rep.get('adopted_receipts')} "
        f"ids={rep.get('adopted_identities')} occupancy={rep.get('active_leases')}; "
        f"jobs served={len(sim.audit)}; gen1 all deleted; invariants clean",
        evidence={"report": rep, "audit_gens": {c["job_id"]: c["generation"] for c in sim.audit},
                  "violations": sim.violations})


# ---------------------------------------------------------------- check 4
def check_snapshot_invalidation() -> CheckResult:
    """A stale clone whose receipt lands after its source snapshot is
    invalidated must be reclaimed and never dispatched."""
    failures: list[str] = []
    cfg = PoolConfig(target_idle=2, batch_size=2, client_timeout=100.0,
                     clone_delay_range=(2.0, 4.0), delete_delay_range=(1.0, 2.0),
                     tick_interval=5.0, reuse_returned=False)
    fault = FaultPlan(clone_delay_range=(2.0, 4.0),
                      clone_delay_by_ordinal={2: 40.0},
                      delete_delay_range=(1.0, 2.0))
    arrivals = [
        Arrival(at=5.0, job_id="job-inv-1", service_seconds=30.0),   # takes fast gen1 disk
        Arrival(at=45.0, job_id="job-inv-2", service_seconds=30.0),  # after stale reclaim
    ]
    timeline = [
        TimelineEvent(at=0.0, kind="publish", snapshot_id="snap-i1", generation=1, size_gb=100),
        TimelineEvent(at=10.0, kind="publish", snapshot_id="snap-i2", generation=2, size_gb=100),
        TimelineEvent(at=20.0, kind="invalidate", snapshot_id="snap-i1"),
    ]
    spec = Scenario(name="invalidation", horizon=120.0, seed=44, strategy="staged",
                    config=cfg, quota_gb=2000, arrivals=arrivals, timeline=timeline,
                    fault=fault)
    sim = _run(spec)
    ctrl = sim.ctrl
    _assert(len(sim.violations) == 0, f"violations: {sim.violations[:5]}", failures)
    # The ordinal-2 gen1 disk was the slow one (delay 40 -> receipt ~40).
    slow_old = [d for d in ctrl.disks.values()
                if d.generation == 1 and d.request_id.endswith(("00002",))]
    # More robust: find gen1 disk whose receipt_late or whose delete reason mentions stale.
    stale_disk = next((d for d in ctrl.disks.values()
                       if d.source_snapshot_id == "snap-i1" and d.reclaim_on_ready), None)
    _assert(stale_disk is not None, "slow old clone must be marked reclaim-on-ready", failures)
    if stale_disk is not None:
        _assert(stale_disk.state == DiskState.DELETED,
                f"invalidated-source disk must be deleted after receipt, state={stale_disk.state}",
                failures)
        _assert(not any(c["disk_id"] == stale_disk.disk_id for c in sim.audit),
                "the invalidated-source disk was dispatched!", failures)
    for c in sim.audit:
        if c["claimed_at"] >= 10.0:
            _assert(c["source_snapshot_id"] == "snap-i2" and c["generation"] == 2,
                    f"post-publish claim used stale source: {c['job_id']}", failures)
    _assert(len(sim.audit) == 2, f"both jobs should be served, got {len(sim.audit)}", failures)
    return CheckResult("snapshot-invalidation", not failures,
                       "; ".join(failures) or
                       "late old receipt reclaimed on arrival; zero stale-source dispatches",
                       evidence={"audit": [(c["job_id"], c["generation"], round(c["claimed_at"], 1))
                                          for c in sim.audit]})


# ---------------------------------------------------------------- check 5
def check_quota_publish_reclaim() -> CheckResult:
    """Quota full at publish: new gen clones wait for stale idle reclamation;
    a leased old disk keeps its quota until the job returns."""
    failures: list[str] = []
    cfg = PoolConfig(target_idle=2, batch_size=2, client_timeout=100.0,
                     clone_delay_range=(1.0, 2.0), delete_delay_range=(1.0, 1.0),
                     tick_interval=2.0, reuse_returned=False)
    # Part A: both old disks idle -> both reclaimed -> gen2 builds after confirms.
    arrivals_a: list[Arrival] = []
    timeline_a = [
        TimelineEvent(at=0.0, kind="publish", snapshot_id="snap-q1", generation=1, size_gb=100),
        TimelineEvent(at=5.0, kind="publish", snapshot_id="snap-q2", generation=2, size_gb=100),
    ]
    spec_a = Scenario(name="quota-idle", horizon=60.0, seed=55, strategy="staged",
                      config=cfg, quota_gb=200, arrivals=arrivals_a, timeline=timeline_a)
    sim_a = _run(spec_a)
    ca = sim_a.ctrl
    _assert(len(sim_a.violations) == 0, f"A violations: {sim_a.violations[:5]}", failures)
    _assert(ca.quota.committed_gb <= 200, "quota overcommit in part A", failures)
    gen2_a = [d for d in ca.disks.values() if d.generation == 2]
    gen1_a = [d for d in ca.disks.values() if d.generation == 1]
    _assert(len(gen2_a) == 2 and all(d.state == DiskState.READY for d in gen2_a),
            f"gen2 should rebuild 2 READY after reclaim: {[(d.state.value) for d in gen2_a]}",
            failures)
    _assert(all(d.state == DiskState.DELETED for d in gen1_a), "gen1 idle disks deleted", failures)
    # Event ordering/linkage: no gen2 clone may be issued before the first
    # gen1 delete confirmation frees quota (the publish-time replenish is
    # rejected by the quota guard and logs quota_blocked instead).
    del_seqs = [e["seq"] for e in ca.ledger.events if e["kind"] == "delete_confirmed"]
    req2_seqs = [e["seq"] for e in ca.ledger.events
                 if e["kind"] == "clone_requested" and e["disk"]["generation"] == 2]
    _assert(del_seqs and req2_seqs and min(req2_seqs) > min(del_seqs),
            f"gen2 clones {req2_seqs} must be issued only after old delete "
            f"confirms {del_seqs}", failures)
    _assert(ca.counters.get("quota_blocked", 0) >= 1,
            "publish-time replenish against full quota must be blocked", failures)

    # Part B: one old disk leased (long job) -> only one idle old disk frees
    # quota; the leased one pins 100GB until release.
    arrivals_b = [Arrival(at=2.0, job_id="job-q-lease", service_seconds=200.0)]
    timeline_b = [
        TimelineEvent(at=0.0, kind="publish", snapshot_id="snap-q1b", generation=1, size_gb=100),
        TimelineEvent(at=5.0, kind="publish", snapshot_id="snap-q2b", generation=2, size_gb=100),
    ]
    spec_b = Scenario(name="quota-leased-pin", horizon=260.0, seed=56, strategy="staged",
                      config=cfg, quota_gb=200, arrivals=arrivals_b, timeline=timeline_b)
    sim_b = _run(spec_b)
    cb = sim_b.ctrl
    _assert(len(sim_b.violations) == 0, f"B violations: {sim_b.violations[:5]}", failures)
    # At t~10 (before the long lease returns at ~202), exactly one gen2 clone
    # could be admitted (100GB freed by the evicted idle disk).
    gen2_early = [d for d in cb.disks.values()
                  if d.generation == 2 and d.created_at <= 12.0]
    _assert(len(gen2_early) == 1,
            f"only 1 gen2 clone should fit while old lease pins quota, got {len(gen2_early)}",
            failures)
    pinned = [d for d in cb.disks.values() if d.generation == 1 and d.job_id == "job-q-lease"]
    _assert(len(pinned) == 1, "the leased old disk must be tracked", failures)
    if pinned:
        # It must survive until the job completes (~202) and then be deleted.
        _assert(pinned[0].delete_confirmed_at is not None and
                pinned[0].delete_confirmed_at >= 200.0,
                f"pinned old disk deleted too early: {pinned[0].delete_confirmed_at}", failures)
        _assert(pinned[0].state == DiskState.DELETED, "pinned disk reclaimed after return", failures)
    gen2_b = [d for d in cb.disks.values() if d.generation == 2]
    _assert(len(gen2_b) == 2 and all(d.state in (DiskState.READY, DiskState.LEASED,
                                                  DiskState.DELETED) for d in gen2_b),
            "second gen2 slot replenished after pinned quota freed", failures)
    claim = next((c for c in sim_b.audit if c["job_id"] == "job-q-lease"), None)
    _assert(claim is not None and claim["generation"] == 1 and claim["claimed_at"] <= 3.0,
            "long job claimed gen1 before upgrade and kept it", failures)
    return CheckResult("quota-publish-reclaim", not failures,
                       "; ".join(failures) or
                       "idle case: gen2 clones ordered after delete confirms; "
                       "leased case: old disk pinned until t~202, quota never overcommitted",
                       evidence={"partA_gen2": len(gen2_a), "partB_gen2_early": len(gen2_early)})


# ---------------------------------------------------------------- check 6
def check_bigbang_gate() -> CheckResult:
    """Big-bang: new-gen clones are blocked while any old-gen disk lives,
    including leased ones; the gate opens only after full clearance."""
    failures: list[str] = []
    cfg = PoolConfig(target_idle=2, batch_size=2, client_timeout=100.0,
                     clone_delay_range=(2.0, 3.0), delete_delay_range=(1.0, 1.0),
                     tick_interval=2.0, reuse_returned=False)
    arrivals = [Arrival(at=2.0, job_id="job-bb-1", service_seconds=120.0)]
    timeline = [
        TimelineEvent(at=0.0, kind="publish", snapshot_id="snap-b1", generation=1, size_gb=100),
        TimelineEvent(at=20.0, kind="publish", snapshot_id="snap-b2", generation=2, size_gb=100),
    ]
    spec = Scenario(name="bigbang-gate", horizon=260.0, seed=66, strategy="bigbang",
                    config=cfg, quota_gb=2000, arrivals=arrivals, timeline=timeline)
    sim = _run(spec)
    ctrl = sim.ctrl
    _assert(len(sim.violations) == 0, f"violations: {sim.violations[:5]}", failures)
    gate_open = ctrl.clear_opened_at
    _assert(gate_open is not None and gate_open >= 122.0,
            f"big-bang gate must open only after the leased old job returns (~122), "
            f"opened={gate_open}", failures)
    gen2 = [d for d in ctrl.disks.values() if d.generation == 2]
    _assert(all(d.created_at >= gate_open - 1e-6 for d in gen2),
            "no gen2 disk may be created before the clear gate opens", failures)
    # A job arriving during the gap waits until the rebuild; the pre-upgrade
    # job keeps its gen1 disk and is served.
    j1 = next((c for c in sim.audit if c["job_id"] == "job-bb-1"), None)
    _assert(j1 is not None and j1["generation"] == 1, "pre-upgrade job on gen1", failures)
    gate_events = [e for e in ctrl.ledger.events if e["kind"] == "clear_gate"]
    _assert(any(e.get("open") is False for e in gate_events) and
            any(e.get("open") is True for e in gate_events),
            "gate close/open events must be journaled", failures)
    return CheckResult("bigbang-clear-gate", not failures,
                       "; ".join(failures) or
                       f"gate closed@20, opened@{gate_open:.1f} after old lease return; "
                       f"gen2 clones all created after gate open",
                       evidence={"gate_open_at": gate_open,
                                 "gen2_created": [round(d.created_at, 1) for d in gen2]})


# ---------------------------------------------------------------- check 7
def check_unknown_cloud_disk_quarantine() -> CheckResult:
    """A cloud disk with no ledger intent (e.g. orphan from an unknown path)
    is quarantined by reconciliation and never enters the dispatch pool."""
    failures: list[str] = []
    cfg = PoolConfig(target_idle=1, client_timeout=100.0,
                     clone_delay_range=(1.0, 1.0), delete_delay_range=(1.0, 1.0))
    ctrl = PoolController(ledger=Ledger(), backend=_backend_fast(), quota=Quota(2000),
                          config=cfg, scheduler=_DropSched(), strategy=StagedStrategy())
    ctrl.publish_snapshot("snap-u1", 0.0, generation=1, size_gb=100)
    # Inject an unknown cloud disk directly into the backend inventory.
    from .cloud import CloudDiskRecord
    ctrl.backend.disks["disk-orphan-9"] = CloudDiskRecord(
        disk_id="disk-orphan-9", client_token="mystery-token", snapshot_id="snap-u1",
        generation=1, size_gb=100, created_at=5.0, state="available", available_at=6.0)
    rep = ctrl.recover(now=10.0)
    _assert(rep.quarantined >= 1, f"unknown disk must be quarantined, report={rep.as_dict()}",
            failures)
    orphan = ctrl._disk_by_id("disk-orphan-9")
    _assert(orphan is not None and orphan.state == DiskState.QUARANTINED,
            "orphan must be QUARANTINED", failures)
    eligible = [d for d in ctrl.disks.values() if ctrl.is_dispatchable(d)]
    _assert(all(d.disk_id != "disk-orphan-9" for d in eligible),
            "quarantined disk must never be dispatchable", failures)
    violations = check_invariants(ctrl, 10.0)
    _assert(not violations, f"invariants: {violations}", failures)
    return CheckResult("unknown-cloud-disk-quarantine", not failures,
                       "; ".join(failures) or "orphan identity quarantined and excluded",
                       evidence={"report": rep.as_dict()})


# ---------------------------------------------------------------- helpers
class _DropSched:
    def schedule_at(self, at: float, kind: str, **data: Any) -> None:
        return None


def _backend_fast():
    return CloudBackend(
        seed=7, fault=FaultPlan(clone_delay_range=(1.0, 1.0),
                                delete_delay_range=(1.0, 1.0),
                                reset_delay_range=(1.0, 1.0)))


def _quota(gb: int):
    return Quota(gb)


CHECKS: list[Callable[[], CheckResult]] = [
    check_write_gate_ordering,
    check_late_creation_receipt,
    check_recovery_identity_reconcile,
    check_snapshot_invalidation,
    check_quota_publish_reclaim,
    check_bigbang_gate,
    check_unknown_cloud_disk_quarantine,
]


def run_all_checks(verbose: bool = True) -> list[CheckResult]:
    results: list[CheckResult] = []
    for fn in CHECKS:
        t0 = time.time()
        try:
            r = fn()
        except Exception as exc:  # a crashed check is a failed check
            r = CheckResult(name=fn.__name__, ok=False,
                           detail=f"EXCEPTION {type(exc).__name__}: {exc}\n"
                                  f"{traceback.format_exc(limit=3)}")
        r.elapsed = time.time() - t0
        results.append(r)
        if verbose:
            mark = "PASS" if r.ok else "FAIL"
            print(f"[{mark}] {r.name} ({r.elapsed:.2f}s)")
            print(f"       {r.detail}")
    passed = sum(1 for r in results if r.ok)
    if verbose:
        print(f"\n{passed}/{len(results)} verification checks passed")
    return results


def main() -> int:
    results = run_all_checks()
    return 0 if all(r.ok for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
