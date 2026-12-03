"""Deterministic discrete-event simulation harness for the pool controller.

The simulation owns the event heap and the simulated clock. It drives:

* workload arrivals (pre-generated traces so two strategies see identical jobs),
* snapshot publish / invalidate timeline events,
* recurring replenishment ticks,
* cloud call callbacks (timeout vs on-time return vs late receipt),
* job completion and post-claim data writes,
* controller crash / restart-from-ledger with reconciliation.

The cloud backend advances on the wall-clock of the simulation independently
of controller liveness: due operations finalize even while the controller is
crashed, which is exactly what recovery reconciliation reads.
"""

from __future__ import annotations

import heapq
import random
from dataclasses import dataclass, field
from typing import Any, Optional

from .cloud import CloudBackend, FaultPlan
from .controller import PoolController, PoolConfig, check_invariants
from .ledger import Ledger
from .model import (
    EV_CLONE_RETURN,
    EV_CLONE_TIMEOUT,
    EV_CLONE_LATE,
    EV_DELETE_RETURN,
    EV_DELETE_TIMEOUT,
    EV_DELETE_LATE,
    EV_RESET_COMPLETE,
    EV_JOB_COMPLETE,
    EV_TICK,
    ClaimRecord,
)
from .quota import Quota
from .strategies import build_strategy


@dataclass
class Arrival:
    at: float
    job_id: str
    service_seconds: float


@dataclass
class TimelineEvent:
    at: float
    kind: str  # 'publish' | 'invalidate' | 'crash' | 'recover'
    snapshot_id: Optional[str] = None
    generation: Optional[int] = None
    size_gb: Optional[int] = None


@dataclass
class Scenario:
    name: str = "scenario"
    horizon: float = 3000.0
    seed: int = 1
    strategy: str = "staged"
    config: PoolConfig = field(default_factory=PoolConfig)
    quota_gb: int = 1200
    arrivals: list[Arrival] = field(default_factory=list)
    timeline: list[TimelineEvent] = field(default_factory=list)
    fault: Optional[FaultPlan] = None
    ledger_path: Optional[str] = None
    workload_writes: bool = True
    write_bytes: int = 2 * 1024 ** 3
    strict_invariants: bool = True


@dataclass
class RunResult:
    scenario_name: str
    strategy: str
    seed: int
    metrics: dict[str, Any]
    samples: list[dict[str, Any]]
    audit: list[dict[str, Any]]
    violations: list[str]
    reconcile_reports: list[dict[str, Any]]
    backend_stats: dict[str, Any]
    ledger_events: int
    crash_at: Optional[float]
    recover_at: Optional[float]
    ok: bool
    notes: list[str] = field(default_factory=list)


def generate_arrivals(
    seed: int,
    start: float = 30.0,
    end: float = 2400.0,
    interval_mean: float = 60.0,
    service_range: tuple[float, float] = (120.0, 300.0),
    prefix: str = "job",
) -> list[Arrival]:
    """Poisson-ish arrivals (exponential gaps) with uniform service times.

    Generated from a dedicated RNG so the trace is identical across strategies.
    """
    rng = random.Random(seed * 7919 + 17)
    out: list[Arrival] = []
    t = start
    idx = 0
    while t < end:
        t += rng.expovariate(1.0 / interval_mean)
        if t >= end:
            break
        service = rng.uniform(*service_range)
        idx += 1
        out.append(Arrival(at=round(t, 3), job_id=f"{prefix}-{seed:03d}-{idx:04d}",
                           service_seconds=round(service, 3)))
    return out


def standard_timeline(
    publish_at: float = 900.0,
    invalidate_old_at: Optional[float] = 1500.0,
    old_snapshot: str = "snap-v1",
    new_snapshot: str = "snap-v2",
    size_gb: int = 100,
    crash_at: Optional[float] = None,
    recover_at: Optional[float] = None,
) -> list[TimelineEvent]:
    events = [
        TimelineEvent(at=0.0, kind="publish", snapshot_id=old_snapshot,
                      generation=1, size_gb=size_gb),
        TimelineEvent(at=publish_at, kind="publish", snapshot_id=new_snapshot,
                      generation=2, size_gb=size_gb),
    ]
    if invalidate_old_at is not None:
        events.append(TimelineEvent(at=invalidate_old_at, kind="invalidate",
                                     snapshot_id=old_snapshot))
    if crash_at is not None:
        events.append(TimelineEvent(at=crash_at, kind="crash"))
    if recover_at is not None:
        events.append(TimelineEvent(at=recover_at, kind="recover"))
    events.sort(key=lambda e: e.at)
    return events


class Simulation:
    def __init__(self, scenario: Scenario):
        self.sc = scenario
        cfg = scenario.config
        fault = scenario.fault or FaultPlan(
            clone_delay_range=cfg.clone_delay_range,
            delete_delay_range=cfg.delete_delay_range,
            reset_delay_range=cfg.reset_delay_range,
        )
        self.backend = CloudBackend(seed=scenario.seed * 104729 + 3, fault=fault)
        self.ledger = Ledger(scenario.ledger_path)
        self.quota = Quota(scenario.quota_gb)
        self.rng = random.Random(scenario.seed * 31 + 5)
        self.ctrl = PoolController(
            ledger=self.ledger, backend=self.backend, quota=self.quota,
            config=cfg, scheduler=self, rng=self.rng,
            strategy=build_strategy(scenario.strategy),
        )
        self.heap: list[tuple[float, int, str, dict[str, Any]]] = []
        self._seq = 0
        self.now = 0.0
        self.alive = True
        self.crash_at: Optional[float] = None
        self.recover_at: Optional[float] = None
        self.violations: list[str] = []
        self.stashed_ctrl_events: list[tuple[float, str, dict]] = []
        self.pending_arrivals: list[Arrival] = []
        self._write_scheduled: set[str] = set()
        self._write_done: set[str] = set()
        self._scheduled_tick = False

    # ------------------------------------------------------- scheduler API
    def schedule_at(self, at: float, kind: str, **data: Any) -> None:
        self._seq += 1
        heapq.heappush(self.heap, (float(at), self._seq, kind, data))

    def _push_arrivals_and_timeline(self) -> None:
        for a in self.sc.arrivals:
            self.schedule_at(a.at, "arrival", arrival=a)
        for te in self.sc.timeline:
            self.schedule_at(te.at, te.kind, timeline=te)
        self.schedule_at(self.sc.config.tick_interval, EV_TICK)

    # ------------------------------------------------------------- run loop
    def run(self) -> RunResult:
        self._push_arrivals_and_timeline()
        horizon = self.sc.horizon
        while self.heap:
            at, _seq, kind, data = heapq.heappop(self.heap)
            if at > horizon + 1e-9:
                break
            self.now = at
            # Cloud-side time advances for every due operation, even when the
            # controller is down.
            self.backend.finalize_due(at)
            self._dispatch(kind, data)
            self._schedule_post_claim_writes()
            if self.alive:
                self.violations.extend(check_invariants(self.ctrl, at))
        # Final drain: let the backend finalize anything due at horizon.
        self.backend.finalize_due(horizon)
        metrics = self.ctrl.compute_metrics(horizon)
        final_violations = check_invariants(self.ctrl, horizon) if self.alive else ["controller dead at end"]
        self.violations.extend(v for v in final_violations if v not in self.violations)
        if self.sc.strict_invariants:
            # Deduplicate while preserving order.
            seen: set[str] = set()
            uniq = []
            for v in self.violations:
                if v not in seen:
                    seen.add(v)
                    uniq.append(v)
            self.violations = uniq
        return RunResult(
            scenario_name=self.sc.name, strategy=self.sc.strategy, seed=self.sc.seed,
            metrics=metrics, samples=list(self.ctrl.samples),
            audit=[c.to_dict() for c in self.ctrl.audit],
            violations=list(self.violations),
            reconcile_reports=[r.as_dict() for r in self.ctrl.reconcile_reports],
            backend_stats=self.backend.stats(),
            ledger_events=len(self.ledger.events),
            crash_at=self.crash_at, recover_at=self.recover_at,
            ok=not self.violations,
        )

    # ------------------------------------------------------------- dispatch
    def _dispatch(self, kind: str, data: dict[str, Any]) -> None:
        if kind == "arrival":
            a: Arrival = data["arrival"]
            if self.alive:
                self.ctrl.arrive_job(a.job_id, a.at, a.service_seconds)
            else:
                self.pending_arrivals.append(a)
            return

        if kind in ("publish", "invalidate", "crash", "recover"):
            te: TimelineEvent = data["timeline"]
            if kind == "publish":
                if self.alive:
                    self.ctrl.publish_snapshot(
                        te.snapshot_id or "snap", te.at, generation=te.generation,
                        size_gb=te.size_gb)
            elif kind == "invalidate":
                if self.alive:
                    self.ctrl.invalidate_snapshot(te.snapshot_id or "", te.at)
            elif kind == "crash":
                self._crash(te.at)
            elif kind == "recover":
                self._recover(te.at)
            return

        if kind == EV_TICK:
            if self.alive:
                self.ctrl.tick(self.now)
            self.schedule_at(self.now + self.sc.config.tick_interval, EV_TICK)
            return

        if kind == "job_write":
            lease_id = data["lease_id"]
            if self.alive:
                try:
                    self.ctrl.write_data(lease_id, self.sc.write_bytes, self.now)
                    self._write_done.add(lease_id)
                except Exception as exc:  # gate violation is a test failure
                    self.violations.append(f"write gate rejected {lease_id}: {exc}")
            return

        # Controller-directed cloud/job callbacks.
        if not self.alive or self.ctrl is None:
            self.stashed_ctrl_events.append((self.now, kind, data))
            return
        c = self.ctrl
        try:
            if kind == EV_CLONE_RETURN:
                c.on_clone_return(data["request_id"], self.now)
            elif kind == EV_CLONE_TIMEOUT:
                c.on_clone_timeout(data["request_id"], self.now)
            elif kind == EV_CLONE_LATE:
                c.on_clone_late(data["request_id"], self.now)
            elif kind == EV_DELETE_RETURN:
                c.on_delete_return(data["disk_id"], data["request_id"], self.now)
            elif kind == EV_DELETE_TIMEOUT:
                c.on_delete_timeout(data["disk_id"], data["request_id"], self.now)
            elif kind == EV_DELETE_LATE:
                c.on_delete_late(data["disk_id"], data["request_id"], self.now)
            elif kind == EV_RESET_COMPLETE:
                c.on_reset_complete(data["request_id"], self.now)
            elif kind == EV_JOB_COMPLETE:
                c.on_job_complete(data["lease_id"], self.now)
            else:
                self.violations.append(f"unknown event kind {kind}")
        except Exception as exc:  # surface controller bugs as scenario failures
            self.violations.append(f"handler {kind} raised {type(exc).__name__}: {exc}")

    def _schedule_post_claim_writes(self) -> None:
        if not self.sc.workload_writes:
            return
        for rec in self.ctrl.audit if self.alive else []:
            if rec.lease_id in self._write_scheduled:
                continue
            if rec.lease_id in self._write_done:
                continue
            lease = self.ctrl.leases.get(rec.lease_id)
            svc = lease.service_seconds if lease else 60.0
            delay = min(3.0, max(0.5, svc * 0.1))
            self._write_scheduled.add(rec.lease_id)
            self.schedule_at(rec.claimed_at + delay, "job_write",
                            lease_id=rec.lease_id)

    # ------------------------------------------------------- crash/recovery
    def _crash(self, now: float) -> None:
        self.alive = False
        self.crash_at = now
        self.ctrl = None  # type: ignore[assignment]
        # The ledger file (if configured) is durable; the backend keeps running.

    def _recover(self, now: float) -> None:
        self.recover_at = now
        path = self.sc.ledger_path
        if not path:
            raise RuntimeError("crash/recover scenario requires Scenario.ledger_path")
        strategy = build_strategy(self.sc.strategy)
        self.ctrl = PoolController.from_ledger(
            ledger_path=path, backend=self.backend,
            quota_limit_gb=self.sc.quota_gb, config=self.sc.config,
            scheduler=self, rng=random.Random(self.sc.seed * 991 + 7),
            strategy=strategy)
        report = self.ctrl.recover(now)
        self.alive = True
        # Jobs that arrived during the outage are submitted with their original
        # arrival time so their wait includes the outage; dispatch happens now.
        for a in self.pending_arrivals:
            self.ctrl.arrive_job(a.job_id, now, a.service_seconds, arrived_at=a.at)  # type: ignore[call-arg]
        self.pending_arrivals = []
        # Job completions that fired during the outage still represent real
        # completed work; release those leases at their scheduled completion.
        for at, kind, data in list(self.stashed_ctrl_events):
            if kind == EV_JOB_COMPLETE:
                self.ctrl.on_job_complete(data["lease_id"], at)
        self.stashed_ctrl_events = []
        if report.notes:
            self.violations.extend(f"reconcile note: {n}" for n in report.notes)


def run_scenario(scenario: Scenario) -> RunResult:
    return Simulation(scenario).run()
