"""Unit + scenario tests for the cloud disk clone pool.

Run with:  python -m unittest discover -s tests -v
or:        python run_all.py
"""

from __future__ import annotations

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from cloudpool.cloud import CloudBackend, FaultPlan
from cloudpool.controller import (
    PoolConfig,
    PoolController,
    check_invariants,
)
from cloudpool.ledger import Ledger
from cloudpool.model import DiskState, SnapshotState, WriteBeforeClaimError
from cloudpool.quota import Quota, QuotaExceeded
from cloudpool.sim import Arrival, Scenario, Simulation, TimelineEvent
from cloudpool.strategies import BigBangStrategy, StagedStrategy, build_strategy
from cloudpool.verify import run_all_checks


class VerificationScenarios(unittest.TestCase):
    """Every fault-injection check in cloudpool.verify must pass."""

    def test_all_verification_checks(self):
        results = run_all_checks(verbose=False)
        failed = [r for r in results if not r.ok]
        for r in results:
            print(f"  [{'PASS' if r.ok else 'FAIL'}] {r.name}: {r.detail}")
        self.assertEqual(len(results), 7)
        self.assertEqual(failed, [], msg="\n".join(f"{r.name}: {r.detail}" for r in failed))


class QuotaTests(unittest.TestCase):
    def test_admission_and_lifecycle(self):
        q = Quota(limit_gb=200)
        q.reserve(100)
        q.reserve(100)
        self.assertEqual(q.committed_gb, 200)
        self.assertFalse(q.can_reserve(100))
        with self.assertRaises(QuotaExceeded):
            q.reserve(100)
        q.confirm(100)  # receipt: one reservation -> used
        self.assertEqual((q.used_gb, q.reserved_gb), (100, 100))
        q.release_used(100)  # delete confirmed
        self.assertEqual((q.used_gb, q.reserved_gb), (0, 100))
        q.release_reservation(100)  # failed clone
        self.assertEqual(q.committed_gb, 0)

    def test_replay_rebuilds_quota(self):
        d = tempfile.mkdtemp()
        path = os.path.join(d, "ledger.jsonl")
        ledger = Ledger(path)
        backend = CloudBackend(seed=1, fault=FaultPlan(clone_delay_range=(1, 1)))
        cfg = PoolConfig(target_idle=1, batch_size=1, client_timeout=100,
                         clone_delay_range=(1, 1))
        ctrl = PoolController(ledger, backend, Quota(500), cfg,
                              scheduler=_Drop(), strategy=StagedStrategy())
        ctrl.publish_snapshot("s1", 0.0, generation=1, size_gb=100)
        disk = next(iter(ctrl.disks.values()))
        op = backend.get_clone_op(disk.request_id)
        backend.finish_clone(disk.request_id, op.completes_at)
        ctrl.on_clone_return(disk.request_id, op.completes_at)
        self.assertEqual(ctrl.quota.used_gb, 100)

        restored = PoolController.from_ledger(
            path, backend, 500, cfg, scheduler=_Drop(),
            strategy=StagedStrategy())
        self.assertEqual(restored.quota.used_gb, 100)
        self.assertEqual(len(restored.disks), 1)
        self.assertEqual(next(iter(restored.disks.values())).state, DiskState.READY)


class IdentityAndRoutingTests(unittest.TestCase):
    def _ctrl(self, **cfg_kw):
        cfg = PoolConfig(target_idle=2, batch_size=2, client_timeout=100,
                         clone_delay_range=(1, 1), **cfg_kw)
        backend = CloudBackend(seed=3, fault=FaultPlan(clone_delay_range=(1, 1),
                                                       delete_delay_range=(1, 1)))
        ctrl = PoolController(Ledger(), backend, Quota(2000), cfg,
                              scheduler=_Drop(), strategy=StagedStrategy())
        return ctrl, backend

    def test_clone_token_is_idempotent(self):
        ctrl, backend = self._ctrl()
        ctrl.publish_snapshot("s1", 0.0, generation=1, size_gb=100)
        req = next(iter(ctrl.disks))
        op1 = backend.begin_clone(token=req, snapshot_id="s1", generation=1,
                                  size_gb=100, now=0)
        op2 = backend.begin_clone(token=req, snapshot_id="s1", generation=1,
                                  size_gb=100, now=0)
        self.assertIs(op1, op2)
        self.assertEqual(len(backend.disks), 2)  # the batch of 2 clones

    def test_dispatch_predicate(self):
        ctrl, _ = self._ctrl()
        ctrl.publish_snapshot("s1", 0.0, generation=1, size_gb=100)
        ctrl.publish_snapshot("s2", 10.0, generation=2, size_gb=100)
        old_ready = next(d for d in ctrl.disks.values() if d.generation == 1)
        new = [d for d in ctrl.disks.values() if d.generation == 2]
        # Drive all receipts so states are READY.
        for d in list(ctrl.disks.values()):
            op = ctrl.backend.get_clone_op(d.request_id)
            if op and op.status == "running":
                ctrl.backend.finish_clone(d.request_id, op.completes_at)
                ctrl._apply_clone_receipt(d, op.disk_id, op.completes_at, late=False)
        # After publish+reclaim the gen1 READY disk was deleted; the predicate
        # must reject any non-current provenance regardless of state.
        old_ready.state = DiskState.READY  # simulate a stale READY surviving
        self.assertFalse(ctrl.is_dispatchable(old_ready))
        for d in new:
            if d.state == DiskState.READY:
                self.assertTrue(ctrl.is_dispatchable(d))
        # Invalidated current source is also rejected.
        ctrl.invalidate_snapshot("s2", 20.0)
        for d in new:
            self.assertFalse(ctrl.is_dispatchable(d))

    def test_write_gate_raises_before_claim(self):
        ctrl, backend = self._ctrl()
        ctrl.publish_snapshot("s1", 0.0, generation=1, size_gb=100)
        disk = next(iter(ctrl.disks.values()))
        op = backend.get_clone_op(disk.request_id)
        backend.finish_clone(disk.request_id, op.completes_at)
        ctrl.on_clone_return(disk.request_id, op.completes_at)
        with self.assertRaises(WriteBeforeClaimError):
            ctrl.write_data("lease-x", 10, 1.0)
        lease = ctrl.arrive_job("j1", 5.0, 100)
        self.assertIsNotNone(lease)
        self.assertTrue(ctrl.write_data(lease.lease_id, 1024, 5.1))
        ctrl.release_lease(lease.lease_id, 6.0)  # reuse default -> resetting
        with self.assertRaises(WriteBeforeClaimError):
            ctrl.write_data(lease.lease_id, 10, 6.1)

    def test_strategy_factory(self):
        self.assertIsInstance(build_strategy("staged"), StagedStrategy)
        self.assertIsInstance(build_strategy("bigbang"), BigBangStrategy)
        self.assertIsInstance(build_strategy("分段换代"), StagedStrategy)
        with self.assertRaises(ValueError):
            build_strategy("nope")


class EndToEndInvariantTests(unittest.TestCase):
    def test_full_run_has_no_invariant_violations_both_strategies(self):
        for strat in ("staged", "bigbang"):
            with self.subTest(strategy=strat):
                cfg = PoolConfig(target_idle=4, batch_size=2, client_timeout=6,
                                 clone_delay_range=(8, 22), delete_delay_range=(1, 4),
                                 tick_interval=5, reuse_returned=False)
                arrivals = [Arrival(at=30 + i * 47, job_id=f"j-{strat}-{i}",
                                    service_seconds=180 + (i % 5) * 40)
                            for i in range(24)]
                timeline = [
                    TimelineEvent(at=0.0, kind="publish", snapshot_id="s1", generation=1),
                    TimelineEvent(at=900.0, kind="publish", snapshot_id="s2", generation=2),
                ]
                sc = Scenario(name=f"unit-{strat}", horizon=2600, seed=7,
                              strategy=strat, config=cfg, quota_gb=1400,
                              arrivals=arrivals, timeline=timeline)
                sim = Simulation(sc)
                res = sim.run()
                self.assertEqual(res.violations, [], msg=str(res.violations[:5]))
                # Every claim after the gen2 publish uses gen2 provenance.
                for c in res.audit:
                    if c["claimed_at"] >= 900.0:
                        self.assertEqual(c["generation"], 2, msg=c)
                # Quota never overcommitted is part of check_invariants.
                self.assertLessEqual(res.metrics["quota_final"]["committed_gb"], 1400)


class _Drop:
    def schedule_at(self, at, kind, **data):
        return None


if __name__ == "__main__":
    unittest.main(verbosity=2)
