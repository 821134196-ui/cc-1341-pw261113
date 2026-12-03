"""Snapshot-rollover strategies.

Two ways to move the fleet from generation G to G+1 after a new snapshot is
published. Both obey the same hard rules (idle old disks are evictable;
leased old disks are pinned until returned; only the current active snapshot
may feed new claims). They differ in *when new-generation capacity is built*:

* :class:`StagedStrategy` — start building the new generation immediately and
  evict idle old disks in parallel. Old leased disks drain in the background.
  Low job wait, higher overlap cost.
* :class:`BigBangStrategy` — clear the old pool first: evict every idle old
  disk, pin leased ones, and block all new-generation clones until the last
  old-generation disk is gone. Lower overlap cost, a switchover gap with
  queued jobs.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .controller import PoolController


class RolloverStrategy:
    name = "base"
    label = "base"

    def on_publish(self, ctrl: "PoolController", now: float, old_snapshot_id: str | None) -> None:
        raise NotImplementedError

    def allow_new_generation_clones(self, ctrl: "PoolController", now: float) -> bool:
        return True


class StagedStrategy(RolloverStrategy):
    """分段换代: new gen warms up while old gen drains."""

    name = "staged"
    label = "分段换代"

    def on_publish(self, ctrl: "PoolController", now: float, old_snapshot_id: str | None) -> None:
        ctrl.clear_gate = False
        ctrl.reclaim_stale(now, reason="publish:evict-idle-old")
        ctrl.replenish(now, reason="publish:warm-new-gen")


class BigBangStrategy(RolloverStrategy):
    """一次清池: drain/delete the entire old generation before rebuilding."""

    name = "bigbang"
    label = "一次清池"

    def on_publish(self, ctrl: "PoolController", now: float, old_snapshot_id: str | None) -> None:
        ctrl.clear_gate = True
        ctrl.clear_generation = ctrl.current_generation()
        ctrl.clear_opened_at = None
        ctrl.reclaim_stale(now, reason="publish:clear-idle-old")
        ctrl._log("clear_gate", now, open=False, generation=ctrl.clear_generation)
        # If there is no older generation at all (e.g. first bootstrap publish),
        # the gate opens immediately and the normal warm-up replenish runs.
        ctrl._maybe_open_clear_gate(now)

    def allow_new_generation_clones(self, ctrl: "PoolController", now: float) -> bool:
        return not ctrl.clear_gate


def build_strategy(name: str) -> RolloverStrategy:
    key = (name or "staged").lower()
    if key in ("staged", "staged_generational", "segmented", "分段换代"):
        return StagedStrategy()
    if key in ("bigbang", "big_bang", "clear", "once", "一次清池", "清池"):
        return BigBangStrategy()
    raise ValueError(f"unknown strategy: {name!r}")
