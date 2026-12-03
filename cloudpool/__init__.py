"""Cloud disk clone pool — auto-replenishing clone pool controller.

A batch of clone disks is created from one read-only snapshot. A disk is only
writable after a job claims it. New snapshot generations evict idle old disks
while leased old disks are pinned until returned. External clone/delete calls
may time out at the caller but keep executing server-side; after a controller
crash the durable ledger is reconciled against cloud disk identities.

Pure standard library, deterministic discrete-event simulation included.
"""

from .model import (
    DiskState,
    LeaseState,
    SnapshotState,
    Snapshot,
    Disk,
    Lease,
    JobWait,
    ClaimRecord,
    ScheduledEvent,
    EV_CLONE_RETURN,
    EV_CLONE_TIMEOUT,
    EV_CLONE_LATE,
    EV_DELETE_RETURN,
    EV_DELETE_TIMEOUT,
    EV_DELETE_LATE,
    EV_RESET_COMPLETE,
    EV_JOB_COMPLETE,
    EV_TICK,
)
from .ledger import Ledger
from .quota import Quota
from .cloud import CloudBackend, CloudDiskRecord, FaultPlan
from .controller import PoolController, PoolConfig, ReconcileReport
from .strategies import StagedStrategy, BigBangStrategy, build_strategy
from .sim import Simulation, Scenario, Arrival, TimelineEvent, RunResult, generate_arrivals, standard_timeline, run_scenario

__version__ = "1.0.0"

__all__ = [
    "DiskState",
    "LeaseState",
    "SnapshotState",
    "Snapshot",
    "Disk",
    "Lease",
    "JobWait",
    "ClaimRecord",
    "ScheduledEvent",
    "Ledger",
    "Quota",
    "CloudBackend",
    "CloudDiskRecord",
    "FaultPlan",
    "PoolController",
    "PoolConfig",
    "ReconcileReport",
    "StagedStrategy",
    "BigBangStrategy",
    "build_strategy",
    "Simulation",
    "Scenario",
    "Arrival",
    "TimelineEvent",
    "RunResult",
    "generate_arrivals",
    "standard_timeline",
    "run_scenario",
]
