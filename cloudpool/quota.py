"""Capacity quota accounting.

Two pools of GB are tracked so a timed-out / unconfirmed clone cannot hide
capacity from the planner:

* ``used_gb``       — confirmed cloud disks still occupying quota
                       (CLONING-with-receipt, READY, LEASED, RESETTING,
                       DELETING until the delete is confirmed).
* ``reserved_gb``   — clone intents journaled but not yet receipt-confirmed.

Admission rule for a new clone of ``size_gb``::

    used_gb + reserved_gb + size_gb <= limit_gb

A delete confirmation releases ``used_gb``; a clone receipt moves the
reservation into ``used_gb``; a confirmed clone failure releases it.
Replay rebuilds the same numbers from ledger events.
"""

from __future__ import annotations

from dataclasses import dataclass


class QuotaExceeded(RuntimeError):
    pass


@dataclass
class Quota:
    limit_gb: int
    used_gb: int = 0
    reserved_gb: int = 0

    @property
    def committed_gb(self) -> int:
        return self.used_gb + self.reserved_gb

    @property
    def free_gb(self) -> int:
        return self.limit_gb - self.committed_gb

    def can_reserve(self, size_gb: int) -> bool:
        return self.committed_gb + size_gb <= self.limit_gb

    def reserve(self, size_gb: int) -> None:
        if not self.can_reserve(size_gb):
            raise QuotaExceeded(
                f"quota {self.limit_gb}GB exhausted: committed={self.committed_gb} "
                f"want={size_gb} (used={self.used_gb}, reserved={self.reserved_gb})"
            )
        self.reserved_gb += size_gb

    def confirm(self, size_gb: int) -> None:
        """A clone receipt arrived: reservation becomes occupied."""
        self.reserved_gb -= size_gb
        self.used_gb += size_gb
        if self.reserved_gb < 0:
            raise RuntimeError("quota reservation went negative on confirm")

    def release_reservation(self, size_gb: int) -> None:
        self.reserved_gb -= size_gb
        if self.reserved_gb < 0:
            raise RuntimeError("quota reservation went negative on release")

    def release_used(self, size_gb: int) -> None:
        self.used_gb -= size_gb
        if self.used_gb < 0:
            raise RuntimeError("quota used went negative on release")

    def as_dict(self) -> dict:
        return {
            "limit_gb": self.limit_gb,
            "used_gb": self.used_gb,
            "reserved_gb": self.reserved_gb,
            "committed_gb": self.committed_gb,
            "free_gb": self.free_gb,
        }
