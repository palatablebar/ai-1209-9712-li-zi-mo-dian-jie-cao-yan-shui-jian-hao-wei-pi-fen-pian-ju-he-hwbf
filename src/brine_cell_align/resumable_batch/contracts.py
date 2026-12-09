"""Contracts for resumable, multi-part batch ingestion after feed-line disconnects."""

from dataclasses import dataclass
from typing import Any

from brine_cell_align.chlor_policy_wal.contracts import FrozenPolicyError

# Session lifecycle states.
SESSION_OPEN = "OPEN"
SESSION_SEALED = "SEALED"
SESSION_COMMITTED = "COMMITTED"
SESSION_VOIDED = "VOIDED"
TERMINAL_STATES = frozenset({SESSION_COMMITTED, SESSION_VOIDED})

# Reminder adjudication states.
REMINDER_LEVEL_NONE = "NONE"
REMINDER_LEVEL_WATCH = "WATCH"
REMINDER_LEVEL_CRITICAL = "CRITICAL"
REMINDER_STATE_PENDING = "PENDING"
REMINDER_STATE_DISPATCHED = "DISPATCHED"
REMINDER_STATE_CLEARED = "CLEARED"

_LEVEL_ORDER = {REMINDER_LEVEL_NONE: 0, REMINDER_LEVEL_WATCH: 1, REMINDER_LEVEL_CRITICAL: 2}


class SessionNotFoundError(KeyError):
    """Raised when a resumable session id does not exist."""


class SessionStateError(RuntimeError):
    """Raised when an operation is invalid for the current session lifecycle state."""


class PartConflictError(RuntimeError):
    """Raised when a part sequence is replayed with a different payload digest."""


class SessionVoidedError(FrozenPolicyError):
    """Raised when touching a session voided by policy rollback/retraction (HTTP 423)."""


@dataclass(frozen=True, slots=True)
class ResumableSession:
    """Persistent state of a multi-part batch spanning feed-line disconnects."""

    session_id: str
    batch_id: str
    status: str
    policy_version: str
    policy_revision: int
    window_start_ms: int
    window_end_ms: int
    allow_late_ms: int
    batch_size: int
    pad_to_batch: bool
    expected_parts: int | None
    received_parts: int
    accepted_count: int
    duplicate_count: int
    rejected_count: int
    created_ms: int
    updated_ms: int
    sealed_ms: int | None = None
    committed_batch_id: str | None = None
    void_reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "batch_id": self.batch_id,
            "status": self.status,
            "policy_version": self.policy_version,
            "policy_revision": self.policy_revision,
            "window_start_ms": self.window_start_ms,
            "window_end_ms": self.window_end_ms,
            "allow_late_ms": self.allow_late_ms,
            "batch_size": self.batch_size,
            "pad_to_batch": self.pad_to_batch,
            "expected_parts": self.expected_parts,
            "received_parts": self.received_parts,
            "accepted_count": self.accepted_count,
            "duplicate_count": self.duplicate_count,
            "rejected_count": self.rejected_count,
            "created_ms": self.created_ms,
            "updated_ms": self.updated_ms,
            "sealed_ms": self.sealed_ms,
            "committed_batch_id": self.committed_batch_id,
            "void_reason": self.void_reason,
        }


@dataclass(frozen=True, slots=True)
class RejectedPartReading:
    """A reading rejected at the feed boundary during a part upload."""

    reading_id: str
    bank_id: str
    event_ms: int
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {"reading_id": self.reading_id, "bank_id": self.bank_id, "event_ms": self.event_ms, "reason": self.reason}


@dataclass(frozen=True, slots=True)
class MembraneReminder:
    """System-adjudicated membrane replacement reminder for one cell slot."""

    reminder_uid: str
    session_id: str
    bank_id: str
    cell_slot: int
    level: str
    state: str
    drift_mv: float
    evidence_count: int
    parts_seen: int
    tail_count: int
    latest_event_ms: int
    reason: str
    created_ms: int
    updated_ms: int
    dispatched_ms: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "reminder_uid": self.reminder_uid,
            "session_id": self.session_id,
            "bank_id": self.bank_id,
            "cell_slot": self.cell_slot,
            "level": self.level,
            "state": self.state,
            "drift_mv": self.drift_mv,
            "evidence_count": self.evidence_count,
            "parts_seen": self.parts_seen,
            "tail_count": self.tail_count,
            "latest_event_ms": self.latest_event_ms,
            "reason": self.reason,
            "created_ms": self.created_ms,
            "updated_ms": self.updated_ms,
            "dispatched_ms": self.dispatched_ms,
        }


@dataclass(frozen=True, slots=True)
class PartUploadResult:
    """Result of uploading (or idempotently replaying) one part of a session."""

    session_id: str
    part_seq: int
    deduplicated: bool
    part_digest: str
    received_count: int
    accepted_count: int
    duplicate_count: int
    rejected_count: int
    session_accepted_total: int
    session_status: str
    rejected_readings: tuple[RejectedPartReading, ...] = ()
    dispatched_reminders: tuple[MembraneReminder, ...] = ()
    pending_reminder_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "part_seq": self.part_seq,
            "deduplicated": self.deduplicated,
            "part_digest": self.part_digest,
            "received_count": self.received_count,
            "accepted_count": self.accepted_count,
            "duplicate_count": self.duplicate_count,
            "rejected_count": self.rejected_count,
            "session_accepted_total": self.session_accepted_total,
            "session_status": self.session_status,
            "rejected_readings": [r.to_dict() for r in self.rejected_readings],
            "dispatched_reminders": [r.to_dict() for r in self.dispatched_reminders],
            "pending_reminder_count": self.pending_reminder_count,
        }


def max_level(left: str, right: str) -> str:
    """Returns the more severe of two reminder levels."""
    return left if _LEVEL_ORDER[left] >= _LEVEL_ORDER[right] else right
