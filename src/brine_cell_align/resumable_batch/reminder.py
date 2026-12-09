"""System-adjudicated membrane replacement reminder scheduling.

The adjudicator decides *when* a replacement reminder is dispatched, balancing two
operator concerns: waiting for the full backfilled window risks missing the next
maintenance shift, while dispatching on a single noisy sample causes false alarms.

Rules (deterministic, recomputed after every backfilled part):
- A single extreme (hard-escape) pinhole excursion dispatches immediately so a
  damaged membrane never waits for the window to close.
- Ordinary critical-level excursions require ``critical_confirm_parts`` independent
  part confirmations before dispatch (noise suppression).
- WATCH-level evidence is held PENDING until the session is sealed, when the final
  gate adjudicates it (avoids premature early warnings).
- Legitimate high-current-density long-tail samples (small voltage drift) only bump
  a tail counter and never raise the reminder level.
"""

from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from brine_cell_align.chlor_policy_wal.contracts import PolicySnapshot
from brine_cell_align.electrolyzer_feed.contracts import BrineCellReading

from .contracts import (
    REMINDER_LEVEL_CRITICAL,
    REMINDER_LEVEL_NONE,
    REMINDER_LEVEL_WATCH,
    max_level,
)

NOMINAL_VOLTAGE_V = Decimal("2.38")
VOLTAGE_SLOPE = Decimal("0.17")
HIGH_LOAD_CURRENT_KA = 6.5
HIGH_LOAD_DRIFT_TOLERANCE_MV = 25.0


@dataclass(slots=True)
class CellEvidence:
    """Mutable per-cell evidence accumulated across backfilled parts."""

    bank_id: str
    cell_slot: int
    level: str = REMINDER_LEVEL_NONE
    max_abs_drift_mv: float = 0.0
    evidence_count: int = 0
    parts: set[int] = None  # type: ignore[assignment]
    critical_parts: set[int] = None  # type: ignore[assignment]
    hard_escape_parts: set[int] = None  # type: ignore[assignment]
    tail_count: int = 0
    latest_event_ms: int = 0
    reason: str = ""

    def __post_init__(self) -> None:
        if self.parts is None:
            self.parts = set()
        if self.critical_parts is None:
            self.critical_parts = set()
        if self.hard_escape_parts is None:
            self.hard_escape_parts = set()


class MembraneReminderAdjudicator:
    """Pure, stateful reminder rule engine fed one part of ACTIVE finite readings at a time."""

    def __init__(
        self,
        policy: PolicySnapshot,
        *,
        quarantine_multiplier: float = 2.4,
        hard_escape_multiplier: float = 3.5,
        critical_confirm_parts: int = 2,
    ) -> None:
        if hard_escape_multiplier <= quarantine_multiplier:
            raise ValueError("hard_escape_multiplier must exceed quarantine_multiplier")
        if critical_confirm_parts < 1:
            raise ValueError("critical_confirm_parts must be >= 1")
        self._watch_mv = float(policy.voltage_drift_mv_limit)
        self._quarantine_mv = self._watch_mv * quarantine_multiplier
        self._hard_escape_mv = self._watch_mv * hard_escape_multiplier
        self._critical_confirm_parts = critical_confirm_parts
        self._cells: dict[tuple[str, int], CellEvidence] = {}

    def observe_part(self, part_seq: int, readings: list[BrineCellReading]) -> None:
        for reading in readings:
            if not reading.is_active_slot:
                continue
            drift_mv = self._voltage_drift_mv(reading)
            if drift_mv is None:
                continue
            key = (reading.bank_id, reading.cell_slot)
            ev = self._cells.get(key)
            if ev is None:
                ev = CellEvidence(bank_id=reading.bank_id, cell_slot=reading.cell_slot)
                self._cells[key] = ev
            ev.parts.add(part_seq)
            ev.evidence_count += 1
            ev.latest_event_ms = max(ev.latest_event_ms, reading.event_ms)
            abs_drift = abs(drift_mv)
            ev.max_abs_drift_mv = max(ev.max_abs_drift_mv, abs_drift)

            if abs_drift >= self._hard_escape_mv:
                ev.level = REMINDER_LEVEL_CRITICAL
                ev.critical_parts.add(part_seq)
                ev.hard_escape_parts.add(part_seq)
                ev.reason = "HARD_PINHOLE_ESCAPE"
            elif abs_drift >= self._quarantine_mv:
                ev.level = max_level(ev.level, REMINDER_LEVEL_CRITICAL)
                ev.critical_parts.add(part_seq)
                if not ev.reason or ev.reason == "WATCH_DRIFT":
                    ev.reason = "PINHOLE_DRIFT_CONFIRMING"
            elif abs_drift >= self._watch_mv:
                # Watch drift never overrides an already-critical cell.
                if ev.level == REMINDER_LEVEL_NONE:
                    ev.level = REMINDER_LEVEL_WATCH
                    ev.reason = "WATCH_DRIFT"
            elif reading.current_density_ka is not None and reading.current_density_ka >= HIGH_LOAD_CURRENT_KA \
                    and abs_drift <= HIGH_LOAD_DRIFT_TOLERANCE_MV:
                # Legitimate high-load long tail: preserve, never escalate.
                ev.tail_count += 1

    def due_for_dispatch(self) -> list[CellEvidence]:
        """Cells whose reminders should be dispatched right now (before sealing)."""
        due: list[CellEvidence] = []
        for key in sorted(self._cells):
            ev = self._cells[key]
            if ev.level != REMINDER_LEVEL_CRITICAL:
                continue
            if ev.hard_escape_parts or len(ev.critical_parts) >= self._critical_confirm_parts:
                due.append(ev)
        return due

    def pending_at_seal(self) -> list[CellEvidence]:
        """Cells still carrying watch/unconfirmed evidence when the window closes."""
        return [self._cells[k] for k in sorted(self._cells) if self._cells[k].level != REMINDER_LEVEL_NONE]

    def all_evidence(self) -> list[CellEvidence]:
        return [self._cells[k] for k in sorted(self._cells)]

    def _voltage_drift_mv(self, reading: BrineCellReading) -> float | None:
        if reading.cell_voltage_v is None or reading.current_density_ka is None:
            return None
        voltage = Decimal(str(reading.cell_voltage_v))
        current = Decimal(str(reading.current_density_ka))
        expected = NOMINAL_VOLTAGE_V + VOLTAGE_SLOPE * current
        return float((voltage - expected) * Decimal("1000"))

    def thresholds(self) -> dict[str, Any]:
        return {
            "watch_mv": round(self._watch_mv, 3),
            "quarantine_mv": round(self._quarantine_mv, 3),
            "hard_escape_mv": round(self._hard_escape_mv, 3),
            "critical_confirm_parts": self._critical_confirm_parts,
            "high_load_current_ka": HIGH_LOAD_CURRENT_KA,
            "high_load_drift_tolerance_mv": HIGH_LOAD_DRIFT_TOLERANCE_MV,
        }
