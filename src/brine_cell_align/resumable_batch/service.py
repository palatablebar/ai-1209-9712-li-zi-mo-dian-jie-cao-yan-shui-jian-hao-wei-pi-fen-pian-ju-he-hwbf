"""Resumable multi-part batch ingestion with idempotent retries and system reminders.

A resumable session models a feed-line disconnect: readings of one logical batch
arrive in several parts. Each part is validated against the session's time window and
slot mask, deduplicated by canonical key across the whole session (so retries never
enter the model twice), and persisted. Only when the session is sealed does the
coordinator run the canonical normalization -> reduction -> gradient -> gate pipeline
over the union of accepted readings, producing bit-identical results to a single
whole-window submission.
"""

import hashlib
import json
import sqlite3
import time
from typing import Any, Iterable

from brine_cell_align.chlor_policy_wal.service import ChlorPolicyWalService, RollbackContext
from brine_cell_align.electrolyzer_feed.contracts import (
    INACTIVE_SLOT_STATES,
    VALID_SLOT_STATES,
    BrineCellReading,
)

from .contracts import (
    REMINDER_LEVEL_CRITICAL,
    REMINDER_LEVEL_NONE,
    REMINDER_LEVEL_WATCH,
    REMINDER_STATE_CLEARED,
    REMINDER_STATE_DISPATCHED,
    REMINDER_STATE_PENDING,
    SESSION_COMMITTED,
    SESSION_OPEN,
    SESSION_SEALED,
    SESSION_VOIDED,
    TERMINAL_STATES,
    MembraneReminder,
    PartConflictError,
    PartUploadResult,
    RejectedPartReading,
    ResumableSession,
    SessionNotFoundError,
    SessionStateError,
    SessionVoidedError,
)
from .reminder import MembraneReminderAdjudicator

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS resumable_sessions (
    session_id TEXT PRIMARY KEY, batch_id TEXT NOT NULL, status TEXT NOT NULL,
    policy_version TEXT NOT NULL, policy_revision INTEGER NOT NULL,
    window_start_ms INTEGER NOT NULL, window_end_ms INTEGER NOT NULL, allow_late_ms INTEGER NOT NULL,
    batch_size INTEGER NOT NULL, pad_to_batch INTEGER NOT NULL, expected_parts INTEGER,
    received_parts INTEGER NOT NULL, accepted_count INTEGER NOT NULL, duplicate_count INTEGER NOT NULL,
    rejected_count INTEGER NOT NULL, created_ms INTEGER NOT NULL, updated_ms INTEGER NOT NULL,
    sealed_ms INTEGER, committed_batch_id TEXT, void_reason TEXT
);
CREATE TABLE IF NOT EXISTS resumable_parts (
    session_id TEXT NOT NULL, part_seq INTEGER NOT NULL, part_digest TEXT NOT NULL,
    received_count INTEGER NOT NULL, accepted_count INTEGER NOT NULL, duplicate_count INTEGER NOT NULL,
    rejected_count INTEGER NOT NULL, created_ms INTEGER NOT NULL,
    PRIMARY KEY (session_id, part_seq)
);
CREATE TABLE IF NOT EXISTS resumable_readings (
    session_id TEXT NOT NULL, canonical_key TEXT NOT NULL, part_seq INTEGER NOT NULL,
    reading_json TEXT NOT NULL, created_ms INTEGER NOT NULL,
    PRIMARY KEY (session_id, canonical_key)
);
CREATE TABLE IF NOT EXISTS resumable_rejected (
    id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT NOT NULL, part_seq INTEGER NOT NULL,
    reading_id TEXT NOT NULL, bank_id TEXT NOT NULL, event_ms INTEGER NOT NULL, reason TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS membrane_reminders (
    reminder_uid TEXT PRIMARY KEY, session_id TEXT NOT NULL, bank_id TEXT NOT NULL, cell_slot INTEGER NOT NULL,
    level TEXT NOT NULL, state TEXT NOT NULL, drift_mv REAL NOT NULL, evidence_count INTEGER NOT NULL,
    parts_seen INTEGER NOT NULL, tail_count INTEGER NOT NULL, latest_event_ms INTEGER NOT NULL,
    reason TEXT NOT NULL, created_ms INTEGER NOT NULL, updated_ms INTEGER NOT NULL, dispatched_ms INTEGER
);
"""


def canonical_key_string(reading: BrineCellReading) -> str:
    bank, slot, event_ms, rid = reading.canonical_key
    return f"{bank}|{slot}|{event_ms}|{rid}"


def part_payload_digest(part_seq: int, readings: Iterable[dict[str, Any]]) -> str:
    payload = json.dumps({"part_seq": part_seq, "readings": list(readings)}, sort_keys=True).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()[:24]


class ResumableBatchService:
    """Manages resumable session persistence, part idempotency, and reminder adjudication."""

    def __init__(self, wal: ChlorPolicyWalService) -> None:
        self._wal = wal
        self._conn = wal.connection
        self._conn.executescript(_SCHEMA_SQL)
        self._wal.add_rollback_hook(self._on_rollback)

    # ------------------------------------------------------------------ lifecycle
    def open_session(
        self,
        session_id: str,
        *,
        batch_id: str,
        window_start_ms: int,
        window_end_ms: int,
        batch_size: int = 32,
        pad_to_batch: bool = False,
        expected_parts: int | None = None,
        expected_revision: int,
    ) -> ResumableSession:
        if window_end_ms < window_start_ms:
            raise ValueError("window_end_ms must be >= window_start_ms")
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        if expected_parts is not None and expected_parts <= 0:
            raise ValueError("expected_parts must be positive when provided")
        from brine_cell_align.chlor_policy_wal import OptimisticLockError

        now_ms = int(time.time() * 1000)
        with self._wal.transaction():
            # Re-read inside the write transaction so concurrent rollbacks cannot race the check.
            snap = self._wal.get_snapshot()
            if snap.revision != expected_revision:
                raise OptimisticLockError(
                    f"revision mismatch: expected {expected_revision}, got {snap.revision}"
                )
            existing = self._conn.execute(
                "SELECT session_id FROM resumable_sessions WHERE session_id = ?", (session_id,)
            ).fetchone()
            if existing is not None:
                raise SessionStateError(f"session already exists: {session_id}")
            self._conn.execute(
                "INSERT INTO resumable_sessions VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, 0, 0, ?, ?, NULL, NULL, NULL)",
                (
                    session_id, batch_id, SESSION_OPEN, snap.policy_version, snap.revision,
                    window_start_ms, window_end_ms, snap.allow_late_ms, batch_size, int(bool(pad_to_batch)),
                    expected_parts, now_ms, now_ms,
                ),
            )
        return self.get_session(session_id)

    def upload_part(self, session_id: str, part_seq: int, raw_readings: list[dict[str, Any]]) -> PartUploadResult:
        if part_seq < 0:
            raise ValueError("part_seq must be >= 0")
        if not isinstance(raw_readings, list):
            raise ValueError("readings must be a list")
        digest = part_payload_digest(part_seq, raw_readings)
        now_ms = int(time.time() * 1000)

        with self._wal.transaction():
            session = self._require_session_row(session_id)
            self._assert_open(session)
            self._assert_policy_fresh(session)

            existing = self._conn.execute(
                "SELECT * FROM resumable_parts WHERE session_id = ? AND part_seq = ?", (session_id, part_seq)
            ).fetchone()
            if existing is not None:
                if str(existing["part_digest"]) != digest:
                    raise PartConflictError(
                        f"part {part_seq} replayed with conflicting payload digest"
                    )
                # Idempotent replay: return the stored tally without touching the model.
                dispatched = self._load_reminders(session_id, state=REMINDER_STATE_DISPATCHED)
                pending_n = self._count_reminders(session_id, state=REMINDER_STATE_PENDING)
                return PartUploadResult(
                    session_id, part_seq, True, digest, int(existing["received_count"]),
                    int(existing["accepted_count"]), int(existing["duplicate_count"]),
                    int(existing["rejected_count"]), int(session["accepted_count"]),
                    str(session["status"]), (), tuple(dispatched), pending_n,
                )

            accepted: list[BrineCellReading] = []
            rejected: list[RejectedPartReading] = []
            duplicate_n = 0
            earliest = int(session["window_start_ms"]) - int(session["allow_late_ms"])
            latest = int(session["window_end_ms"])
            known_keys = {
                str(r["canonical_key"])
                for r in self._conn.execute(
                    "SELECT canonical_key FROM resumable_readings WHERE session_id = ?", (session_id,)
                ).fetchall()
            }

            for idx, item in enumerate(raw_readings):
                if not isinstance(item, dict):
                    rejected.append(RejectedPartReading(f"row-{idx}", "UNKNOWN", 0, "INVALID_RECORD_TYPE"))
                    continue
                try:
                    reading = BrineCellReading.from_mapping(item)
                except (KeyError, TypeError, ValueError) as exc:
                    rid = str(item.get("reading_id", f"row-{idx}"))
                    bank = str(item.get("bank_id", "UNKNOWN"))
                    ems = int(item["event_ms"]) if str(item.get("event_ms", "0")).lstrip("-").isdigit() else 0
                    rejected.append(RejectedPartReading(rid, bank, ems, f"SCHEMA_ERROR:{exc}"))
                    continue
                if reading.slot_state.upper() not in VALID_SLOT_STATES or reading.cell_slot < 0 or not reading.reading_id.strip():
                    rejected.append(RejectedPartReading(reading.reading_id, reading.bank_id, reading.event_ms, "INVALID_CELL_IDENTITY"))
                    continue
                if reading.slot_state.upper() in INACTIVE_SLOT_STATES:
                    # Bypass / standby / pad slots never enter the model at the ingestion boundary.
                    rejected.append(RejectedPartReading(reading.reading_id, reading.bank_id, reading.event_ms, "INACTIVE_SLOT_EXCLUDED"))
                    continue
                if reading.event_ms > latest:
                    rejected.append(RejectedPartReading(reading.reading_id, reading.bank_id, reading.event_ms, "FUTURE_WINDOW_LEAK"))
                    continue
                if reading.event_ms < earliest:
                    rejected.append(RejectedPartReading(reading.reading_id, reading.bank_id, reading.event_ms, "EXPIRED_LATE_SAMPLE"))
                    continue
                ckey = canonical_key_string(reading)
                if ckey in known_keys:
                    duplicate_n += 1
                    continue
                known_keys.add(ckey)
                accepted.append(reading)

            for reading in accepted:
                self._conn.execute(
                    "INSERT INTO resumable_readings VALUES (?, ?, ?, ?, ?)",
                    (session_id, canonical_key_string(reading), part_seq,
                     json.dumps(self._reading_to_mapping(reading), sort_keys=True), now_ms),
                )
            for rej in rejected:
                self._conn.execute(
                    "INSERT INTO resumable_rejected (session_id, part_seq, reading_id, bank_id, event_ms, reason) VALUES (?, ?, ?, ?, ?, ?)",
                    (session_id, part_seq, rej.reading_id, rej.bank_id, rej.event_ms, rej.reason),
                )

            accepted_n = len(accepted)
            rejected_n = len(rejected)
            self._conn.execute(
                "INSERT INTO resumable_parts VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (session_id, part_seq, digest, len(raw_readings), accepted_n, duplicate_n, rejected_n, now_ms),
            )
            self._conn.execute(
                "UPDATE resumable_sessions SET received_parts = received_parts + 1, "
                "accepted_count = accepted_count + ?, duplicate_count = duplicate_count + ?, "
                "rejected_count = rejected_count + ?, updated_ms = ? WHERE session_id = ?",
                (accepted_n, duplicate_n, rejected_n, now_ms, session_id),
            )

            # Re-adjudicate reminders over the whole accumulated evidence, then persist.
            adjudicator = self._build_adjudicator(session_id)
            dispatched = self._persist_reminders(session_id, adjudicator, now_ms)
            refreshed = self._require_session_row(session_id)
            pending_n = self._count_reminders(session_id, state=REMINDER_STATE_PENDING)
            return PartUploadResult(
                session_id, part_seq, False, digest, len(raw_readings), accepted_n, duplicate_n,
                rejected_n, int(refreshed["accepted_count"]), str(refreshed["status"]),
                tuple(rejected), tuple(dispatched), pending_n,
            )

    def seal_session(self, session_id: str) -> ResumableSession:
        now_ms = int(time.time() * 1000)
        with self._wal.transaction():
            session = self._require_session_row(session_id)
            if str(session["status"]) == SESSION_SEALED:
                return self._to_session(session)
            self._assert_open(session)
            expected = session["expected_parts"]
            if expected is not None and int(session["received_parts"]) < int(expected):
                raise SessionStateError(
                    f"cannot seal: {session['received_parts']}/{expected} parts received"
                )
            self._conn.execute(
                "UPDATE resumable_sessions SET status = ?, sealed_ms = ?, updated_ms = ? WHERE session_id = ?",
                (SESSION_SEALED, now_ms, now_ms, session_id),
            )
        return self.get_session(session_id)

    def mark_committed(self, session_id: str, committed_batch_id: str) -> None:
        now_ms = int(time.time() * 1000)
        with self._wal.transaction():
            session = self._require_session_row(session_id)
            if str(session["status"]) not in (SESSION_SEALED, SESSION_OPEN):
                raise SessionStateError(f"cannot commit session in status {session['status']}")
            self._conn.execute(
                "UPDATE resumable_sessions SET status = ?, committed_batch_id = ?, updated_ms = ? WHERE session_id = ?",
                (SESSION_COMMITTED, committed_batch_id, now_ms, session_id),
            )

    # ------------------------------------------------------------------ reads
    def get_session(self, session_id: str) -> ResumableSession:
        with self._wal.transaction():
            return self._to_session(self._require_session_row(session_id))

    def load_accepted_readings(self, session_id: str) -> list[BrineCellReading]:
        with self._wal.transaction():
            session = self._require_session_row(session_id)
            rows = self._conn.execute(
                "SELECT reading_json FROM resumable_readings WHERE session_id = ? ORDER BY canonical_key",
                (session_id,),
            ).fetchall()
        return [BrineCellReading.from_mapping(json.loads(r["reading_json"])) for r in rows]

    def list_rejected(self, session_id: str) -> list[dict[str, Any]]:
        with self._wal.transaction():
            self._require_session_row(session_id)
            rows = self._conn.execute(
                "SELECT part_seq, reading_id, bank_id, event_ms, reason FROM resumable_rejected "
                "WHERE session_id = ? ORDER BY id", (session_id,)
            ).fetchall()
        return [
            {"part_seq": int(r["part_seq"]), "reading_id": r["reading_id"], "bank_id": r["bank_id"],
             "event_ms": int(r["event_ms"]), "reason": r["reason"]}
            for r in rows
        ]

    def list_reminders(self, session_id: str | None = None, *, state: str | None = None) -> list[MembraneReminder]:
        with self._wal.transaction():
            return self._query_reminders(session_id, state)

    def reconcile_reminders_with_gate(
        self, session_id: str, gate_alerts: list[dict[str, Any]]
    ) -> list[MembraneReminder]:
        """Reconcile reminder rows with the final gate decision at seal/commit time."""
        now_ms = int(time.time() * 1000)
        critical_cells = {
            (a["bank_id"], a["cell_slot"]) for a in gate_alerts if str(a.get("severity")) == "CRITICAL"
        }
        watch_cells = {
            (a["bank_id"], a["cell_slot"]) for a in gate_alerts if str(a.get("severity")) == "WATCH"
        }
        with self._wal.transaction():
            self._require_session_row(session_id)
            rows = self._conn.execute(
                "SELECT * FROM membrane_reminders WHERE session_id = ?", (session_id,)
            ).fetchall()
            for row in rows:
                key = (row["bank_id"], row["cell_slot"])
                if str(row["state"]) == REMINDER_STATE_DISPATCHED:
                    continue
                if key in critical_cells:
                    self._conn.execute(
                        "UPDATE membrane_reminders SET level = ?, state = ?, reason = ?, updated_ms = ?, "
                        "dispatched_ms = COALESCE(dispatched_ms, ?) WHERE reminder_uid = ?",
                        (REMINDER_LEVEL_CRITICAL, REMINDER_STATE_DISPATCHED, "GATE_CONFIRMED_PINHOLE", now_ms, now_ms, row["reminder_uid"]),
                    )
                elif key in watch_cells:
                    self._conn.execute(
                        "UPDATE membrane_reminders SET level = ?, state = ?, reason = ?, updated_ms = ? WHERE reminder_uid = ?",
                        (REMINDER_LEVEL_WATCH, REMINDER_STATE_DISPATCHED, "GATE_WATCH_INSPECT", now_ms, row["reminder_uid"]),
                    )
                else:
                    # This cell has no gate alert at seal: clear pending watch/none evidence as nominal.
                    self._conn.execute(
                        "UPDATE membrane_reminders SET level = ?, state = ?, reason = ?, updated_ms = ? WHERE reminder_uid = ?",
                        (REMINDER_LEVEL_NONE, REMINDER_STATE_CLEARED, "GATE_CLEARED_NOMINAL", now_ms, row["reminder_uid"]),
                    )
            return self._query_reminders(session_id)

    def _query_reminders(self, session_id: str | None, state: str | None = None) -> list[MembraneReminder]:
        clauses, params = [], []
        if session_id is not None:
            clauses.append("session_id = ?")
            params.append(session_id)
        if state is not None:
            clauses.append("state = ?")
            params.append(state)
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        rows = self._conn.execute(
            f"SELECT * FROM membrane_reminders{where} ORDER BY updated_ms DESC, session_id, bank_id, cell_slot",
            tuple(params),
        ).fetchall()
        return [self._to_reminder(r) for r in rows]

    # ------------------------------------------------------------------ rollback
    def _on_rollback(self, ctx: RollbackContext) -> None:
        """Void every open/sealed (not yet committed) session atomically with policy rollback."""
        now_ms = ctx.now_ms
        rows = self._conn.execute(
            "SELECT session_id FROM resumable_sessions WHERE status IN (?, ?)",
            (SESSION_OPEN, SESSION_SEALED),
        ).fetchall()
        for row in rows:
            self._conn.execute(
                "UPDATE resumable_sessions SET status = ?, void_reason = ?, updated_ms = ? WHERE session_id = ?",
                (SESSION_VOIDED, f"{ctx.action}:{ctx.reason}", now_ms, row["session_id"]),
            )
            self._conn.execute(
                "UPDATE membrane_reminders SET state = ?, reason = ?, updated_ms = ? "
                "WHERE session_id = ? AND state = ?",
                (REMINDER_STATE_CLEARED, f"VOIDED:{ctx.action}", now_ms, row["session_id"], REMINDER_STATE_PENDING),
            )

    # ------------------------------------------------------------------ internals
    def _build_adjudicator(self, session_id: str) -> MembraneReminderAdjudicator:
        session = self._require_session_row(session_id)
        snap = self._wal.get_snapshot()
        adjudicator = MembraneReminderAdjudicator(snap)
        part_rows = self._conn.execute(
            "SELECT DISTINCT part_seq FROM resumable_readings WHERE session_id = ? ORDER BY part_seq",
            (session_id,),
        ).fetchall()
        for prow in part_rows:
            part_seq = int(prow["part_seq"])
            readings = [
                BrineCellReading.from_mapping(json.loads(r["reading_json"]))
                for r in self._conn.execute(
                    "SELECT reading_json FROM resumable_readings WHERE session_id = ? AND part_seq = ? ORDER BY canonical_key",
                    (session_id, part_seq),
                ).fetchall()
            ]
            adjudicator.observe_part(part_seq, readings)
        return adjudicator

    def _persist_reminders(
        self, session_id: str, adjudicator: MembraneReminderAdjudicator, now_ms: int
    ) -> list[MembraneReminder]:
        due_keys = {(ev.bank_id, ev.cell_slot) for ev in adjudicator.due_for_dispatch()}
        dispatched: list[MembraneReminder] = []
        for ev in adjudicator.all_evidence():
            uid = f"{session_id}:{ev.bank_id}:{ev.cell_slot}"
            row = self._conn.execute(
                "SELECT * FROM membrane_reminders WHERE reminder_uid = ?", (uid,)
            ).fetchone()
            if row is not None and str(row["state"]) == REMINDER_STATE_DISPATCHED:
                continue  # already dispatched; evidence remains on record
            new_level = ev.level
            new_state = REMINDER_STATE_DISPATCHED if (ev.bank_id, ev.cell_slot) in due_keys else REMINDER_STATE_PENDING
            if row is None:
                self._conn.execute(
                    "INSERT INTO membrane_reminders VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        uid, session_id, ev.bank_id, ev.cell_slot, new_level, new_state,
                        round(ev.max_abs_drift_mv, 3), ev.evidence_count, len(ev.parts), ev.tail_count,
                        ev.latest_event_ms, ev.reason, now_ms, now_ms, now_ms if new_state == REMINDER_STATE_DISPATCHED else None,
                    ),
                )
            else:
                self._conn.execute(
                    "UPDATE membrane_reminders SET level = ?, state = ?, drift_mv = ?, evidence_count = ?, "
                    "parts_seen = ?, tail_count = ?, latest_event_ms = ?, reason = ?, updated_ms = ?, "
                    "dispatched_ms = COALESCE(dispatched_ms, ?) WHERE reminder_uid = ?",
                    (
                        new_level, new_state, round(ev.max_abs_drift_mv, 3), ev.evidence_count, len(ev.parts),
                        ev.tail_count, ev.latest_event_ms, ev.reason, now_ms,
                        now_ms if new_state == REMINDER_STATE_DISPATCHED else None, uid,
                    ),
                )
            if new_state == REMINDER_STATE_DISPATCHED:
                dispatched.append(self._to_reminder(self._require_reminder_row(uid)))
        return dispatched

    def _assert_policy_fresh(self, row: sqlite3.Row) -> None:
        snap = self._wal.get_snapshot()
        frozen, reason = self._wal.is_scope_frozen(str(row["policy_version"]), int(row["policy_revision"]))
        if frozen:
            raise SessionVoidedError(f"session bound to frozen policy scope: {reason}")
        if str(row["policy_version"]) != snap.policy_version or int(row["policy_revision"]) != snap.revision:
            raise SessionVoidedError(
                f"session bound to {row['policy_version']}@{row['policy_revision']}, "
                f"active is {snap.policy_version}@{snap.revision}"
            )

    @staticmethod
    def _assert_open(row: sqlite3.Row) -> None:
        status = str(row["status"])
        if status == SESSION_VOIDED:
            raise SessionVoidedError(f"session voided: {row['void_reason']}")
        if status in TERMINAL_STATES:
            raise SessionStateError(f"session already {status}")
        if status != SESSION_OPEN:
            raise SessionStateError(f"session not open (status={status})")

    def _require_session_row(self, session_id: str) -> sqlite3.Row:
        row = self._conn.execute(
            "SELECT * FROM resumable_sessions WHERE session_id = ?", (session_id,)
        ).fetchone()
        if row is None:
            raise SessionNotFoundError(f"unknown resumable session: {session_id}")
        return row

    def _require_reminder_row(self, uid: str) -> sqlite3.Row:
        row = self._conn.execute(
            "SELECT * FROM membrane_reminders WHERE reminder_uid = ?", (uid,)
        ).fetchone()
        if row is None:
            raise SessionNotFoundError(f"reminder vanished: {uid}")
        return row

    def _load_reminders(self, session_id: str, *, state: str | None = None) -> list[MembraneReminder]:
        sql = "SELECT * FROM membrane_reminders WHERE session_id = ?"
        params: list[Any] = [session_id]
        if state is not None:
            sql += " AND state = ?"
            params.append(state)
        sql += " ORDER BY bank_id, cell_slot"
        return [self._to_reminder(r) for r in self._conn.execute(sql, tuple(params)).fetchall()]

    def _count_reminders(self, session_id: str, *, state: str | None = None) -> int:
        sql = "SELECT COUNT(*) AS n FROM membrane_reminders WHERE session_id = ?"
        params: list[Any] = [session_id]
        if state is not None:
            sql += " AND state = ?"
            params.append(state)
        return int(self._conn.execute(sql, tuple(params)).fetchone()["n"])

    @staticmethod
    def _to_reminder(row: sqlite3.Row) -> MembraneReminder:
        return MembraneReminder(
            reminder_uid=str(row["reminder_uid"]), session_id=str(row["session_id"]),
            bank_id=str(row["bank_id"]), cell_slot=int(row["cell_slot"]), level=str(row["level"]),
            state=str(row["state"]), drift_mv=float(row["drift_mv"]), evidence_count=int(row["evidence_count"]),
            parts_seen=int(row["parts_seen"]), tail_count=int(row["tail_count"]),
            latest_event_ms=int(row["latest_event_ms"]), reason=str(row["reason"]),
            created_ms=int(row["created_ms"]), updated_ms=int(row["updated_ms"]),
            dispatched_ms=None if row["dispatched_ms"] is None else int(row["dispatched_ms"]),
        )

    @staticmethod
    def _to_session(row: sqlite3.Row) -> ResumableSession:
        return ResumableSession(
            session_id=str(row["session_id"]), batch_id=str(row["batch_id"]), status=str(row["status"]),
            policy_version=str(row["policy_version"]), policy_revision=int(row["policy_revision"]),
            window_start_ms=int(row["window_start_ms"]), window_end_ms=int(row["window_end_ms"]),
            allow_late_ms=int(row["allow_late_ms"]), batch_size=int(row["batch_size"]),
            pad_to_batch=bool(row["pad_to_batch"]),
            expected_parts=None if row["expected_parts"] is None else int(row["expected_parts"]),
            received_parts=int(row["received_parts"]), accepted_count=int(row["accepted_count"]),
            duplicate_count=int(row["duplicate_count"]), rejected_count=int(row["rejected_count"]),
            created_ms=int(row["created_ms"]), updated_ms=int(row["updated_ms"]),
            sealed_ms=None if row["sealed_ms"] is None else int(row["sealed_ms"]),
            committed_batch_id=None if row["committed_batch_id"] is None else str(row["committed_batch_id"]),
            void_reason=None if row["void_reason"] is None else str(row["void_reason"]),
        )

    @staticmethod
    def _reading_to_mapping(reading: BrineCellReading) -> dict[str, Any]:
        return {
            "reading_id": reading.reading_id, "bank_id": reading.bank_id, "cell_slot": reading.cell_slot,
            "event_ms": reading.event_ms, "brine_nacl_gpl": reading.brine_nacl_gpl,
            "impurity_ppm": reading.impurity_ppm, "current_density_ka": reading.current_density_ka,
            "cell_voltage_v": reading.cell_voltage_v, "caustic_pct": reading.caustic_pct,
            "dc_kwh_per_ton": reading.dc_kwh_per_ton, "slot_state": reading.slot_state,
            "shard_tag": reading.shard_tag, "baseline_offset": reading.baseline_offset,
        }
