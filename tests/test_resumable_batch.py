"""Unit tests for resumable multi-part ingestion, idempotent retries, and equivalence."""

import copy
import unittest

from brine_cell_align.coordinator import BrineCellCoordinator
from brine_cell_align.resumable_batch import (
    PartConflictError,
    SessionNotFoundError,
    SessionStateError,
    SessionVoidedError,
)

WINDOW_START = 1_700_000_000_000
WINDOW_END = 1_700_000_005_000


def _reading(rid: str, slot: int, *, state: str = "ACTIVE", ems: int | None = None,
             voltage: float = 3.145, current: float = 4.5, bank: str = "BANK-A") -> dict:
    return {
        "reading_id": rid, "bank_id": bank, "cell_slot": slot,
        "event_ms": ems if ems is not None else WINDOW_START + slot * 10,
        "brine_nacl_gpl": 305.0, "impurity_ppm": 12.0, "current_density_ka": current,
        "cell_voltage_v": voltage, "caustic_pct": 32.0, "dc_kwh_per_ton": 2180.0, "slot_state": state,
    }


def _synthetic_set(coord: BrineCellCoordinator, n: int, seed: int = 55) -> list[dict]:
    readings = coord._bench.generate_synthetic_readings(n, seed=seed)
    return [
        {
            "reading_id": r.reading_id, "bank_id": r.bank_id, "cell_slot": r.cell_slot, "event_ms": r.event_ms,
            "brine_nacl_gpl": r.brine_nacl_gpl, "impurity_ppm": r.impurity_ppm,
            "current_density_ka": r.current_density_ka, "cell_voltage_v": r.cell_voltage_v,
            "caustic_pct": r.caustic_pct, "dc_kwh_per_ton": r.dc_kwh_per_ton,
            "slot_state": r.slot_state, "shard_tag": r.shard_tag, "baseline_offset": r.baseline_offset,
        }
        for r in readings
    ]


class TestResumableEquivalence(unittest.TestCase):
    def setUp(self) -> None:
        self.direct = BrineCellCoordinator(":memory:")
        self.resume = BrineCellCoordinator(":memory:")

    def tearDown(self) -> None:
        self.direct.close()
        self.resume.close()

    def test_chunked_backfill_matches_whole_window_direct(self) -> None:
        data = _synthetic_set(self.direct, 90)
        rev = self.direct.wal.get_snapshot().revision
        direct_report = self.direct.submit_batch(
            batch_id="direct", expected_revision=rev, raw_readings=copy.deepcopy(data),
            window_start_ms=WINDOW_START, window_end_ms=WINDOW_END, batch_size=12, pad_to_batch=True,
        )

        rev_b = self.resume.wal.get_snapshot().revision
        self.resume.open_resumable_session(
            "s", batch_id="chunked", expected_revision=rev_b, window_start_ms=WINDOW_START,
            window_end_ms=WINDOW_END, batch_size=12, pad_to_batch=True, expected_parts=5,
        )
        for seq, start in enumerate(range(0, len(data), 18)):
            self.resume.upload_resumable_part("s", seq, copy.deepcopy(data[start : start + 18]))
        self.resume.seal_resumable_session("s")
        chunked_report = self.resume.commit_resumable_session("s")

        self.assertEqual(chunked_report["weights"], direct_report["weights"])
        self.assertEqual(chunked_report["bias"], direct_report["bias"])
        self.assertEqual(
            chunked_report["metrics"]["reduction_digest"], direct_report["metrics"]["reduction_digest"]
        )
        self.assertEqual(
            chunked_report["metrics"]["active_effective"], direct_report["metrics"]["active_effective"]
        )
        self.assertEqual(chunked_report["session"]["status"], "COMMITTED")

    def test_shuffled_and_split_parts_still_equivalent(self) -> None:
        import random

        data = _synthetic_set(self.direct, 60, seed=71)
        rev = self.direct.wal.get_snapshot().revision
        direct_report = self.direct.submit_batch(
            batch_id="direct2", expected_revision=rev, raw_readings=copy.deepcopy(data),
            window_start_ms=WINDOW_START, window_end_ms=WINDOW_END, batch_size=10,
        )
        shuffled = list(data)
        random.Random(7).shuffle(shuffled)
        self.resume.open_resumable_session(
            "s2", batch_id="chunked2", expected_revision=self.resume.wal.get_snapshot().revision,
            window_start_ms=WINDOW_START, window_end_ms=WINDOW_END, batch_size=10, expected_parts=3,
        )
        for seq, start in enumerate(range(0, len(shuffled), 20)):
            self.resume.upload_resumable_part("s2", seq, copy.deepcopy(shuffled[start : start + 20]))
        report = self.resume.commit_resumable_session("s2")
        self.assertEqual(report["metrics"]["reduction_digest"], direct_report["metrics"]["reduction_digest"])
        self.assertEqual(report["weights"], direct_report["weights"])


class TestResumableDedupAndBoundary(unittest.TestCase):
    def setUp(self) -> None:
        self.coord = BrineCellCoordinator(":memory:")

    def tearDown(self) -> None:
        self.coord.close()

    def _open(self, expected_parts=2) -> None:
        self.coord.open_resumable_session(
            "sx", batch_id="b", expected_revision=self.coord.wal.get_snapshot().revision,
            window_start_ms=WINDOW_START, window_end_ms=WINDOW_END, expected_parts=expected_parts,
        )

    def test_retry_same_part_is_idempotent_and_never_double_counts(self) -> None:
        self._open()
        part = [_reading("r1", 1), _reading("r2", 2)]
        first = self.coord.upload_resumable_part("sx", 0, copy.deepcopy(part))
        retry = self.coord.upload_resumable_part("sx", 0, copy.deepcopy(part))
        self.assertFalse(first["deduplicated"])
        self.assertTrue(retry["deduplicated"])
        self.assertEqual(retry["session_accepted_total"], 2)
        sess = self.coord.get_resumable_session("sx")
        self.assertEqual(sess["accepted_count"], 2)
        self.assertEqual(sess["received_parts"], 1)

    def test_conflicting_part_digest_raises(self) -> None:
        self._open()
        self.coord.upload_resumable_part("sx", 0, [_reading("r1", 1)])
        with self.assertRaises(PartConflictError):
            self.coord.upload_resumable_part("sx", 0, [_reading("r1", 1, voltage=3.3)])

    def test_cross_part_duplicate_reading_deduplicated(self) -> None:
        self._open()
        shared = _reading("dup", 5)
        self.coord.upload_resumable_part("sx", 0, [shared, _reading("a", 6)])
        result = self.coord.upload_resumable_part("sx", 1, [copy.deepcopy(shared), _reading("c", 7)])
        self.assertEqual(result["duplicate_count"], 1)
        self.assertEqual(result["accepted_count"], 1)
        self.assertEqual(self.coord.get_resumable_session("sx")["accepted_count"], 3)

    def test_bypass_and_out_of_window_readings_never_enter_model(self) -> None:
        self._open()
        result = self.coord.upload_resumable_part(
            "sx", 0,
            [
                _reading("active", 1),
                _reading("bypass", 2, state="BYPASS"),
                _reading("standby", 3, state="STANDBY"),
                _reading("future", 4, ems=WINDOW_END + 100),
                _reading("expired", 5, ems=WINDOW_START - 99999),
            ],
        )
        self.assertEqual(result["accepted_count"], 1)
        reasons = {r["reason"] for r in self.coord.list_resumable_rejections("sx")}
        self.assertIn("INACTIVE_SLOT_EXCLUDED", reasons)
        self.assertIn("FUTURE_WINDOW_LEAK", reasons)
        self.assertIn("EXPIRED_LATE_SAMPLE", reasons)
        accepted = self.coord.resumable.load_accepted_readings("sx")
        self.assertEqual([r.reading_id for r in accepted], ["active"])

    def test_seal_requires_all_expected_parts(self) -> None:
        self._open(expected_parts=3)
        self.coord.upload_resumable_part("sx", 0, [_reading("r1", 1)])
        with self.assertRaises(SessionStateError):
            self.coord.seal_resumable_session("sx")

    def test_unknown_session_raises_not_found(self) -> None:
        with self.assertRaises(SessionNotFoundError):
            self.coord.upload_resumable_part("missing", 0, [])


class TestResumableRollbackVoid(unittest.TestCase):
    def setUp(self) -> None:
        self.coord = BrineCellCoordinator(":memory:")

    def tearDown(self) -> None:
        self.coord.close()

    def test_policy_rollback_voids_open_session_and_blocks_upload(self) -> None:
        self.coord.open_resumable_session(
            "sv", batch_id="open", expected_revision=self.coord.wal.get_snapshot().revision,
            window_start_ms=WINDOW_START, window_end_ms=WINDOW_END, expected_parts=2,
        )
        self.coord.upload_resumable_part("sv", 0, [_reading("r1", 1)])
        v2 = self.coord.register_policy("v2.0", expected_revision=self.coord.wal.get_snapshot().revision)
        self.coord.rollback_policy("v1.0", expected_revision=v2["revision"], reason="spec_rollback")

        sess = self.coord.get_resumable_session("sv")
        self.assertEqual(sess["status"], "VOIDED")
        self.assertIn("ROLLBACK_POLICY", sess["void_reason"])
        with self.assertRaises(SessionVoidedError):
            self.coord.upload_resumable_part("sv", 1, [_reading("r2", 2)])
        with self.assertRaises(SessionVoidedError):
            self.coord.commit_resumable_session("sv")

    def test_committed_session_is_not_voided_by_later_rollback(self) -> None:
        self.coord.open_resumable_session(
            "sc", batch_id="done", expected_revision=self.coord.wal.get_snapshot().revision,
            window_start_ms=WINDOW_START, window_end_ms=WINDOW_END, expected_parts=1,
        )
        self.coord.upload_resumable_part("sc", 0, [_reading("r1", 1), _reading("r2", 2)])
        self.coord.commit_resumable_session("sc")
        cur = self.coord.wal.get_snapshot().revision
        v2 = self.coord.register_policy("v2.0", expected_revision=cur)
        self.coord.rollback_policy("v1.0", expected_revision=v2["revision"])
        self.assertEqual(self.coord.get_resumable_session("sc")["status"], "COMMITTED")


if __name__ == "__main__":
    unittest.main()
