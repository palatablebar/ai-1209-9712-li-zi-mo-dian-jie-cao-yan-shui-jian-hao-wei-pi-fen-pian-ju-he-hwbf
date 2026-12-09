"""HTTP dispatch integration tests for resumable sessions and reminder endpoints."""

import json
import unittest

from brine_cell_align.coordinator import BrineCellCoordinator
from brine_cell_align.http_api import dispatch_request

WINDOW_START = 1_700_000_000_000
WINDOW_END = 1_700_000_005_000


def _reading(rid: str, slot: int, **kw) -> dict:
    base = {
        "reading_id": rid, "bank_id": "BANK-A", "cell_slot": slot, "event_ms": WINDOW_START + slot * 10,
        "brine_nacl_gpl": 305.0, "impurity_ppm": 12.0, "current_density_ka": 4.5, "cell_voltage_v": 3.145,
        "caustic_pct": 32.0, "dc_kwh_per_ton": 2180.0, "slot_state": "ACTIVE",
    }
    base.update(kw)
    return base


def _post(coord, path, payload):
    return dispatch_request(coord, "POST", path, json.dumps(payload).encode("utf-8"))


class TestResumableHttpApi(unittest.TestCase):
    def setUp(self) -> None:
        self.coord = BrineCellCoordinator(":memory:")
        self.rev = self.coord.wal.get_snapshot().revision

    def tearDown(self) -> None:
        self.coord.close()

    def test_full_resumable_lifecycle_over_http(self) -> None:
        st, body = _post(
            self.coord, "/api/v1/chlor/sessions",
            {"session_id": "s1", "batch_id": "b1", "expected_revision": self.rev,
             "window_start_ms": WINDOW_START, "window_end_ms": WINDOW_END, "expected_parts": 2},
        )
        self.assertEqual(st, 200)
        self.assertEqual(body["status"], "OPEN")

        st, p0 = _post(
            self.coord, "/api/v1/chlor/sessions/parts",
            {"session_id": "s1", "part_seq": 0, "readings": [_reading("r1", 1), _reading("r2", 2)]},
        )
        self.assertEqual(st, 200)
        self.assertEqual(p0["accepted_count"], 2)

        # Idempotent part replay.
        st, p0_retry = _post(
            self.coord, "/api/v1/chlor/sessions/parts",
            {"session_id": "s1", "part_seq": 0, "readings": [_reading("r1", 1), _reading("r2", 2)]},
        )
        self.assertEqual(st, 200)
        self.assertTrue(p0_retry["deduplicated"])
        self.assertEqual(p0_retry["session_accepted_total"], 2)

        # Conflicting part digest -> 409.
        st, conflict = _post(
            self.coord, "/api/v1/chlor/sessions/parts",
            {"session_id": "s1", "part_seq": 0, "readings": [_reading("r1", 1, cell_voltage_v=3.3)]},
        )
        self.assertEqual(st, 409)
        self.assertEqual(conflict["code"], "PART_DIGEST_CONFLICT")

        st, _ = _post(
            self.coord, "/api/v1/chlor/sessions/parts",
            {"session_id": "s1", "part_seq": 1, "readings": [_reading("r3", 3, slot_state="BYPASS")]},
        )
        self.assertEqual(st, 200)

        st, sealed = _post(self.coord, "/api/v1/chlor/sessions/seal", {"session_id": "s1"})
        self.assertEqual(st, 200)
        self.assertEqual(sealed["status"], "SEALED")

        st, committed = _post(self.coord, "/api/v1/chlor/sessions/commit", {"session_id": "s1"})
        self.assertEqual(st, 200)
        self.assertEqual(committed["session"]["status"], "COMMITTED")
        # BYPASS reading never entered the model.
        self.assertEqual(committed["metrics"]["admitted"], 2)

        st, reminders = dispatch_request(self.coord, "GET", "/api/v1/chlor/reminders?session_id=s1")
        self.assertEqual(st, 200)
        self.assertIsInstance(reminders["reminders"], list)

    def test_unknown_session_returns_404(self) -> None:
        st, body = _post(
            self.coord, "/api/v1/chlor/sessions/parts",
            {"session_id": "nope", "part_seq": 0, "readings": []},
        )
        self.assertEqual(st, 404)
        self.assertEqual(body["code"], "SESSION_NOT_FOUND")

    def test_rollback_voids_session_then_part_upload_returns_423(self) -> None:
        _post(
            self.coord, "/api/v1/chlor/sessions",
            {"session_id": "s2", "batch_id": "b2", "expected_revision": self.rev,
             "window_start_ms": WINDOW_START, "window_end_ms": WINDOW_END, "expected_parts": 2},
        )
        _post(self.coord, "/api/v1/chlor/sessions/parts",
              {"session_id": "s2", "part_seq": 0, "readings": [_reading("r1", 1)]})
        v2 = self.coord.register_policy("v2.0", expected_revision=self.rev)
        st_rb, _ = _post(
            self.coord, "/api/v1/chlor/policies/rollback",
            {"target_version": "v1.0", "expected_revision": v2["revision"]},
        )
        self.assertEqual(st_rb, 200)
        st, body = _post(
            self.coord, "/api/v1/chlor/sessions/parts",
            {"session_id": "s2", "part_seq": 1, "readings": [_reading("r2", 2)]},
        )
        self.assertEqual(st, 423)
        self.assertEqual(body["code"], "SESSION_VOIDED")

    def test_new_routes_are_registered(self) -> None:
        st, body = dispatch_request(self.coord, "GET", "/routes")
        paths = {r["path"] for r in body["routes"]}
        for path in (
            "/api/v1/chlor/sessions",
            "/api/v1/chlor/sessions/parts",
            "/api/v1/chlor/sessions/seal",
            "/api/v1/chlor/sessions/commit",
            "/api/v1/chlor/reminders",
        ):
            self.assertIn(path, paths)


if __name__ == "__main__":
    unittest.main()
