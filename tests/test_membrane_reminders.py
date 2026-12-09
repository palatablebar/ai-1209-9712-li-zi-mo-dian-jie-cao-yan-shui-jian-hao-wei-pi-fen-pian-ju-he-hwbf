"""Unit tests for system-adjudicated membrane replacement reminder timing."""

import unittest

from brine_cell_align.chlor_policy_wal import ChlorPolicyWalService
from brine_cell_align.resumable_batch import MembraneReminderAdjudicator
from brine_cell_align.electrolyzer_feed import BrineCellReading

WINDOW_START = 1_700_000_000_000


def _reading(rid: str, slot: int, *, voltage: float, current: float = 4.5) -> BrineCellReading:
    return BrineCellReading(
        reading_id=rid, bank_id="BANK-A", cell_slot=slot, event_ms=WINDOW_START + slot * 10,
        brine_nacl_gpl=305.0, impurity_ppm=12.0, current_density_ka=current, cell_voltage_v=voltage,
        caustic_pct=32.0, dc_kwh_per_ton=2180.0, slot_state="ACTIVE",
    )


class TestReminderAdjudicator(unittest.TestCase):
    def setUp(self) -> None:
        self.wal = ChlorPolicyWalService(":memory:")
        self.policy = self.wal.get_snapshot()
        # watch 45mv, quarantine 108mv, hard escape 157.5mv
        self.adj = MembraneReminderAdjudicator(self.policy)

    def tearDown(self) -> None:
        self.wal.close()

    def test_hard_escape_dispatches_on_first_part(self) -> None:
        self.adj.observe_part(0, [_reading("h", 2, voltage=3.35)])  # 205mv
        due = {(ev.bank_id, ev.cell_slot) for ev in self.adj.due_for_dispatch()}
        self.assertIn(("BANK-A", 2), due)

    def test_single_ordinary_critical_is_held_until_second_confirmation(self) -> None:
        self.adj.observe_part(0, [_reading("c", 1, voltage=3.265)])  # 120mv
        self.assertEqual(self.adj.due_for_dispatch(), [])
        self.adj.observe_part(1, [_reading("c2", 1, voltage=3.265)])
        due = {(ev.bank_id, ev.cell_slot) for ev in self.adj.due_for_dispatch()}
        self.assertIn(("BANK-A", 1), due)

    def test_repeated_evidence_in_same_part_does_not_count_as_second_confirmation(self) -> None:
        # Two readings of the same cell within one part still only confirm once.
        self.adj.observe_part(0, [_reading("c1", 1, voltage=3.265), _reading("c2", 1, voltage=3.27)])
        self.assertEqual(self.adj.due_for_dispatch(), [])

    def test_high_load_long_tail_never_escalates(self) -> None:
        self.adj.observe_part(0, [_reading("t", 3, voltage=3.555, current=6.9)])  # ~2mv drift
        evidence = self.adj.all_evidence()
        self.assertEqual(len(evidence), 1)
        self.assertEqual(evidence[0].level, "NONE")
        self.assertEqual(evidence[0].tail_count, 1)
        self.assertEqual(self.adj.due_for_dispatch(), [])

    def test_watch_level_is_pending_not_dispatched(self) -> None:
        self.adj.observe_part(0, [_reading("w", 4, voltage=3.205)])  # 60mv
        self.assertEqual(self.adj.due_for_dispatch(), [])
        pending = {(ev.bank_id, ev.cell_slot) for ev in self.adj.pending_at_seal()}
        self.assertIn(("BANK-A", 4), pending)


if __name__ == "__main__":
    unittest.main()
