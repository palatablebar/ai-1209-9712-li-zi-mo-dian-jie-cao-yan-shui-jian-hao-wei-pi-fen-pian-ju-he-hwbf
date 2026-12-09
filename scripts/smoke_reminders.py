"""Ad-hoc verification of membrane replacement reminder adjudication timing."""

from brine_cell_align.coordinator import BrineCellCoordinator
from brine_cell_align.resumable_batch.contracts import (
    REMINDER_STATE_DISPATCHED,
    REMINDER_STATE_PENDING,
)

WINDOW_START = 1_700_000_000_000
WINDOW_END = 1_700_000_005_000


def reading(rid, slot, *, voltage, current=4.5, bank="BANK-A", state="ACTIVE", ems=None):
    return {
        "reading_id": rid, "bank_id": bank, "cell_slot": slot,
        "event_ms": ems if ems is not None else WINDOW_START + slot * 10,
        "brine_nacl_gpl": 305.0, "impurity_ppm": 12.0, "current_density_ka": current,
        "cell_voltage_v": voltage, "caustic_pct": 32.0, "dc_kwh_per_ton": 2180.0, "slot_state": state,
    }


def main() -> None:
    coord = BrineCellCoordinator(":memory:")
    rev = coord.wal.get_snapshot().revision
    # watch=45mv, quarantine=108mv (2.4x), hard escape=157.5mv (3.5x)
    coord.open_resumable_session(
        "rs", batch_id="rem-batch", expected_revision=rev,
        window_start_ms=WINDOW_START, window_end_ms=WINDOW_END, expected_parts=3,
    )

    # Voltage drift mv = (voltage - (2.38 + 0.17*current)) * 1000. At current=4.5 baseline is 3.145.
    # Thresholds: watch 45mv (>=3.190V), quarantine 108mv (>=3.253V), hard escape 157.5mv (>=3.3025V).

    # Cell 1: ordinary critical drift (~120mv) in part 0 -> must stay PENDING (single confirmation).
    crit_single = reading("crit-1", 1, voltage=3.265)  # drift 120mv, ordinary critical (not hard escape)
    # Cell 2: hard escape, very large excursion -> dispatch immediately in part 0.
    hard = reading("hard-1", 2, voltage=3.35)  # drift 205mv >= 157.5mv hard escape
    # Cell 3: high-load long tail, small drift despite high current -> no escalation.
    tail = reading("tail-1", 3, voltage=3.555, current=6.9)  # drift ~2mv at 6.9kA
    # Cell 4: watch-level drift (~60mv) -> PENDING until seal.
    watch = reading("watch-1", 4, voltage=3.205)  # drift 60mv

    p0 = coord.upload_resumable_part("rs", 0, [crit_single, hard, tail, watch])
    print("after part0 dispatched:", [(r["bank_id"], r["cell_slot"], r["level"]) for r in p0["dispatched_reminders"]])

    reminders = {r["cell_slot"]: r for r in coord.list_membrane_reminders("rs")}
    print("cell1 drift_mv:", reminders[1]["drift_mv"], "state:", reminders[1]["state"])
    print("cell2 drift_mv:", reminders[2]["drift_mv"], "state:", reminders[2]["state"])
    print("cell3 level:", reminders[3]["level"], "tail_count:", reminders[3]["tail_count"])
    print("cell4 level:", reminders[4]["level"], "state:", reminders[4]["state"])

    # Hard escape dispatches immediately (don't miss maintenance shift).
    assert reminders[2]["state"] == REMINDER_STATE_DISPATCHED, reminders[2]
    assert reminders[2]["level"] == "CRITICAL"
    # Single ordinary critical is held pending (avoid false alarm on one noisy sample).
    assert reminders[1]["state"] == REMINDER_STATE_PENDING, reminders[1]
    # High-load tail never escalates past NONE.
    assert reminders[3]["level"] == "NONE", reminders[3]
    # Watch stays pending until the sealed gate adjudicates.
    assert reminders[4]["state"] == REMINDER_STATE_PENDING and reminders[4]["level"] == "WATCH", reminders[4]

    # Part 1: second independent confirmation of critical drift on cell 1 -> now dispatches.
    crit_confirm = reading("crit-2", 1, voltage=3.265, ems=WINDOW_START + 500)
    p1 = coord.upload_resumable_part("rs", 1, [crit_confirm])
    print("after part1 dispatched:", [(r["cell_slot"], r["level"]) for r in p1["dispatched_reminders"]])
    reminders = {r["cell_slot"]: r for r in coord.list_membrane_reminders("rs")}
    assert reminders[1]["state"] == REMINDER_STATE_DISPATCHED, reminders[1]

    # Replaying part 0 must not change reminder state or counts.
    coord.upload_resumable_part("rs", 0, [crit_single, hard, tail, watch])
    reminders_r = {r["cell_slot"]: r for r in coord.list_membrane_reminders("rs")}
    assert reminders_r[1]["evidence_count"] == reminders[1]["evidence_count"]

    # Part 2: nominal readings on a fresh cell; seal and commit so the gate reconciles watch cell 4.
    nominal = reading("nom-1", 5, voltage=3.145)
    coord.upload_resumable_part("rs", 2, [nominal])
    coord.seal_resumable_session("rs")
    report = coord.commit_resumable_session("rs")
    final = {r["cell_slot"]: r for r in report["reminders"]}
    print("final cell4:", final[4]["level"], final[4]["state"], final[4]["reason"])
    print("final cell5:", final[5]["level"], final[5]["state"])
    # Watch cell is dispatched at seal by gate adjudication (not earlier).
    assert final[4]["state"] == REMINDER_STATE_DISPATCHED and final[4]["level"] == "WATCH", final[4]
    # Nominal cell evidence gets cleared.
    assert final[5]["state"] == "CLEARED", final[5]

    coord.close()
    print("REMINDER TIMING CHECKS PASSED")


if __name__ == "__main__":
    main()
