"""Ad-hoc end-to-end verification for resumable multi-part ingestion (not part of unit tests)."""

import copy

from brine_cell_align.coordinator import BrineCellCoordinator
from brine_cell_align.resumable_batch import SessionVoidedError

WINDOW_START = 1_700_000_000_000
WINDOW_END = 1_700_000_005_000


def base_readings():
    coord = BrineCellCoordinator(":memory:")
    try:
        readings = coord._bench.generate_synthetic_readings(60, seed=202)
        out = []
        for r in readings:
            out.append(
                {
                    "reading_id": r.reading_id, "bank_id": r.bank_id, "cell_slot": r.cell_slot,
                    "event_ms": r.event_ms, "brine_nacl_gpl": r.brine_nacl_gpl, "impurity_ppm": r.impurity_ppm,
                    "current_density_ka": r.current_density_ka, "cell_voltage_v": r.cell_voltage_v,
                    "caustic_pct": r.caustic_pct, "dc_kwh_per_ton": r.dc_kwh_per_ton,
                    "slot_state": r.slot_state, "shard_tag": r.shard_tag, "baseline_offset": r.baseline_offset,
                }
            )
        return out
    finally:
        coord.close()


def main() -> None:
    readings = base_readings()

    # 1. Whole-window direct path on coordinator A.
    direct = BrineCellCoordinator(":memory:")
    rev = direct.wal.get_snapshot().revision
    direct_report = direct.submit_batch(
        batch_id="direct-full", expected_revision=rev, raw_readings=copy.deepcopy(readings),
        window_start_ms=WINDOW_START, window_end_ms=WINDOW_END, batch_size=12, pad_to_batch=True,
    )

    # 2. Resumable path on coordinator B: split into 4 parts, inject duplicate + bypass + out-of-window.
    resume = BrineCellCoordinator(":memory:")
    rev_b = resume.wal.get_snapshot().revision
    resume.open_resumable_session(
        "sess-1", batch_id="resume-full", expected_revision=rev_b,
        window_start_ms=WINDOW_START, window_end_ms=WINDOW_END, batch_size=12,
        pad_to_batch=True, expected_parts=4,
    )
    chunks = [readings[0:15], readings[15:30], readings[30:45], readings[45:60]]
    # inject a duplicate of an existing reading into part 2 and a bypass + out-of-window into part 3
    chunks[1] = chunks[1] + [copy.deepcopy(readings[0])]
    chunks[2] = chunks[2] + [
        {"reading_id": "bypass-1", "bank_id": "BANK-A", "cell_slot": 99, "event_ms": WINDOW_START + 100,
         "brine_nacl_gpl": 305.0, "impurity_ppm": 10.0, "current_density_ka": 4.5, "cell_voltage_v": 3.15,
         "caustic_pct": 32.0, "dc_kwh_per_ton": 2180.0, "slot_state": "BYPASS"},
        {"reading_id": "future-1", "bank_id": "BANK-B", "cell_slot": 98, "event_ms": WINDOW_END + 999,
         "brine_nacl_gpl": 305.0, "impurity_ppm": 10.0, "current_density_ka": 4.5, "cell_voltage_v": 3.15,
         "caustic_pct": 32.0, "dc_kwh_per_ton": 2180.0, "slot_state": "ACTIVE"},
    ]

    up0 = resume.upload_resumable_part("sess-1", 0, copy.deepcopy(chunks[0]))
    up1 = resume.upload_resumable_part("sess-1", 1, copy.deepcopy(chunks[1]))
    # idempotent retry of part 1 must not double count
    up1_retry = resume.upload_resumable_part("sess-1", 1, copy.deepcopy(chunks[1]))
    up2 = resume.upload_resumable_part("sess-1", 2, copy.deepcopy(chunks[2]))
    up3 = resume.upload_resumable_part("sess-1", 3, copy.deepcopy(chunks[3]))

    print("part1 dup:", up1["duplicate_count"], "retry deduplicated:", up1_retry["deduplicated"],
          "retry accepted_total:", up1_retry["session_accepted_total"], "== part1 total:", up1["session_accepted_total"])
    print("part2 rejected:", [(r["reading_id"], r["reason"]) for r in up2["rejected_readings"]])

    sess = resume.get_resumable_session("sess-1")
    print("session accepted:", sess["accepted_count"], "duplicates:", sess["duplicate_count"], "rejected:", sess["rejected_count"])
    inactive_n = sum(1 for r in readings if r["slot_state"] != "ACTIVE")
    print("inactive/bypass readings present in original 60:", inactive_n)
    # Original inactive slots excluded; injected BYPASS and FUTURE also rejected; duplicate not re-admitted.
    assert sess["accepted_count"] == 60 - inactive_n, sess
    assert sess["duplicate_count"] == 1, sess
    rejection_reasons = {r["reason"] for r in resume.list_resumable_rejections("sess-1")}
    assert "INACTIVE_SLOT_EXCLUDED" in rejection_reasons
    assert "FUTURE_WINDOW_LEAK" in rejection_reasons

    resume.seal_resumable_session("sess-1")
    resume_report = resume.commit_resumable_session("sess-1")

    print("direct  weights:", direct_report["weights"], "bias:", direct_report["bias"])
    print("resume  weights:", resume_report["weights"], "bias:", resume_report["bias"])
    print("digest direct:", direct_report["metrics"]["reduction_digest"], "resume:", resume_report["metrics"]["reduction_digest"])
    assert resume_report["weights"] == direct_report["weights"]
    assert resume_report["bias"] == direct_report["bias"]
    assert resume_report["metrics"]["reduction_digest"] == direct_report["metrics"]["reduction_digest"]
    assert resume_report["metrics"]["active_effective"] == direct_report["metrics"]["active_effective"]
    print("EQUIVALENCE OK")

    # 3. Rollback voids an unfinished session.
    resume.open_resumable_session(
        "sess-2", batch_id="open-batch", expected_revision=resume.wal.get_snapshot().revision,
        window_start_ms=WINDOW_START, window_end_ms=WINDOW_END, expected_parts=2,
    )
    resume.upload_resumable_part("sess-2", 0, copy.deepcopy(chunks[0]))
    v2 = resume.register_policy("v2.0", expected_revision=resume.wal.get_snapshot().revision)
    resume.rollback_policy("v1.0", expected_revision=v2["revision"], reason="spec_rollback")
    voided = resume.get_resumable_session("sess-2")
    print("voided session status:", voided["status"], "reason:", voided["void_reason"])
    assert voided["status"] == "VOIDED"
    try:
        resume.upload_resumable_part("sess-2", 1, copy.deepcopy(chunks[1]))
        raise AssertionError("expected SessionVoidedError")
    except SessionVoidedError as exc:
        print("voided upload blocked:", exc)

    direct.close()
    resume.close()
    print("ALL SMOKE CHECKS PASSED")


if __name__ == "__main__":
    main()
