"""Protect the release gate from spatial and timing false positives."""

from datetime import datetime, timedelta, timezone

import pytest

from benchmarks.v2_publication_lag import SCENARIOS, evaluate_gate, publication_delays


START = datetime(2026, 12, 4, 8, tzinfo=timezone.utc)


def result_for(mode, delay=0):
    trial = SCENARIOS[mode]
    return {
        "event_count": trial.event_count,
        "pending_events": 0,
        "p95_landing_to_publication_seconds": 599,
        "last_publication_at": (START + timedelta(seconds=trial.duration_seconds + delay)).isoformat(),
        "landed_batches": [
            {"row_count": trial.batch_rows, "landed_at": (START + timedelta(seconds=seconds)).isoformat()}
            for seconds in range(trial.batch_seconds, trial.duration_seconds + 1, trial.batch_seconds)
        ],
    }


@pytest.mark.parametrize("mode", ["normal", "peak"])
def test_gate_requires_the_real_window_and_all_events(mode):
    result = result_for(mode)
    assert evaluate_gate(result, mode, START)["passed"]
    assert not evaluate_gate(dict(result, pending_events=1), mode, START)["passed"]
    bulk_upload = [dict(batch, landed_at=START.isoformat()) for batch in result["landed_batches"]]
    verdict = evaluate_gate(dict(result, landed_batches=bulk_upload), mode, START)
    assert not verdict["cadence_ok"] and not verdict["passed"]


def test_normal_threshold_is_strict_and_peak_uses_end_of_offered_window():
    assert not evaluate_gate(dict(result_for("normal"), p95_landing_to_publication_seconds=600), "normal", START)["passed"]
    assert evaluate_gate(result_for("peak", delay=1800), "peak", START)["passed"]
    result = result_for("peak", delay=1801)
    result["landed_batches"][-1]["landed_at"] = (START + timedelta(seconds=1804)).isoformat()
    verdict = evaluate_gate(result, "peak", START)
    assert verdict["cadence_ok"] and verdict["drain_after_load_seconds"] == 1801 and not verdict["passed"]


def test_partial_batches_use_the_first_checkpoint_per_position():
    publications = [(3, START + timedelta(seconds=20)), (7, START + timedelta(seconds=36))]
    windows = [(1, 5, START), (6, 10, START + timedelta(seconds=15))]
    delays, pending = publication_delays(publications, windows)
    assert delays == [(20, 3), (36, 2), (21, 2)]
    assert pending == 3
