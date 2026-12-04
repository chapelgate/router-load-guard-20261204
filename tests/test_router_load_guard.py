"""Tests-first: router_load_guard fixture-log behaviour.

Brief requires: a stall burst sheds probes then jobs; councils are never
shed; recovery releases; a missing log means no shed plus an alert line.
"""
from __future__ import annotations

import json
import os
import sys
from typing import Any

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import router_load_guard as rlg


def _write_fixture_log(tmp_path: Any, lines: list[str]) -> str:
    d = tmp_path / "logs"
    d.mkdir()
    (d / "app.2026-12-04.log").write_text("\n".join(lines) + "\n")
    return str(d)


def _stall_line(lag: int) -> str:
    return json.dumps({
        "timestamp": "2026-12-04T01:00:00Z",
        "level": "warn",
        "component": "HEALTHZ",
        "message": (
            f"[HEALTHZ] GET /healthz event-loop lag {lag}ms "
            "(HTTP 200 is not healthy; busy != ready)"
        ),
    })


def _heap_line(ratio: float) -> str:
    return json.dumps({
        "timestamp": "2026-12-04T01:00:00Z",
        "level": "warn",
        "component": "resourcePressure",
        "message": (
            "heapUsedMb=2900 heapTotalMb=3000 rssMb=3000 "
            "cgroupCurrentMb=2950 cgroupMaxMb=3072 "
            f"psiSomeAvg10=0.9 psiFullAvg10=0.5 cgroup_ratio={ratio}"
        ),
    })


@pytest.fixture
def guard(tmp_path: Any, monkeypatch: Any) -> Any:
    monkeypatch.setattr(rlg, "SHADOW_MODE", True)
    monkeypatch.setattr(rlg, "ONCE_MODE", True)
    monkeypatch.setattr(rlg, "LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.setattr(rlg, "BASELINE_FILE", str(tmp_path / "baseline.json"))
    monkeypatch.setattr(rlg, "THRESHOLDS_FILE", str(tmp_path / "thresholds.json"))
    return rlg


def test_stall_burst_sheds_probe_then_job(guard: Any, tmp_path: Any, monkeypatch: Any) -> None:
    stall_burst = [_stall_line(8000)] * 100
    log_dir = _write_fixture_log(tmp_path, stall_burst)
    monkeypatch.setattr(rlg, "LOG_DIR", log_dir)

    state = rlg._LoadState()
    thresholds = {"event_loop_lag_ms": 10, "cgroup_ratio": 0.8}

    rlg._decide_shed(state, 100, 0.0, thresholds, task_name="probe_task")
    shed1, _, _ = rlg._decide_shed(state, 100, 0.0, thresholds, task_name="probe_task")
    assert shed1 == "probe"

    shed2, _, _ = rlg._decide_shed(state, 100, 0.0, thresholds, task_name="job_task")
    assert shed2 == "job"


def test_councils_are_never_shed(guard: Any) -> None:
    state = rlg._LoadState()
    thresholds = {"event_loop_lag_ms": 10, "cgroup_ratio": 0.8}
    shed, _ra, why = rlg._decide_shed(state, 9999, 1.0, thresholds, task_name="council-v2-run")
    assert shed is None
    assert why == "council_never_shed"


def test_recovery_releases(guard: Any) -> None:
    state = rlg._LoadState()
    thresholds = {"event_loop_lag_ms": 10, "cgroup_ratio": 0.8}

    rlg._decide_shed(state, 100, 0.95, thresholds, task_name="probe_task")
    assert state.in_shed

    for _ in range(3):
        _shed, _, why = rlg._decide_shed(state, 1, 0.1, thresholds, task_name="probe_task")
    assert why == "recovery"
    assert not state.in_shed


def test_missing_log_means_no_shed_plus_alert(guard: Any, tmp_path: Any, monkeypatch: Any) -> None:
    monkeypatch.setattr(rlg, "LOG_DIR", str(tmp_path / "nonexistent"))
    state = rlg._LoadState()
    decisions: list[dict[str, Any]] = []
    rlg._one_cycle(state, {"event_loop_lag_ms": 1, "cgroup_ratio": 0.1}, {}, decisions)
    assert decisions[-1]["decision"] == "no-shed"
    assert decisions[-1]["reason"] == "missing_log"
    assert decisions[-1].get("action") == "alert_missing_omniroute_logs"


def test_one_jsonl_line_per_decision(guard: Any, tmp_path: Any, monkeypatch: Any) -> None:
    log_dir = _write_fixture_log(tmp_path, [_stall_line(9000)] * 50)
    monkeypatch.setattr(rlg, "LOG_DIR", log_dir)
    state = rlg._LoadState()
    decisions: list[dict[str, Any]] = []
    thresholds = {"event_loop_lag_ms": 5, "cgroup_ratio": 0.8}
    for _ in range(3):
        rlg._one_cycle(state, thresholds, {}, decisions)
    assert len(decisions) == 3
    for d in decisions:
        json.dumps(d)


def test_parse_stall_line_real_shape() -> None:
    line = _stall_line(282)
    parsed = rlg._parse_stall_line(line)
    assert parsed is not None
    assert parsed["lag_ms"] == 282
    assert parsed["healthy"] is False


def test_parse_heap_line_real_shape() -> None:
    line = _heap_line(0.91)
    parsed = rlg._parse_heap_line(line)
    assert parsed is not None
    assert abs(parsed["cgroup_ratio"] - 0.91) < 0.01


def test_heap_fallback_uses_heapUsedMb_over_cgroupMaxMb() -> None:
    line = json.dumps({
        "component": "resourcePressure",
        "message": (
            "heapUsedMb=2458 heapTotalMb=2893 rssMb=2900 "
            "cgroupCurrentMb=2950 cgroupMaxMb=3072 psiSomeAvg10=0.1"
        ),
    })
    parsed = rlg._parse_heap_line(line)
    assert parsed is not None
    assert parsed["cgroup_ratio"] == pytest.approx(2458 / 3072)


def test_decide_shed_order_probe_before_job(guard: Any) -> None:
    state = rlg._LoadState()
    thresholds = {"event_loop_lag_ms": 10, "cgroup_ratio": 0.8}
    shed, ra, _why = rlg._decide_shed(state, 100, 0.95, thresholds, task_name="probe_x")
    assert shed == "probe"
    assert ra is not None and ra >= 1

    shed2, _, why2 = rlg._decide_shed(state, 9999, 1.0, thresholds, task_name="council-v2")
    assert shed2 is None
    assert why2 == "council_never_shed"


def test_shed_retry_after_from_shared_core() -> None:
    from admission_queue import shed_retry_after
    assert shed_retry_after(0.1) >= 1
    assert shed_retry_after(30.0) == 30


def test_uses_shared_admission_core_not_second_queue() -> None:
    import admission_queue
    assert rlg.PRIORITY is admission_queue.PRIORITY
    assert rlg.shed_retry_after is admission_queue.shed_retry_after
    assert rlg.Lane is admission_queue.Lane


def test_heap_ratio_detected_from_heap_lines(guard: Any, tmp_path: Any, monkeypatch: Any) -> None:
    log_dir = _write_fixture_log(tmp_path, [_heap_line(0.95)] * 10)
    monkeypatch.setattr(rlg, "LOG_DIR", log_dir)
    state = rlg._LoadState()
    decisions: list[dict[str, Any]] = []
    thresholds = {"event_loop_lag_ms": 9999, "cgroup_ratio": 0.8}
    rlg._one_cycle(state, thresholds, {}, decisions)
    assert decisions[-1]["decision"] == "probe_shed"
    assert decisions[-1]["heap_ratio"] >= 0.9
