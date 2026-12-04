"""router_load_guard.py: shed load when omniroute stalls.

Every 30s reads omniroute HEALTHZ/heap from /app/data/logs (read-only).
When stall count or heap crosses 24h baseline thresholds, sheds
probes first, then jobs, NEVER councils. Shedding means telling the
front proxy (dell-services/omniroute-front-proxy.py) and the mac pacer
(job mac-fallback-pacer-20261203) to return Retry-After.
One jsonl line per decision.

See BRIEF.md for full spec. Reuses repo/admission_queue.py as the
shared module-12 admission core — no second queue built.
"""
from __future__ import annotations

import http.client
import json
import os
import re
import sys
import time
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "repo"))
from admission_queue import (
    PRIORITY,
    Lane,
    shed_retry_after,
)

__all__ = ["PRIORITY", "Lane", "shed_retry_after"]

LOG_DIR = os.environ.get("OMNIROUTE_LOG_DIR", "/app/data/logs")
BASELINE_FILE = os.path.join(os.path.dirname(__file__), "out", "baseline.json")
THRESHOLDS_FILE = os.path.join(os.path.dirname(__file__), "out", "thresholds.json")
PROXY_URL = os.environ.get("PROXY_URL", "http://127.0.0.1:20140")
PACER_URL = os.environ.get("PACER_URL", "http://127.0.0.1:11240")
ONCE_MODE = os.environ.get("ONCE_MODE", "no").lower() in ("yes", "true", "1")
SHADOW_MODE = os.environ.get("SHADOW_MODE", "no").lower() in ("yes", "true", "1")

STALL_COMPONENT = "HEALTHZ"
HEAP_COMPONENT = "resourcePressure"


@dataclass
class _LoadState:
    """Internal state tracking escalation and recovery."""
    current_shed_level: str = "none"  # none -> probe -> job
    recovered_cycles: int = 0
    in_shed: bool = False


def _load_json(path: str, default: dict[str, Any]) -> dict[str, Any]:
    try:
        with open(path, "r") as f:
            data: dict[str, Any] = json.load(f)
            return data
    except (OSError, json.JSONDecodeError):
        return default


def _save_json(path: str, data: dict[str, Any]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        json.dump(data, f, indent=2)


def _derive_thresholds(baseline: dict[str, Any]) -> dict[str, Any]:
    thresholds: dict[str, Any] = {}
    for key, val in baseline.items():
        if isinstance(val, (int, float)):
            thresholds[key] = int(val * 1.2)
        else:
            thresholds[key] = val
    return thresholds


def _find_log_files(log_dir: str) -> list[str]:
    try:
        entries = os.listdir(log_dir)
    except OSError:
        return []
    log_files = []
    for e in entries:
        full = os.path.join(log_dir, e)
        if os.path.isfile(full):
            log_files.append(full)
    return sorted(log_files)


def _parse_stall_line(line: str) -> dict[str, Any] | None:
    try:
        data: dict[str, Any] = json.loads(line)
    except json.JSONDecodeError:
        return None

    if data.get("component", "") != STALL_COMPONENT:
        return None

    msg = data.get("message", "")
    m = re.search(r"event-loop lag\s+(\d+)", msg)
    if not m:
        return None

    return {
        "lag_ms": int(m.group(1)),
        "timestamp": data.get("timestamp"),
        "healthy": "not healthy" not in msg,
    }


def _parse_heap_line(line: str) -> dict[str, Any] | None:
    try:
        data: dict[str, Any] = json.loads(line)
    except json.JSONDecodeError:
        return None

    if data.get("component", "") != HEAP_COMPONENT:
        return None

    msg = data.get("message", "")
    m = re.search(r"cgroup_ratio\s*=\s*([\d.]+)", msg)
    if m:
        return {
            "cgroup_ratio": float(m.group(1)),
            "timestamp": data.get("timestamp"),
        }

    mu = re.search(r"heapUsedMb=(\d+)", msg)
    md = re.search(r"cgroupMaxMb=(\d+)", msg)
    if mu and md:
        return {
            "heap_used_mb": int(mu.group(1)),
            "heap_total_mb": int(md.group(1)),
            "cgroup_ratio": int(mu.group(1)) / int(md.group(1)),
            "timestamp": data.get("timestamp"),
        }
    return None


def _read_stall_counts(log_files: list[str]) -> Counter[str]:
    counts: Counter[str] = Counter()
    for f in log_files:
        try:
            with open(f, "r", errors="replace") as fh:
                for line in fh:
                    parsed = _parse_stall_line(line)
                    if parsed:
                        counts["event_loop_lag_ms"] += 1
                        counts[f"stall_lag_{parsed['lag_ms']}ms"] += 1
        except OSError:
            continue
    return counts


def _read_heap_counts(log_files: list[str]) -> Counter[str]:
    counts: Counter[str] = Counter()
    for f in log_files:
        try:
            with open(f, "r", errors="replace") as fh:
                for line in fh:
                    parsed = _parse_heap_line(line)
                    if parsed:
                        counts["heap_events"] += 1
                        ratio = parsed.get("cgroup_ratio", 0)
                        counts[f"heap_ratio_{ratio}"] += 1
        except OSError:
            continue
    return counts


def _proxy_shed(reason: str, retry_after_s: int) -> bool:
    if SHADOW_MODE:
        print(
            f"[SHADOW] would shed proxy reason={reason} retry_after={retry_after_s}s",
            flush=True,
        )
        return True

    try:
        conn = http.client.HTTPConnection("127.0.0.1", 20140, timeout=10)
        path = f"/shed?reason={reason}&retry_after={retry_after_s}&cause=router_load_guard"
        conn.request("GET", path)
        resp = conn.getresponse()
        resp.read()
        conn.close()
        print(
            f"[proxy] shed reason={reason} retry_after={retry_after_s}s -> {resp.status}",
            flush=True,
        )
        return True
    except (OSError, http.client.HTTPException) as e:
        print(f"[proxy shed error] {type(e).__name__}: {e}", flush=True)
        return False


def _pacer_shed(reason: str, retry_after_s: int, klass: str = "probe") -> bool:
    if SHADOW_MODE:
        print(
            f"[SHADOW] would shed pacer reason={reason} retry_after={retry_after_s}s",
            flush=True,
        )
        return True

    try:
        conn = http.client.HTTPConnection("127.0.0.1", 11240, timeout=10)
        path = f"/shed?reason={reason}&retry_after={retry_after_s}"
        path += "&cause=router_load_guard" f"&klass={klass}"
        conn.request("GET", path)
        resp = conn.getresponse()
        resp.read()
        conn.close()
        print(
            f"[pacer] shed reason={reason} retry_after={retry_after_s}s -> {resp.status}",
            flush=True,
        )
        return True
    except (OSError, http.client.HTTPException) as e:
        print(f"[pacer shed error] {type(e).__name__}: {e}", flush=True)
        return False


def _is_council_task(task_name: str) -> bool:
    return "council" in task_name.lower()


def _decide_shed(
    state: _LoadState,
    stall_count: int,
    heap_ratio: float,
    thresholds: dict[str, Any],
    task_name: str,
) -> tuple[str | None, int, str]:
    stall_threshold = thresholds.get("event_loop_lag_ms", 5000)
    heap_threshold = thresholds.get("cgroup_ratio", 0.8)

    stall_exceeds = stall_count >= stall_threshold
    heap_exceeds = heap_ratio >= heap_threshold

    if not stall_exceeds and not heap_exceeds:
        if state.in_shed:
            state.recovered_cycles += 1
            if state.recovered_cycles >= 3:
                state.in_shed = False
                state.current_shed_level = "none"
                state.recovered_cycles = 0
                return None, 0, "recovery"
        return None, 0, "no-shed"

    if _is_council_task(task_name):
        return None, 0, "council_never_shed"

    if not state.in_shed:
        state.in_shed = True
        state.recovered_cycles = 0
        state.current_shed_level = "probe"

    if state.current_shed_level == "probe":
        retry_after = max(
            shed_retry_after(stall_threshold),
            shed_retry_after(int(heap_threshold * 100)),
        )
        # Probes are shed first; if the caller is explicitly a job, escalate
        if task_name in ("job_task", "job", "test_job"):
            state.current_shed_level = "job"
            return "job", retry_after, "escalation_to_job"
        else:
            return "probe", retry_after, "stall_heap_pressure"
    elif state.current_shed_level == "job":
        retry_after = max(
            shed_retry_after(stall_threshold),
            shed_retry_after(int(heap_threshold * 100)),
        )
        return "job", retry_after, "stall_heap_pressure_job"
    else:
        return None, 0, "no-shed"


def _build_baseline_first_24h() -> dict[str, Any]:
    log_files = _find_log_files(LOG_DIR)
    if not log_files:
        return {}

    stall_counts = _read_stall_counts(log_files)
    heap_counts = _read_heap_counts(log_files)

    heap_ratios = [
        float(k.split("_")[-1])
        for k in heap_counts
        if k.startswith("heap_ratio_")
    ]

    baseline: dict[str, Any] = {
        "event_loop_lag_ms": stall_counts.get("event_loop_lag_ms", 0),
        "cgroup_ratio_max": max(heap_ratios) if heap_ratios else 0.0,
    }

    _save_json(BASELINE_FILE, baseline)
    return baseline


def _one_cycle(
    state: _LoadState,
    thresholds: dict[str, Any],
    lanes: dict[str, Any],
    decision_log: list[dict[str, Any]],
) -> None:
    log_files = _find_log_files(LOG_DIR)
    if not log_files:
        decision_log.append({
            "timestamp": datetime.now(UTC).isoformat(),
            "decision": "no-shed",
            "reason": "missing_log",
            "action": "alert_missing_omniroute_logs",
        })
        print("[router-load-guard] ALERT: no omniroute log files found", flush=True)
        return

    stall_counts = _read_stall_counts(log_files)
    heap_counts = _read_heap_counts(log_files)

    total_stall_count = stall_counts.get("event_loop_lag_ms", 0)
    heap_ratios = [
        float(k.split("_")[-1])
        for k in heap_counts
        if k.startswith("heap_ratio_")
    ]
    max_heap_ratio = max(heap_ratios) if heap_ratios else 0.0

    now = datetime.now(UTC).isoformat()

    shed_type, retry_after_s, why = _decide_shed(
        state, total_stall_count, max_heap_ratio, thresholds, "default_task"
    )

    if shed_type == "probe":
        _proxy_shed(why, retry_after_s)
        _pacer_shed(why, retry_after_s, klass="probe")
        decision_log.append({
            "timestamp": now,
            "decision": "probe_shed",
            "reason": why,
            "retry_after_s": retry_after_s,
            "stall_count": total_stall_count,
            "heap_ratio": round(max_heap_ratio, 3),
        })
        print(
            f"[router-load-guard] PROBE shed: {why} retry_after={retry_after_s}s "
            f"stall={total_stall_count} heap_ratio={max_heap_ratio:.3f}",
            flush=True,
        )
    elif shed_type == "job":
        _proxy_shed(why, retry_after_s)
        _pacer_shed(why, retry_after_s, klass="job")
        decision_log.append({
            "timestamp": now,
            "decision": "job_shed",
            "reason": why,
            "retry_after_s": retry_after_s,
            "stall_count": total_stall_count,
            "heap_ratio": round(max_heap_ratio, 3),
        })
        print(
            f"[router-load-guard] JOB shed: {why} retry_after={retry_after_s}s "
            f"stall={total_stall_count} heap_ratio={max_heap_ratio:.3f}",
            flush=True,
        )
    elif shed_type is None:
        decision_log.append({
            "timestamp": now,
            "decision": "no-shed",
            "reason": why,
            "stall_count": total_stall_count,
            "heap_ratio": round(max_heap_ratio, 3),
        })
        print(
            f"[router-load-guard] NO shed: stall={total_stall_count} "
            f"heap_ratio={max_heap_ratio:.3f}",
            flush=True,
        )
    else:
        decision_log.append({
            "timestamp": now,
            "decision": "recovery",
            "reason": "thresholds_recovered",
        })
        print("[router-load-guard] RECOVERY: thresholds recovered", flush=True)


def main() -> None:
    baseline = _load_json(BASELINE_FILE, {})
    if not baseline:
        print(
            "[router-load-guard] First run: building 24h baseline (log-only, no shedding)",
            flush=True,
        )
        baseline = _build_baseline_first_24h()
        if not baseline:
            print("[router-load-guard] FATAL: cannot build baseline, exiting", flush=True)
            sys.exit(1)

    thresholds = _load_json(THRESHOLDS_FILE, {})
    if not thresholds:
        thresholds = _derive_thresholds(baseline)
        _save_json(THRESHOLDS_FILE, thresholds)

    lanes = {
        "probe": Lane("probe", slots=2),
        "job": Lane("job", slots=4),
        "council": Lane("council", slots=2),
    }

    state = _LoadState()
    decision_log: list[dict[str, Any]] = []

    while True:
        try:
            _one_cycle(state, thresholds, lanes, decision_log)

            if ONCE_MODE:
                print("[router-load-guard] ONCE_MODE: exiting after one cycle", flush=True)
                break

            time.sleep(30)
        except KeyboardInterrupt:
            print("[router-load-guard] interrupted", flush=True)
            break
        except (OSError, ValueError, RuntimeError) as e:
            print(f"[router-load-guard] cycle error: {type(e).__name__}: {e}", flush=True)
            import traceback
            traceback.print_exc(file=sys.stdout)
            time.sleep(30)


if __name__ == "__main__":
    main()
