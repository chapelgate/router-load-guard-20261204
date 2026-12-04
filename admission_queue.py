"""Module-12 admission queue core (shared: mac pacer + router_load_guard).

Boundary (jobs-work-dell/readiness/PYTHON-CONVERSION-PROGRAMME.md, Modules 11-12):
this module owns the queue/cost/priority primitives ONLY — Lane, Ticket,
cost model, EWMA rate learning, cooldown, deadline-aware admit/shed with
honest Retry-After, and the NVIDIA fair-share Budget ledger. HTTP gateways
(front proxy, mac pacer) import it; they supply slots/ports. No second
queue implementation. Stdlib only. Nothing here starts, stops, kills or
signals any process; a shed returns a Retry-After, it never sleeps.
"""
from __future__ import annotations

import heapq
import itertools
import math
import threading
import time
from dataclasses import dataclass, field

PRIORITY = {"protected": 0, "council": 0, "job": 1, "probe": 2}


@dataclass
class Ticket:
    prio: int
    seq: int
    token: object


@dataclass
class Lane:
    """One admission lane: bounded slots, learned cost, cooldown, heap queue."""

    name: str
    slots: int
    prefill_tps: float = 250.0
    decode_tps: float = 18.0
    cv: threading.Condition = field(default_factory=threading.Condition)
    busy: int = 0
    heap: list[tuple[int, int, Ticket]] = field(default_factory=list)
    seq: itertools.count[int] = field(default_factory=itertools.count)
    backlog_s: float = 0.0
    cool_until: float = 0.0
    fail_streak: int = 0

    def cost(self, ptok: int, otok: int) -> float:
        return ptok / max(1.0, self.prefill_tps) + otok / max(1.0, self.decode_tps)

    def eta(self, own_cost: float) -> float:
        return self.backlog_s / max(1, self.slots) + own_cost

    def learn(
        self, ptok: int, otok: int, ttfb_s: float, total_s: float, alpha: float = 0.2,
    ) -> None:
        if ptok > 200 and ttfb_s > 0.05:
            self.prefill_tps = (1 - alpha) * self.prefill_tps + alpha * (ptok / ttfb_s)
        dec = total_s - ttfb_s
        if otok > 20 and dec > 0.5:
            self.decode_tps = (1 - alpha) * self.decode_tps + alpha * (otok / dec)

    def admit(self, prio: int, cost: float, deadline_at: float, poll_s: float = 0.25) -> bool:
        with self.cv:
            ticket = Ticket(prio, next(self.seq), object())
            heapq.heappush(self.heap, (prio, ticket.seq, ticket))
            self.backlog_s += cost
            while True:
                head = self.heap[0][2] if self.heap else None
                if head is ticket and self.busy < self.slots and time.time() >= self.cool_until:
                    heapq.heappop(self.heap)
                    self.busy += 1
                    return True
                if time.time() + cost > deadline_at:
                    self.heap = [h for h in self.heap if h[2] is not ticket]
                    heapq.heapify(self.heap)
                    self.backlog_s = max(0.0, self.backlog_s - cost)
                    self.cv.notify_all()
                    return False
                self.cv.wait(timeout=poll_s)

    def release(self, cost: float, upstream_status: int | None, retry_after: float | None) -> None:
        with self.cv:
            self.busy = max(0, self.busy - 1)
            self.backlog_s = max(0.0, self.backlog_s - cost)
            if upstream_status in (429, 503):
                self.fail_streak += 1
                pause = retry_after if retry_after else min(60.0, 2.0 ** self.fail_streak)
                self.cool_until = time.time() + pause
            else:
                self.fail_streak = 0
            self.cv.notify_all()


@dataclass
class Budget:
    """NVIDIA fair-share: per-job token budget ledger on the shared key."""

    per_job_tokens: int
    spent: dict[str, int] = field(default_factory=dict)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def over_budget(self, job_id: str, cost_tokens: int) -> bool:
        with self.lock:
            spent = self.spent.get(job_id, 0)
            return bool(spent + cost_tokens > self.per_job_tokens)

    def charge(self, job_id: str, cost_tokens: int) -> None:
        with self.lock:
            self.spent[job_id] = self.spent.get(job_id, 0) + cost_tokens


def shed_retry_after(eta_s: float) -> int:
    """Honest Retry-After seconds; a shed never sleeps, it returns a wait."""
    return max(1, math.ceil(eta_s))
