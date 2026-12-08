"""Replay scenarios and an expected-vs-actual key/value checker.

The checker deliberately compares *keys and values that came back*, not just
status codes.  A scenario declares, per caller, exactly which keys must be
delivered (with values) and which must be reported as errors -- so a proxy
that drops a key, mislabels a value, or leaks a neighbouring caller's key is
caught even when its status field looks right.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from .core import (
    STATUS_CANCELLED,
    STATUS_OK,
    STATUS_OVERFLOW,
    STATUS_PENDING,
    BatchReadProxy,
    Chunk,
    ReadResult,
)
from .fake_upstream import FakeUpstream

STORE: Mapping[str, Any] = {
    "a1": "va1",
    "a2": "va2",
    "a3": "va3",
    "a4": "va4",
    "a5": "va5",
    "b1": "vb1",
    "b2": "vb2",
    "b3": "vb3",
    "b4": "vb4",
    "b5": "vb5",
    "b6": "vb6",
    "b7": "vb7",
    "big_key_that_is_far_too_wide_for_the_upstream_limit": "wide",
}


@dataclass
class Expectation:
    """What a single caller must come back with."""

    status: str
    values: dict[str, Any] = field(default_factory=dict)
    errors: dict[str, str] = field(default_factory=dict)
    missing: tuple[str, ...] = ()
    segments: int | None = None


@dataclass
class CallerReport:
    name: str
    result: ReadResult | None
    observed_segments: tuple[Chunk, ...] = ()


def check_caller(
    report: CallerReport,
    expected: Expectation,
    store: Mapping[str, Any] | None = None,
) -> list[str]:
    """Return a list of human-readable mismatches (empty means pass)."""
    store = STORE if store is None else store
    problems: list[str] = []
    result = report.result
    if result is None:
        return [f"{report.name}: no result was published"]
    if result.status != expected.status:
        problems.append(
            f"{report.name}: status {result.status!r} != expected {expected.status!r}"
        )
    if dict(result.values) != dict(expected.values):
        problems.append(
            f"{report.name}: values {dict(result.values)!r} "
            f"!= expected {dict(expected.values)!r}"
        )
    if dict(result.errors) != dict(expected.errors):
        problems.append(
            f"{report.name}: errors {dict(result.errors)!r} "
            f"!= expected {dict(expected.errors)!r}"
        )
    if tuple(result.missing) != tuple(expected.missing):
        problems.append(
            f"{report.name}: missing {tuple(result.missing)!r} "
            f"!= expected {tuple(expected.missing)!r}"
        )
    if expected.segments is not None and len(result.deliveries) != expected.segments:
        problems.append(
            f"{report.name}: {len(result.deliveries)} segments "
            f"!= expected {expected.segments}"
        )
    # Every delivered key must be from this caller's request and appear once.
    requested = set(result.requested)
    delivered: set[str] = set()
    for chunk in result.deliveries:
        for key in chunk.keys:
            if key not in requested:
                problems.append(f"{report.name}: leaked foreign key {key!r}")
            if key in delivered:
                problems.append(f"{report.name}: delivered {key!r} twice")
            delivered.add(key)
            if key in chunk.values and chunk.values[key] != store.get(key):
                problems.append(
                    f"{report.name}: wrong value for {key!r}: "
                    f"{chunk.values[key]!r}"
                )
    # Values reported in result must equal values seen in segments.
    seen_values: dict[str, Any] = {}
    for chunk in result.deliveries:
        seen_values.update(chunk.values)
    if seen_values != dict(result.values):
        problems.append(
            f"{report.name}: segment values {seen_values!r} "
            f"!= result values {dict(result.values)!r}"
        )
    # Values + errors must be disjoint and cover every requested key once
    # between them or as missing.
    both = set(result.values) & set(result.errors)
    if both:
        problems.append(f"{report.name}: keys both valued and errored: {sorted(both)}")
    covered = set(result.values) | set(result.errors) | set(result.missing)
    if covered != requested:
        problems.append(
            f"{report.name}: coverage mismatch, unaccounted "
            f"{sorted(requested - covered)}, foreign {sorted(covered - requested)}"
        )
    return problems


class Replay:
    """Runs one scenario against a fresh proxy and checks every caller."""

    def __init__(self, scenario: dict[str, Any]) -> None:
        self.scenario = scenario

    async def run(self) -> tuple[dict[str, CallerReport], list[str]]:
        store = dict(self.scenario.get("store", STORE))
        upstream = FakeUpstream(
            store,
            max_batch_keys=self.scenario["max_batch_keys"],
            max_batch_bytes=self.scenario["max_batch_bytes"],
            broken_keys=set(self.scenario.get("broken_keys", ())),
        )
        proxy = BatchReadProxy(
            upstream,
            stream_buffer_keys=self.scenario.get("stream_buffer_keys", 256),
        )
        reports: dict[str, CallerReport] = {}
        try:
            await self.scenario["script"](upstream, proxy, reports)
        finally:
            await proxy.aclose()
        problems: list[str] = []
        # Upstream invariants: no call may exceed either advertised limit, and
        # no single call may repeat a key.
        for call in upstream.calls:
            if len(call.keys) > upstream.max_batch_keys:
                problems.append(
                    f"upstream call {call.call_no}: {len(call.keys)} keys "
                    f"> limit {upstream.max_batch_keys}: {call.keys}"
                )
            if sum(len(k.encode("utf-8")) for k in call.keys) > (
                upstream.max_batch_bytes
            ):
                problems.append(
                    f"upstream call {call.call_no}: bytes over limit: {call.keys}"
                )
            if len(set(call.keys)) != len(call.keys):
                problems.append(
                    f"upstream call {call.call_no}: duplicate keys {call.keys}"
                )
        if self.scenario.get("unique_upstream_keys", True):
            sent: set[str] = set()
            for call in upstream.calls:
                repeated = [k for k in call.keys if k in sent]
                if repeated:
                    problems.append(
                        f"key(s) re-read upstream: {sorted(set(repeated))}"
                    )
                sent.update(call.keys)
        for name, report in reports.items():
            expected = self.scenario["expected"].get(name)
            if expected is None:
                problems.append(f"{name}: caller reported but not expected")
                continue
            problems.extend(check_caller(report, expected, store))
        for name in self.scenario["expected"]:
            if name not in reports:
                problems.append(f"{name}: caller never reported")
        return reports, problems


async def _wait_until(predicate, *, what: str, limit: int = 5000) -> None:
    """Yield until ``predicate()`` is true, failing loudly on a stall."""
    for _ in range(limit):
        if predicate():
            return
        await asyncio.sleep(0)
    raise AssertionError(f"timed out waiting for {what}")


# --------------------------------------------------------------------------
# Scenario 1: a demand far larger than the upstream per-call limit.
# --------------------------------------------------------------------------
async def _run_oversize(upstream: FakeUpstream, proxy: BatchReadProxy, reports):
    keys = [f"a{i}" for i in range(1, 6)] + [f"b{i}" for i in range(1, 8)]
    result = await proxy.read(keys)
    assert isinstance(result, ReadResult)
    reports["reader"] = CallerReport("reader", result)


SCENARIO_OVERSIZE = {
    "name": "oversize-split",
    "max_batch_keys": 3,
    "max_batch_bytes": 1024,
    "expected": {
        "reader": Expectation(
            status=STATUS_OK,
            values={
                **{f"a{i}": f"va{i}" for i in range(1, 6)},
                **{f"b{i}": f"vb{i}" for i in range(1, 8)},
            },
            errors={},
            segments=4,  # 12 keys, 3 per batch -> 4 flights
        )
    },
    # 12 keys, upstream allows 3 -> 4 flights, no key sent twice, and every
    # value comes back exactly as the store holds it.
    "script": _run_oversize,
}


# --------------------------------------------------------------------------
# Scenario 2: two callers cancel at different times, one upstream flight gated.
# --------------------------------------------------------------------------
async def _run_cancel(upstream: FakeUpstream, proxy: BatchReadProxy, reports):
    """Two callers detach at different moments; shared flights survive.

    With ``max_batch_keys = 1`` every key is its own flight.  All three
    flights are gated up front so arrival order is entirely test-driven:

    * *early* (``a1, a2``) is cancelled while both flights are gated and
      must receive nothing.
    * *late* (``a3, b1``) receives ``b1`` first, then is cancelled with
      ``a3`` still gated: a partial-then-cancel.
    * *steady* (all four keys) keeps every flight alive; releasing the gates
      must deliver every key and value to it.
    """
    gate_a1 = upstream.gate()
    gate_a2 = upstream.gate()
    gate_a3 = upstream.gate()
    gate_b1 = upstream.gate()
    early_result: list[ReadResult] = []
    late_result: list[ReadResult] = []
    late_got_partial = asyncio.Event()
    steady_segments: list[Chunk] = []

    def make_early() -> asyncio.Task:
        async def early() -> None:
            task = asyncio.create_task(
                proxy.read(["a1", "a2"], on_cancel=early_result.append)
            )
            await _wait_until(lambda: len(upstream.calls) >= 2, what="flights a1/a2")
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            reports["early"] = CallerReport("early", early_result[0])

        return asyncio.create_task(early())

    def make_late() -> asyncio.Task:
        def late_progress(chunk: Chunk) -> None:
            if "b1" in chunk.values:
                late_got_partial.set()

        async def late() -> None:
            task = asyncio.create_task(
                proxy.read(
                    ["a3", "b1"],
                    on_cancel=late_result.append,
                    on_progress=late_progress,
                )
            )
            await late_got_partial.wait()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            reports["late"] = CallerReport("late", late_result[0])

        return asyncio.create_task(late())

    def make_steady() -> asyncio.Task:
        async def steady() -> None:
            result = await proxy.read(
                ["a1", "a2", "a3", "b1"], on_progress=steady_segments.append
            )
            assert isinstance(result, ReadResult)
            reports["steady"] = CallerReport(
                "steady", result, tuple(steady_segments)
            )

        return asyncio.create_task(steady())

    early_task = make_early()
    steady_task = make_steady()
    await _wait_until(lambda: len(upstream.calls) >= 4, what="flights a1/a2/a3/b1")
    late_task = make_late()  # joins a3 and b1 while both are still in flight
    await _wait_until(lambda: "early" in reports, what="early cancelled")
    upstream.release(gate_b1)  # b1 lands: late now holds a partial
    await _wait_until(lambda: "late" in reports, what="late partial cancel")
    # a1/a2/a3 still have a live waiter (steady), so they were never
    # abandoned; releasing them lets steady finish.
    upstream.release(gate_a1)
    upstream.release(gate_a2)
    upstream.release(gate_a3)
    await asyncio.gather(early_task, late_task, steady_task)


SCENARIO_CANCEL = {
    "name": "two-cancel-timings",
    "max_batch_keys": 1,  # one key per flight: deterministic arrival order
    "max_batch_bytes": 1024,
    "expected": {
        # early detaches while flight A is still gated: no values reached it.
        "early": Expectation(
            status=STATUS_CANCELLED,
            values={},
            errors={},
            missing=("a1", "a2"),
        ),
        # late detaches *after* receiving b1, with a3 still outstanding:
        # the value it already got must be preserved, a3 stays missing.
        "late": Expectation(
            status=STATUS_CANCELLED,
            values={"b1": "vb1"},
            errors={},
            missing=("a3",),
        ),
        # steady is never affected: it must see every key and exact values.
        # One key per flight -> four arrival segments.
        "steady": Expectation(
            status=STATUS_OK,
            values={"a1": "va1", "a2": "va2", "a3": "va3", "b1": "vb1"},
            segments=4,
        ),
    },
    "script": _run_cancel,
}


# --------------------------------------------------------------------------
# Scenario 3: some keys fail at the upstream; one key is missing entirely.
# --------------------------------------------------------------------------
async def _run_partial_failures(upstream: FakeUpstream, proxy: BatchReadProxy, reports):
    result = await proxy.read(["a1", "b1", "a2", "unknown_key", "a3"])
    assert isinstance(result, ReadResult)
    reports["reader"] = CallerReport("reader", result)


SCENARIO_PARTIAL_FAILURES = {
    "name": "partial-key-failures",
    "max_batch_keys": 3,
    "max_batch_bytes": 1024,
    "broken_keys": {"b1"},
    "expected": {
        "reader": Expectation(
            status=STATUS_OK,
            values={"a1": "va1", "a2": "va2", "a3": "va3"},
            errors={
                "b1": "lookup_failed",
                "unknown_key": "not_found",
            },
            segments=2,
        )
    },
    "script": _run_partial_failures,
}


# --------------------------------------------------------------------------
# Scenario 4: a stalled streaming caller must not block other callers.
# --------------------------------------------------------------------------
async def _run_overflow(upstream: FakeUpstream, proxy: BatchReadProxy, reports):
    stalled_result: list[ReadResult] = []

    async def stalled() -> None:
        stream = await proxy.read(["a1", "a2"], stream=True, buffer_keys=1)
        # Never consume; wait until the proxy detaches us.
        while stream.status == STATUS_PENDING:
            await asyncio.sleep(0.01)
        assert stream.result is not None
        stalled_result.append(stream.result)

    stalled_task = asyncio.create_task(stalled())
    await asyncio.sleep(0.02)  # both keys arrive as one 2-key segment
    healthy = await proxy.read(["b1", "b2", "b3"])
    assert isinstance(healthy, ReadResult)
    reports["healthy"] = CallerReport("healthy", healthy)
    await stalled_task
    reports["stalled"] = CallerReport("stalled", stalled_result[0])


SCENARIO_OVERFLOW = {
    "name": "stalled-caller-isolated",
    "max_batch_keys": 3,
    "max_batch_bytes": 1024,
    "stream_buffer_keys": 1,
    "expected": {
        "healthy": Expectation(
            status=STATUS_OK,
            values={"b1": "vb1", "b2": "vb2", "b3": "vb3"},
            segments=1,
        ),
        "stalled": Expectation(
            status=STATUS_OVERFLOW,
            values={},
            errors={},
            missing=("a1", "a2"),
        ),
    },
    "script": _run_overflow,
}


SCENARIOS = [
    SCENARIO_OVERSIZE,
    SCENARIO_CANCEL,
    SCENARIO_PARTIAL_FAILURES,
    SCENARIO_OVERFLOW,
]


# --------------------------------------------------------------------------
# Scenario 5: a deadline returns only what already arrived.
# --------------------------------------------------------------------------
async def _run_deadline(upstream: FakeUpstream, proxy: BatchReadProxy, reports):
    gate_a1 = upstream.gate()
    gate_a2 = upstream.gate()
    task = asyncio.create_task(proxy.read(["a1", "a2"], timeout=0.05))
    await _wait_until(lambda: len(upstream.calls) >= 2, what="a1/a2 flights")
    upstream.release(gate_a1)  # a1 arrives; a2 stays gated past the deadline
    result = await task
    assert isinstance(result, ReadResult)
    reports["reader"] = CallerReport("reader", result)
    upstream.release(gate_a2)  # let the abandoned flight unwind


SCENARIO_DEADLINE = {
    "name": "deadline-partial",
    "max_batch_keys": 1,  # a1 and a2 fly separately, so timing is clean
    "max_batch_bytes": 1024,
    "expected": {
        "reader": Expectation(
            status="deadline_partial",
            values={"a1": "va1"},
            missing=("a2",),
        )
    },
    "script": _run_deadline,
}


# --------------------------------------------------------------------------
# Scenario 6: byte budget drives the split, and one key is too wide to send.
# --------------------------------------------------------------------------
WIDE_STORE: Mapping[str, Any] = {
    "k1": 1,
    "k2": 2,
    "k3": 3,
    "k4": 4,
    "k5": 5,
    "k6": 6,
    "this_key_is_wider_than_the_entire_byte_budget": "never",
}


async def _run_byte_limits(upstream: FakeUpstream, proxy: BatchReadProxy, reports):
    result = await proxy.read(
        ["k1", "k2", "k3", "k4", "k5", "k6",
         "this_key_is_wider_than_the_entire_byte_budget"]
    )
    assert isinstance(result, ReadResult)
    reports["reader"] = CallerReport("reader", result)


SCENARIO_BYTE_LIMITS = {
    "name": "byte-limit-split",
    "store": WIDE_STORE,
    "max_batch_keys": 10,  # key count is not the constraint here
    "max_batch_bytes": 6,  # default key size = len(bytes); 2 bytes per k-key
    "expected": {
        "reader": Expectation(
            status=STATUS_OK,
            values={"k1": 1, "k2": 2, "k3": 3, "k4": 4, "k5": 5, "k6": 6},
            errors={
                "this_key_is_wider_than_the_entire_byte_budget": (
                    "key_exceeds_upstream_max_batch_bytes"
                )
            },
            segments=3,  # k1..k6 split by the byte cap, then oversized key
        )
    },
    "script": _run_byte_limits,
}


SCENARIOS = [
    SCENARIO_OVERSIZE,
    SCENARIO_CANCEL,
    SCENARIO_PARTIAL_FAILURES,
    SCENARIO_OVERFLOW,
    SCENARIO_DEADLINE,
    SCENARIO_BYTE_LIMITS,
]

