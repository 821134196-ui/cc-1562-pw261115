"""Tests for the coalescing batch-read proxy (stdlib unittest, no pytest)."""

from __future__ import annotations

import asyncio
import unittest

from rpcbatch.core import (
    STATUS_ABANDONED,
    STATUS_CANCELLED,
    STATUS_DEADLINE_PARTIAL,
    STATUS_OK,
    STATUS_OVERFLOW,
    BatchReadProxy,
    ReadResult,
    RequestRejected,
    plan_batch,
)
from rpcbatch.scenarios import (
    SCENARIO_BYTE_LIMITS,
    SCENARIO_CANCEL,
    SCENARIO_DEADLINE,
    SCENARIO_OVERFLOW,
    SCENARIO_OVERSIZE,
    SCENARIO_PARTIAL_FAILURES,
    Replay,
)
from rpcbatch.fake_upstream import FakeUpstream


async def _wait_until(predicate, *, what: str, limit: int = 5000) -> None:
    for _ in range(limit):
        if predicate():
            return
        await asyncio.sleep(0)
    raise AssertionError(f"timed out waiting for {what}")


def run(coro):
    return asyncio.run(coro)


class PlanBatchTests(unittest.TestCase):
    def test_respects_key_count(self) -> None:
        keys = ["k1", "k2", "k3", "k4"]
        seq = {k: i for i, k in enumerate(keys)}
        picked = plan_batch(keys, max_keys=2, max_bytes=100, seq=seq)
        self.assertEqual(picked, ("k1", "k2"))

    def test_respects_byte_budget(self) -> None:
        keys = ["k1", "k2", "k3", "k4"]
        seq = {k: i for i, k in enumerate(keys)}
        picked = plan_batch(keys, max_keys=10, max_bytes=6, seq=seq)
        self.assertEqual(picked, ("k1", "k2", "k3"))  # 3 x 2 bytes

    def test_skips_heavy_key_to_keep_count_high(self) -> None:
        seq = {"long": 0, "k1": 1, "k2": 2}
        picked = plan_batch(
            ["long", "k1", "k2"],
            max_keys=2,
            max_bytes=4,
            seq=seq,
            size_of=len,
        )
        # "long" alone would block a 2-key batch; skip it for k1 + k2.
        self.assertEqual(picked, ("k1", "k2"))

    def test_preserves_arrival_order(self) -> None:
        seq = {"c": 2, "a": 0, "b": 1}
        picked = plan_batch(["c", "a", "b"], max_keys=3, max_bytes=99, seq=seq)
        self.assertEqual(picked, ("a", "b", "c"))


class ProxyBehaviourTests(unittest.TestCase):
    def _proxy(self, upstream: FakeUpstream, **kwargs) -> BatchReadProxy:
        return BatchReadProxy(upstream, **kwargs)

    def test_coalesces_duplicate_keys_across_callers(self) -> None:
        async def body() -> None:
            upstream = FakeUpstream({"a": "1", "b": "2"}, max_batch_keys=8)
            proxy = self._proxy(upstream)
            try:
                r1, r2 = await asyncio.gather(
                    proxy.read(["a", "b"]), proxy.read(["a"])
                )
                self.assertEqual(r1.values, {"a": "1", "b": "2"})
                self.assertEqual(r2.values, {"a": "1"})
                self.assertEqual(upstream.keys_sent(), [("a", "b")])
            finally:
                await proxy.aclose()

        run(body())

    def test_duplicate_keys_in_one_request_read_once(self) -> None:
        async def body() -> None:
            upstream = FakeUpstream({"a": "1"}, max_batch_keys=8)
            proxy = self._proxy(upstream)
            try:
                result = await proxy.read(["a", "a", "a"])
                self.assertEqual(result.requested, ("a",))
                self.assertEqual(upstream.keys_sent(), [("a",)])
            finally:
                await proxy.aclose()

        run(body())

    def test_join_in_flight_batch(self) -> None:
        async def body() -> None:
            upstream = FakeUpstream(
                {"a": "1", "b": "2", "c": "3"}, max_batch_keys=1
            )
            gate = upstream.gate()
            proxy = self._proxy(upstream)
            try:
                first = asyncio.create_task(proxy.read(["a"]))
                await _wait_until(lambda: upstream.calls, what="first flight")
                upstream.release(gate)
                second = await proxy.read(["a"])
                self.assertEqual(first.result().values, {"a": "1"})
                self.assertEqual(second.values, {"a": "1"})
            finally:
                await proxy.aclose()

        run(body())

    def test_upstream_absent_key_is_error_not_hang(self) -> None:
        async def body() -> None:
            upstream = FakeUpstream({"a": "1"}, max_batch_keys=4)
            proxy = self._proxy(upstream)
            try:
                result = await proxy.read(["a", "gone"])
                self.assertEqual(result.values, {"a": "1"})
                self.assertIn("gone", result.errors)
                self.assertEqual(result.status, STATUS_OK)
            finally:
                await proxy.aclose()

        run(body())

    def test_negative_timeout_rejected(self) -> None:
        async def body() -> None:
            upstream = FakeUpstream({"a": "1"})
            proxy = self._proxy(upstream)
            try:
                with self.assertRaises(RequestRejected):
                    await proxy.read(["a"], timeout=-1)
            finally:
                await proxy.aclose()

        run(body())

    def test_proxy_closed_rejects_new_requests(self) -> None:
        async def body() -> None:
            upstream = FakeUpstream({"a": "1"})
            proxy = self._proxy(upstream)
            await proxy.aclose()
            with self.assertRaises(RequestRejected):
                await proxy.read(["a"])

        run(body())

    def test_empty_request_completes_immediately(self) -> None:
        async def body() -> None:
            upstream = FakeUpstream({"a": "1"})
            proxy = self._proxy(upstream)
            try:
                result = await proxy.read([])
                self.assertEqual(result.status, STATUS_OK)
                self.assertEqual(result.requested, ())
                self.assertEqual(upstream.calls, [])
            finally:
                await proxy.aclose()

        run(body())

    def test_streaming_consumer_receives_all_segments(self) -> None:
        async def body() -> None:
            upstream = FakeUpstream(
                {"a": "1", "b": "2", "c": "3", "d": "4"}, max_batch_keys=2
            )
            proxy = self._proxy(upstream, stream_buffer_keys=10)
            try:
                stream = await proxy.read(["a", "b", "c", "d"], stream=True)
                got = [chunk async for chunk in stream]
                values = {}
                for chunk in got:
                    values.update(chunk.values)
                self.assertEqual(values, {"a": "1", "b": "2", "c": "3", "d": "4"})
                self.assertEqual(stream.status, STATUS_OK)
            finally:
                await proxy.aclose()

        run(body())

    def test_stream_abandoned_midway_reports_partial(self) -> None:
        async def body() -> None:
            upstream = FakeUpstream({"a": "1", "b": "2"}, max_batch_keys=1)
            gate_a, gate_b = upstream.gate(), upstream.gate()
            proxy = self._proxy(upstream, stream_buffer_keys=10)
            try:
                stream = await proxy.read(["a", "b"], stream=True)
                await _wait_until(
                    lambda: len(upstream.calls) >= 2, what="a/b flights"
                )
                upstream.release(gate_a)  # a lands, b stays in flight
                iterator = stream.__aiter__()
                first = await iterator.__anext__()
                self.assertEqual(first.values, {"a": "1"})
                await stream.close()
                self.assertEqual(stream.status, STATUS_ABANDONED)
                self.assertEqual(stream.result.values, {"a": "1"})  # type: ignore[union-attr]
                self.assertEqual(stream.result.missing, ("b",))  # type: ignore[union-attr]
                upstream.release(gate_b)
            finally:
                await proxy.aclose()

        run(body())


        async def body() -> None:
            upstream = FakeUpstream({"a": "1", "b": "2"}, max_batch_keys=1)
            proxy = self._proxy(upstream)
            try:
                await asyncio.gather(
                    proxy.read(["a", "b"]),
                    proxy.read(["b"]),
                    proxy.read(["a"]),
                )
                self.assertEqual(proxy.unexpected_errors, ())
            finally:
                await proxy.aclose()

        run(body())


class ReplayScenarioTests(unittest.TestCase):
    def _assert_scenario(self, scenario) -> None:
        reports, problems = run(Replay(scenario).run())
        self.assertTrue(reports, "scenario produced no caller reports")
        self.assertEqual(problems, [], "\n".join(problems))

    def test_oversize_split(self) -> None:
        self._assert_scenario(SCENARIO_OVERSIZE)

    def test_two_cancel_timings(self) -> None:
        self._assert_scenario(SCENARIO_CANCEL)

    def test_partial_key_failures(self) -> None:
        self._assert_scenario(SCENARIO_PARTIAL_FAILURES)

    def test_stalled_caller_isolated(self) -> None:
        self._assert_scenario(SCENARIO_OVERFLOW)

    def test_deadline_partial(self) -> None:
        self._assert_scenario(SCENARIO_DEADLINE)

    def test_byte_limit_split(self) -> None:
        self._assert_scenario(SCENARIO_BYTE_LIMITS)


class StatusConstantTests(unittest.TestCase):
    def test_expected_statuses_are_distinct(self) -> None:
        self.assertEqual(
            {
                STATUS_OK,
                STATUS_CANCELLED,
                STATUS_OVERFLOW,
                STATUS_DEADLINE_PARTIAL,
            },
            {"ok", "cancelled", "overflow", "deadline_partial"},
        )


if __name__ == "__main__":
    unittest.main()
