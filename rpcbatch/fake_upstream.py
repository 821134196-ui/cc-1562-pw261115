"""Deterministic in-memory upstream used by the replay checker and tests."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from .core import BatchResponse


@dataclass(frozen=True)
class GatedBatch:
    """One upstream call, observed and left waiting for the test to release."""

    call_no: int
    keys: tuple[str, ...]


class FakeUpstream:
    """Upstream whose individual flights can be held, failed, or partial.

    Every call is recorded; a call's completion can be gated so a test can
    exercise coalescing, cancellation, and overflow deterministically.
    """

    def __init__(
        self,
        store: Mapping[str, object],
        *,
        max_batch_keys: int = 4,
        max_batch_bytes: int = 1024,
        broken_keys: set[str] | frozenset[str] = frozenset(),
        latency: float = 0.0,
    ) -> None:
        self.store = dict(store)
        self.max_batch_keys = max_batch_keys
        self.max_batch_bytes = max_batch_bytes
        self.broken_keys = set(broken_keys)
        self.latency = latency
        self.calls: list[GatedBatch] = []
        self.active_calls = 0
        self.cancelled_calls = 0
        self._pending_gates: list[object] = []

    # -------------------------------------------------------------- control
    def gate(self) -> object:
        """Queue a gate; the next upstream call waits on it before returning."""
        import asyncio

        gate = asyncio.Event()
        self._pending_gates.append(gate)
        assert len(self._pending_gates) <= 8, "gate queue desynchronised"
        return gate

    def release(self, gate: object) -> None:
        gate.set()  # type: ignore[attr-defined]

    @property
    def call_count(self) -> int:
        return len(self.calls)

    def keys_sent(self) -> list[tuple[str, ...]]:
        return [call.keys for call in self.calls]

    def all_keys_sent(self) -> set[str]:
        return {key for call in self.calls for key in call.keys}

    # --------------------------------------------------------------- upstream
    async def read_batch(self, keys: Sequence[str]) -> BatchResponse:
        import asyncio

        keys = tuple(keys)
        call = GatedBatch(call_no=len(self.calls) + 1, keys=keys)
        self.calls.append(call)
        gate = self._pending_gates.pop(0) if self._pending_gates else None
        self.active_calls += 1
        try:
            if self.latency:
                await asyncio.sleep(self.latency)
            if gate is not None:
                await gate.wait()  # type: ignore[attr-defined]
            if len(keys) > self.max_batch_keys:
                return BatchResponse(
                    values={},
                    errors={key: "too_many_keys" for key in keys},
                )
            values = {}
            errors = {}
            for key in keys:
                if key in self.broken_keys:
                    errors[key] = "lookup_failed"
                elif key in self.store:
                    values[key] = self.store[key]
                else:
                    errors[key] = "not_found"
            return BatchResponse(values=values, errors=errors)
        except asyncio.CancelledError:
            self.cancelled_calls += 1
            raise
        finally:
            self.active_calls -= 1
