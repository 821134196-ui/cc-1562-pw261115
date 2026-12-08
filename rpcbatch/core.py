"""Coalescing, bounded local batch-read proxy.

The proxy fronts an upstream ``read_batch(keys)`` RPC and adds:

* **Coalescing** -- concurrent callers asking for the same key share one
  upstream read.  Callers may join a batch while it is already in flight.
* **Exact splitting** -- keys waiting at dispatch time are de-duplicated and cut
  into batches that respect the upstream's key-count and byte limits.  Each
  batch takes the largest number of keys that can fit, so an oversized demand
  is split into as few batches as the limits allow.
* **Shared redistribution** -- every caller receives only the keys it asked
  for, in its own requested order, as one or more segments.
* **Bounded, non-blocking delivery** -- a streaming caller gets a bounded
  queue.  A caller that stops draining is detached with ``status="overflow"``;
  it can never block the dispatcher or other callers.
* **Deadlines and partial results** -- a caller can stop waiting at a deadline
  and take the subset that has already arrived
  (``status="deadline_partial"``).
* **Cancellation isolation** -- cancelling one caller detaches only that
  caller; an upstream flight is cancelled only when no caller needs any of its
  keys.
* **Per-key failures** -- upstream errors are surfaced per key, never as a
  whole-request failure.
"""

from __future__ import annotations

import asyncio
import itertools
from collections.abc import AsyncIterator, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

STATUS_OK = "ok"
STATUS_PENDING = "pending"
STATUS_DEADLINE_PARTIAL = "deadline_partial"
STATUS_OVERFLOW = "overflow"
STATUS_CANCELLED = "cancelled"
STATUS_ABANDONED = "abandoned"
STATUS_SHUTDOWN = "shutdown"

ERR_MISSING_FROM_UPSTREAM = "missing_from_upstream"
ERR_UPSTREAM_CANCELLED = "upstream_cancelled"
ERR_KEY_TOO_LARGE = "key_exceeds_upstream_max_batch_bytes"


class RequestRejected(ValueError):
    """Raised for a local (proxy-level) request validation failure."""


def default_key_size(key: str) -> int:
    """Request cost of a key: the bytes needed to transmit it."""
    return len(key.encode("utf-8"))


@dataclass(frozen=True)
class BatchResponse:
    """Value returned by an upstream ``read_batch`` implementation.

    Every requested key should appear in exactly one of ``values`` or
    ``errors``.  Absent keys are reported to callers as failed reads, so a
    partial upstream failure can never hang a caller.
    """

    values: Mapping[str, Any] = field(default_factory=dict)
    errors: Mapping[str, str] = field(default_factory=dict)


class Upstream(Protocol):
    max_batch_keys: int
    max_batch_bytes: int

    async def read_batch(self, keys: Sequence[str]) -> BatchResponse: ...


@dataclass(frozen=True)
class Chunk:
    """One delivered segment: a subset of one caller's requested keys."""

    keys: tuple[str, ...]
    values: Mapping[str, Any]
    errors: Mapping[str, str]


@dataclass(frozen=True)
class ReadResult:
    """Final (or partial) view of one caller's request."""

    requested: tuple[str, ...]
    values: dict[str, Any]
    errors: dict[str, str]
    missing: tuple[str, ...]
    status: str
    deliveries: tuple[Chunk, ...] = ()


def plan_batch(
    keys: Iterable[str],
    *,
    max_keys: int,
    max_bytes: int,
    seq: Mapping[str, int],
    size_of: Callable[[str], int] = default_key_size,
) -> tuple[str, ...]:
    """Choose the largest key-count subset that fits both upstream limits.

    The selected keys are returned in their original arrival (``seq``) order.
    Keys that individually exceed ``max_bytes`` are never selected (the proxy
    rejects them at submit time); selection skips over a heavy key and keeps
    considering lighter ones, which maximises the number of keys per batch.
    """
    if max_keys < 1 or max_bytes < 1:
        raise ValueError("batch limits must be positive")
    ordered = sorted(keys, key=lambda k: (size_of(k), seq[k], k))
    chosen: list[str] = []
    used = 0
    for key in ordered:
        if len(chosen) >= max_keys:
            break
        weight = size_of(key)
        if weight < 0:
            raise ValueError(f"negative key size for {key!r}")
        if used + weight > max_bytes:
            continue
        chosen.append(key)
        used += weight
    return tuple(sorted(chosen, key=lambda k: seq[k]))


@dataclass
class _Caller:
    id: int
    requested: tuple[str, ...]
    stream: bool
    buffer_keys: int | None
    out: asyncio.Queue = field(default_factory=asyncio.Queue)
    pending: set[str] = field(default_factory=set)
    values: dict[str, Any] = field(default_factory=dict)
    errors: dict[str, str] = field(default_factory=dict)
    deliveries: list[Chunk] = field(default_factory=list)
    buffered_keys: int = 0
    status: str = STATUS_PENDING
    missing: tuple[str, ...] = ()
    result: ReadResult | None = None
    deadline_task: asyncio.Task | None = None
    progress: Callable[[Chunk], None] | None = None
    done: asyncio.Event = field(default_factory=asyncio.Event)


@dataclass
class _Batch:
    id: int
    keys: tuple[str, ...]
    waiters: dict[str, set[int]]
    task: asyncio.Task | None = None
    finished: bool = False


_END = object()


class ReadStream:
    """async iterator of :class:`Chunk`, plus the eventual ``result``."""

    def __init__(self, proxy: BatchReadProxy, caller: _Caller) -> None:
        self._proxy = proxy
        self._caller = caller
        self._exhausted = False

    def __aiter__(self) -> AsyncIterator[Chunk]:
        return self._iterate()

    async def _iterate(self) -> AsyncIterator[Chunk]:
        try:
            while True:
                item = await self._caller.out.get()
                if item is _END:
                    self._exhausted = True
                    break
                chunk: Chunk = item  # type: ignore[assignment]
                self._caller.buffered_keys -= len(chunk.keys)
                yield chunk
        finally:
            self._proxy._release_stream(self._caller)

    @property
    def status(self) -> str:
        return self._caller.status

    @property
    def result(self) -> ReadResult | None:
        return self._caller.result

    async def close(self) -> None:
        """Stop the stream; unread interest is dropped.

        Declared async so callers can ``await`` it uniformly, though it does
        no I/O.
        """
        self._proxy._release_stream(self._caller)


class BatchReadProxy:
    """Local proxy that coalesces and batches reads against one upstream."""

    def __init__(
        self,
        upstream: Upstream,
        *,
        stream_buffer_keys: int = 256,
        key_size: Callable[[str], int] = default_key_size,
    ) -> None:
        max_keys = int(upstream.max_batch_keys)
        max_bytes = int(upstream.max_batch_bytes)
        if max_keys < 1 or max_bytes < 1:
            raise ValueError("upstream batch limits must be positive")
        if stream_buffer_keys < 1:
            raise ValueError("stream_buffer_keys must be >= 1")
        self._upstream = upstream
        self._max_batch_keys = max_keys
        self._max_batch_bytes = max_bytes
        self._stream_buffer_keys = stream_buffer_keys
        self._key_size = key_size

        self._callers: dict[int, _Caller] = {}
        self._ids = itertools.count(1)

        self._waiting: dict[str, set[int]] = {}
        self._seq: dict[str, int] = {}
        self._seq_ids = itertools.count()
        self._scheduled_batches: dict[int, _Batch] = {}
        self._key_to_flight: dict[str, int] = {}
        self._batch_ids = itertools.count(1)
        self._inflight: set[asyncio.Task] = set()
        self._unexpected_errors: list[BaseException] = []

        self._wake = asyncio.Event()
        self._closed = False
        self._dispatcher = asyncio.create_task(
            self._dispatch_loop(), name="batch-read-proxy-dispatcher"
        )

    # ------------------------------------------------------------------ API
    async def read(
        self,
        keys: Iterable[str],
        *,
        stream: bool = False,
        timeout: float | None = None,
        buffer_keys: int | None = None,
        on_cancel: Callable[[ReadResult], None] | None = None,
        on_progress: Callable[[Chunk], None] | None = None,
    ) -> ReadResult | ReadStream:
        """Read ``keys`` from the upstream.

        ``stream=True`` returns a :class:`ReadStream` immediately; consume it
        segment by segment.  Otherwise the call waits for completion or the
        ``timeout`` (seconds) and returns a :class:`ReadResult`, whose
        ``status`` is ``deadline_partial`` when only part arrived in time.

        ``on_cancel`` (optional) receives the frozen partial result when the
        calling task is cancelled, before ``CancelledError`` propagates.
        ``on_progress`` (optional) receives every delivered segment.
        """
        caller = self._submit(
            keys,
            stream=stream,
            timeout=timeout,
            buffer_keys=buffer_keys,
            on_progress=on_progress,
        )
        if stream:
            return ReadStream(self, caller)
        try:
            return await self._collect(caller)
        except asyncio.CancelledError:
            result = self._seal(caller, STATUS_CANCELLED)
            if (
                on_cancel is not None
                and result is not None
                and result.status == STATUS_CANCELLED
            ):
                on_cancel(result)
            raise

    async def aclose(self) -> None:
        """Cancel all flights and detach every pending caller."""
        if self._closed:
            return
        self._closed = True
        self._wake.set()
        for caller in list(self._callers.values()):
            self._seal(caller, STATUS_SHUTDOWN)
        for batch in list(self._scheduled_batches.values()):
            if batch.task is not None and not batch.task.done():
                batch.task.cancel()
        if not self._dispatcher.done():
            self._dispatcher.cancel()
        tasks = [t for t in self._inflight if not t.done()]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.gather(self._dispatcher, return_exceptions=True)

    @property
    def unexpected_errors(self) -> tuple[BaseException, ...]:
        return tuple(self._unexpected_errors)

    # --------------------------------------------------------------- submit
    def _submit(
        self,
        keys: Iterable[str],
        *,
        stream: bool,
        timeout: float | None,
        buffer_keys: int | None,
        on_progress: Callable[[Chunk], None] | None = None,
    ) -> _Caller:
        if self._closed:
            raise RequestRejected("proxy is closed")
        if timeout is not None and timeout < 0:
            raise RequestRejected("timeout must be >= 0")
        if buffer_keys is not None and buffer_keys < 1:
            raise RequestRejected("buffer_keys must be >= 1 or None")
        key_list = list(keys)
        for key in key_list:
            if not isinstance(key, str):
                raise RequestRejected(f"keys must be str, got {type(key).__name__}")
        requested = tuple(dict.fromkeys(key_list))  # de-duplicate, keep order
        if stream:
            limit = self._stream_buffer_keys if buffer_keys is None else buffer_keys
        else:
            # A non-stream caller has nowhere to drain to except its result,
            # so its queue is not user-paced; no overflow budget applies.
            limit = None

        caller = _Caller(
            id=next(self._ids),
            requested=requested,
            stream=stream,
            buffer_keys=limit,
            progress=on_progress,
        )
        caller.pending.update(requested)
        self._callers[caller.id] = caller

        if timeout is not None:
            caller.deadline_task = asyncio.create_task(
                self._deadline_after(caller, timeout),
                name=f"batch-read-deadline-{caller.id}",
            )

        oversized: dict[str, str] = {}
        for key in requested:
            if self._key_size(key) > self._max_batch_bytes:
                oversized[key] = ERR_KEY_TOO_LARGE
                continue
            flight = self._key_to_flight.get(key)
            if flight is not None:
                batch = self._scheduled_batches[flight]
                batch.waiters.setdefault(key, set()).add(caller.id)
            else:
                waiters = self._waiting.get(key)
                if waiters is None:
                    waiters = set()
                    self._waiting[key] = waiters
                    self._seq[key] = next(self._seq_ids)
                waiters.add(caller.id)
                self._wake.set()

        if oversized:
            self._deliver(caller, {}, oversized)
        if not caller.pending and caller.status == STATUS_PENDING:
            self._seal(caller, STATUS_OK)
        return caller

    # -------------------------------------------------------------- collect
    async def _collect(self, caller: _Caller) -> ReadResult:
        await caller.done.wait()
        if caller.result is None:  # defensive; every path seals
            self._seal(caller, STATUS_OK)
        assert caller.result is not None
        return caller.result

    async def _deadline_after(self, caller: _Caller, delay: float) -> None:
        try:
            await asyncio.sleep(delay)
        except asyncio.CancelledError:
            return
        if caller.status != STATUS_PENDING:
            return
        status = STATUS_DEADLINE_PARTIAL if caller.pending else STATUS_OK
        self._seal(caller, status)

    def _release_stream(self, caller: _Caller) -> None:
        if caller.status == STATUS_PENDING:
            self._seal(caller, STATUS_ABANDONED)
        self._callers.pop(caller.id, None)

    # -------------------------------------------------------------- delivery
    def _deliver(
        self,
        caller: _Caller,
        values: Mapping[str, Any],
        errors: Mapping[str, str],
    ) -> None:
        """Hand one segment of resolved keys to a caller, if still pending."""
        if caller.status != STATUS_PENDING:
            return
        resolved = [
            key
            for key in caller.requested
            if key in caller.pending and (key in values or key in errors)
        ]
        if not resolved:
            return
        if caller.buffer_keys is not None:
            # Streaming caller: respect its bounded retention budget.  Every
            # delivered key occupies a queue slot, so count all of them --
            # an over-budget caller is detached here; nobody else waits on it.
            if caller.buffered_keys + len(resolved) > caller.buffer_keys:
                self._seal(caller, STATUS_OVERFLOW)
                return
            caller.buffered_keys += len(resolved)

        chunk_values = {key: values[key] for key in resolved if key in values}
        chunk_errors = {key: errors[key] for key in resolved if key in errors}
        chunk = Chunk(keys=tuple(resolved), values=chunk_values, errors=chunk_errors)
        caller.values.update(chunk_values)
        caller.errors.update(chunk_errors)
        caller.pending.difference_update(resolved)
        caller.deliveries.append(chunk)
        if caller.stream:
            caller.out.put_nowait(chunk)
        elif caller.progress is not None:
            caller.progress(chunk)

    def _seal(self, caller: _Caller, status: str) -> ReadResult | None:
        """Freeze a caller: drop all upstream interest and publish its result."""
        if caller.status != STATUS_PENDING:
            return caller.result
        caller.status = status
        caller.missing = tuple(
            key
            for key in caller.requested
            if key not in caller.values and key not in caller.errors
        )
        caller.result = ReadResult(
            requested=caller.requested,
            values=dict(caller.values),
            errors=dict(caller.errors),
            missing=caller.missing,
            status=status,
            deliveries=tuple(caller.deliveries),
        )
        task = caller.deadline_task
        if task is not None and task is not asyncio.current_task():
            task.cancel()
        self._drop_interest(caller)
        if caller.stream:
            caller.out.put_nowait(_END)
        caller.done.set()
        self._callers.pop(caller.id, None)
        return caller.result

    def _drop_interest(self, caller: _Caller) -> None:
        """Remove a caller from every waiting set / flight waiter map."""
        for key in caller.pending:
            waiters = self._waiting.get(key)
            if waiters is not None:
                waiters.discard(caller.id)
                if not waiters:
                    del self._waiting[key]
                    self._seq.pop(key, None)
            batch_id = self._key_to_flight.get(key)
            if batch_id is None:
                continue
            batch = self._scheduled_batches.get(batch_id)
            if batch is None:
                continue
            key_waiters = batch.waiters.get(key)
            if key_waiters is not None:
                key_waiters.discard(caller.id)
                if not key_waiters:
                    del batch.waiters[key]
            if not batch.waiters:
                # No caller needs this flight any more: free the upstream and
                # release the keys so new requests form a fresh flight.
                self._abandon_batch(batch)
        caller.pending.clear()

    def _abandon_batch(self, batch: _Batch) -> None:
        if batch.finished:
            return
        batch.finished = True
        self._scheduled_batches.pop(batch.id, None)
        for key in batch.keys:
            if self._key_to_flight.get(key) == batch.id:
                del self._key_to_flight[key]
        batch.waiters.clear()
        if batch.task is not None and not batch.task.done():
            batch.task.cancel()

    # ------------------------------------------------------------ dispatching
    async def _dispatch_loop(self) -> None:
        while not self._closed:
            await self._wake.wait()
            self._wake.clear()
            try:
                self._plan_batches()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # never let the dispatcher die silently
                self._unexpected_errors.append(exc)

    def _plan_batches(self) -> None:
        while self._waiting:
            keys = plan_batch(
                self._waiting.keys(),
                max_keys=self._max_batch_keys,
                max_bytes=self._max_batch_bytes,
                seq=self._seq,
                size_of=self._key_size,
            )
            if not keys:
                return  # oversized keys are rejected at submit; defensive
            batch_id = next(self._batch_ids)
            waiters = {key: set(self._waiting[key]) for key in keys}
            batch = _Batch(id=batch_id, keys=keys, waiters=waiters)
            self._scheduled_batches[batch_id] = batch
            for key in keys:
                del self._waiting[key]
                del self._seq[key]
                self._key_to_flight[key] = batch_id
            task = asyncio.create_task(
                self._execute(batch), name=f"batch-read-upstream-{batch_id}"
            )
            batch.task = task
            self._inflight.add(task)
            task.add_done_callback(self._inflight.discard)

    async def _execute(self, batch: _Batch) -> None:
        values: dict[str, Any]
        errors: dict[str, str]
        try:
            response = await self._upstream.read_batch(list(batch.keys))
            values = dict(response.values or {})
            errors = dict(response.errors or {})
            for key in batch.keys:
                if key not in values and key not in errors:
                    errors[key] = ERR_MISSING_FROM_UPSTREAM
        except asyncio.CancelledError:
            # Owned by the proxy: all remaining waiters get a per-key error.
            values, errors = {}, {key: ERR_UPSTREAM_CANCELLED for key in batch.keys}
        except Exception as exc:  # upstream failure is a per-key failure
            values, errors = {}, {
                key: f"upstream_error: {exc}" for key in batch.keys
            }
        self._finish_batch(batch, values, errors)

    def _finish_batch(
        self,
        batch: _Batch,
        values: Mapping[str, Any],
        errors: Mapping[str, str],
    ) -> None:
        if batch.finished:
            return
        batch.finished = True
        per_caller: dict[int, tuple[dict[str, Any], dict[str, str]]] = {}
        for key, caller_ids in list(batch.waiters.items()):
            for caller_id in caller_ids:
                caller = self._callers.get(caller_id)
                if caller is None or key not in caller.pending:
                    continue
                caller_values, caller_errors = per_caller.setdefault(
                    caller_id, ({}, {})
                )
                if key in values:
                    caller_values[key] = values[key]
                else:
                    caller_errors[key] = errors.get(key, ERR_MISSING_FROM_UPSTREAM)
        batch.waiters.clear()
        self._scheduled_batches.pop(batch.id, None)
        for key in batch.keys:
            if self._key_to_flight.get(key) == batch.id:
                del self._key_to_flight[key]
        for caller_id, (caller_values, caller_errors) in per_caller.items():
            caller = self._callers.get(caller_id)
            if caller is None:
                continue
            self._deliver(caller, caller_values, caller_errors)
            if not caller.pending:
                self._seal(caller, STATUS_OK)
