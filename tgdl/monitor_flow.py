"""Cooperative, in-process monitor transfer pause and aggregate bandwidth control.

The controls run on the Telethon asyncio loop. The GUI publishes validated
numeric settings; it never manipulates asyncio events from the Tk thread.
"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from collections.abc import Callable

from tgdl.auto_throttle import MonitorAutoThrottle
from tgdl.download_window import DownloadWindows
from tgdl.media_idle import MediaIdle, MediaIdleTimeout
from tgdl.media_reference import REFERENCE_ERRORS, DocumentReference
from tgdl.media_transport import current_file_transport
from tgdl.monitor_rpc import MEDIA_WAIT_ERRORS, MediaFetchTimeout, exhausted_block, parallel_media_waits
from tgdl.chunk_io import ChunkWriteError, ChunkWriter
from tgdl.chunked import (
    CHUNK_IDLE_TIMEOUT, CHUNK_RETRIES, ChunkDownloadStalled, REQUEST_BYTES,
    aligned_stream_limit, await_parallel_lanes, checked_block_size, close_chunk_stream,
)
from tgdl.temp_cleanup import prepare_staging_file, run_staging_write

# Keep the earlier 4 MiB maximum region (now 32 requests) so large files
# do not create four times as many iterators or borrow/return cycles.
WINDOW_BYTES = 4 * 1024 * 1024


def _window_span(size: int, lanes: int = 8) -> int:
    # Legacy/custom flow: distribute small files over the available lanes.
    blocks = (size + REQUEST_BYTES - 1) // REQUEST_BYTES
    return min(WINDOW_BYTES, max(1, blocks // lanes) * REQUEST_BYTES)


def _balanced_regions(size: int, lanes: int) -> tuple[int, int]:
    """Uniform whole blocks across enough complete waves of logical lanes.

    A fixed 4MiB region can otherwise leave a final 2MiB range on just one
    lane of a large file, serially fetching all sixteen 128KiB blocks at
    high RTT. Plan lazily, within the same 4MiB bound; no huge region list.
    """
    blocks = (size + REQUEST_BYTES - 1) // REQUEST_BYTES
    max_blocks = max(1, WINDOW_BYTES // REQUEST_BYTES)
    needed = (blocks + max_blocks - 1) // max_blocks
    waves = (needed + lanes - 1) // lanes
    regions = min(blocks, max(1, waves) * lanes)
    return divmod(blocks, regions)


class MonitorPause:
    """Pause at completed byte boundaries without cancelling or deleting files.

    Acknowledgement means every registered transfer lane is at a checkpoint.
    All lanes are resumed before the monitor worker shuts down.
    """

    def __init__(self) -> None:
        self._resume = asyncio.Event()
        self._resume.set()
        self._requested = asyncio.Event()
        self._stopped = asyncio.Event()
        self._lanes = 0
        self._waiting = 0

    @property
    def requested(self) -> bool:
        return not self._resume.is_set()

    @property
    def suspended(self) -> bool:
        return self.requested and self._stopped.is_set()

    @property
    def in_transfer(self) -> bool:
        """At least one media lane is registered (not metadata or final copy)."""
        return self._lanes > 0

    @property
    def safely_suspended(self) -> bool:
        """A real byte checkpoint, not the vacuous zero-lane acknowledgement."""
        return self.in_transfer and self.suspended

    def _sync(self) -> None:
        if self.requested and self._waiting >= self._lanes:
            self._stopped.set()
        else:
            self._stopped.clear()

    def register(self) -> None:
        self._lanes += 1
        self._sync()

    def unregister(self) -> None:
        self._lanes -= 1
        self._sync()

    def pause(self) -> None:
        self._resume.clear()
        self._requested.set()
        self._sync()

    def resume(self) -> None:
        self._resume.set()
        self._requested.clear()
        self._sync()

    async def wait_requested(self) -> None:
        await self._requested.wait()

    async def wait_suspended(self) -> None:
        await self._stopped.wait()

    async def checkpoint(self) -> None:
        if not self.requested:
            return
        self._waiting += 1
        self._sync()
        try:
            await self._resume.wait()
        finally:
            self._waiting -= 1
            self._sync()


class SharedSpeedLimiter:
    """Aggregate receive rate for all monitored media, in bytes per second.

    A shared token bucket prevents independent file workers each consuming the
    full configured budget. Settings can change during an await; wake-ups are
    bounded to 100 ms. Zero means unlimited. Per-chunk MTProto bursts remain
    possible: this controls average received throughput, not the server cap.
    """

    def __init__(self, bytes_per_second: float = 0.0) -> None:
        self.bytes_per_second = max(0.0, float(bytes_per_second))
        self._tokens = 0.0
        self._updated = time.monotonic()
        self._previous_limit = self.bytes_per_second
        self._lock = asyncio.Lock()
        self.auto_throttle: MonitorAutoThrottle | None = None
        self.download_windows = DownloadWindows()

    def bind_auto_throttle(self, *, log: Callable[[str], None]) -> MonitorAutoThrottle:
        """One ephemeral policy per account dispatcher, shared across its file lanes."""
        self.auto_throttle = MonitorAutoThrottle(self, log=log)
        return self.auto_throttle

    async def consume(self, amount: int, pause: MonitorPause | None = None) -> None:
        if amount <= 0:
            return
        while True:
            if pause is not None:
                await pause.checkpoint()
            async with self._lock:
                now = time.monotonic()
                limit = max(0.0, self.bytes_per_second)
                if limit == 0:
                    self._previous_limit = limit
                    self._updated = now
                    self._tokens = 0.0
                    return
                burst = max(512 * 1024, limit / 4)
                if self._previous_limit != limit:
                    self._tokens = min(self._tokens, burst)
                    self._previous_limit = limit
                    self._updated = now
                self._tokens = min(burst, self._tokens + (now - self._updated) * limit)
                self._updated = now
                if self._tokens >= amount:
                    self._tokens -= amount
                    return
                delay = (amount - self._tokens) / limit
            policy = self.auto_throttle
            generation = policy.generation if policy and policy.enabled else None
            await asyncio.sleep(min(0.1, max(0.01, delay)))
            if (generation is not None and policy.enabled and policy.generation == generation
                    and not (pause and pause.requested)):
                # Paid token-bucket time for bytes actually received, not a
                # scan, a Telethon retry, or an arbitrary idle gap. Concurrent
                # lanes share one clock and the governor unions their spans.
                policy.on_paced(now, time.monotonic())


@dataclass
class MonitorFlow:
    pause: MonitorPause
    limiter: SharedSpeedLimiter
    chunks: Callable[[], int]
    tdln_chunks: Callable[[], int] | None = None

    def external_chunks(self) -> int:
        return self.tdln_chunks() if self.tdln_chunks is not None else self.chunks()


async def monitor_download_document(
    client: object,
    document: object,
    output: Path,
    flow: MonitorFlow,
    *,
    on_bytes: Callable[[int], None] | None = None,
    before_request: Callable[[], None] | None = None,
    reference: DocumentReference | None = None,
) -> Path:
    """Download a document with independently placed windows of up to 4 MiB.

    Native logical lanes allow bounded backpressure while the account's
    actual request gate owns network admission. Custom flows keep their
    configured lane cap. Each window is exclusively owned by one task; within
    we check pause/rate at each Telegram block. A reduced lane limit returns
    unfinished aligned ranges to a shared queue after the current block, so
    the remaining active lanes can finish them without discarding bytes.
    The shared pause is cooperative and does not destroy partially received
    data. The parent temp directory remains owned by the caller.
    """
    size = int(getattr(document, "size"))
    if size <= 0:
        raise ValueError("Document size must be positive")
    output = Path(output)
    await run_staging_write(prepare_staging_file, output, size, path=output)
    writer = ChunkWriter(output, retries=CHUNK_RETRIES)
    scope = current_file_transport(client)
    shared_window = getattr(client, "_tgdl_transport", None) is not None and scope is not None
    lanes = scope.lanes((size + REQUEST_BYTES - 1) // REQUEST_BYTES) if shared_window else 8
    span = _window_span(size)
    region_blocks, extra_regions = _balanced_regions(size, lanes) if shared_window else (0, 0)
    region_index = 0
    next_window = 0
    # Start, end, and how often the server already failed the block at start:
    # a lane that takes over does not begin to count again.
    returned_ranges: deque[tuple[int, int, int]] = deque()
    in_flight = 0
    changed = asyncio.Event()
    dc = getattr(document, "dc_id", None)

    def limits():
        policy = flow.limiter.auto_throttle
        if shared_window:
            # The shared network arbiter is the only native feedback window.
            # A stricter existing monitor governor still bounds this file.
            cap = scope.ceiling()
            if policy is not None and policy.enabled:
                cap = min(cap, policy.effective_chunks)
            # Do not repartition a file on an upgrade. A downgrade returns
            # unfinished suffixes under the new live account ceiling.
            logical_cap = min(lanes, cap)
            return logical_cap, None, logical_cap
        cap = flow.chunks()
        if policy is None or not policy.enabled or not isinstance(dc, int) or dc <= 0:
            return cap, None, cap
        window = flow.limiter.download_windows.get(client, dc, policy.generation)
        return (window.effective(cap), window, cap) if window is not None else (cap, None, cap)

    def notify():
        nonlocal changed
        changed.set()
        changed = asyncio.Event()

    async def worker(lane: int) -> None:
        nonlocal next_window, in_flight, region_index
        resumed = False
        while True:
            if next_window >= size and not returned_ranges and not in_flight:
                return
            if next_window >= size and not returned_ranges:
                # Only an owner can return a suffix or finish. No polling
                # here: the final completed range should wake us immediately.
                await changed.wait()
                continue
            if lane >= limits()[0]:
                # A slower lane may still return an unfinished range when
                # the limit drops. Do not let its replacement exit early.
                # Manual caps can also change from the GUI; no event belongs
                # to that callback. Keep the pre-existing 100 ms upper bound
                # for the next lane; starting, it wakes the ones after it.
                if lane > limits()[0]:
                    await changed.wait()
                    resumed = True
                    continue
                try:
                    await asyncio.wait_for(changed.wait(), timeout=0.1)
                except asyncio.TimeoutError:
                    pass
                resumed = True
                continue
            if resumed:
                resumed = False
                notify()
            owns_window = False
            flow.pause.register()
            try:
                await flow.pause.checkpoint()
                if lane >= limits()[0]:
                    continue
                server_failures = 0  # In a row, at the current position.
                if returned_ranges:
                    start, end, server_failures = returned_ranges.popleft()
                else:
                    start = next_window
                    if start >= size:
                        continue
                    if shared_window:
                        count = region_blocks + int(region_index < extra_regions)
                        end = min(size, start + count * REQUEST_BYTES)
                        region_index += 1
                    else:
                        end = min(size, start + span)
                    next_window = end
                in_flight += 1
                owns_window = True
                position = start
                handed_off = False
                attempt = 0
                while position < end:
                    stream = None
                    iterator = None
                    used = None
                    expired = None

                    async def next_block():
                        nonlocal stream, iterator, used
                        # wait_for may schedule a separate task. Check there,
                        # immediately before creating or advancing the stream.
                        if before_request is not None:
                            before_request()
                        if stream is None:
                            used = getattr(document, "file_reference", None)
                            stream = client.iter_download(
                                document, offset=position,
                                limit=aligned_stream_limit(position, end, REQUEST_BYTES),
                                chunk_size=REQUEST_BYTES, request_size=REQUEST_BYTES,
                                file_size=size,
                            )
                            iterator = aiter(stream)
                        try:
                            return await anext(iterator)
                        except MEDIA_WAIT_ERRORS as wait:
                            observed_waits.observe_raised(wait)
                            raise

                    try:
                        while position < end:
                            await flow.pause.checkpoint()
                            if lane >= limits()[0]:
                                returned_ranges.appendleft((position, end, server_failures))
                                handed_off = True
                                break
                            try:
                                # Only clock the next network block. Telethon can
                                # receive a short server wait late in the block;
                                # don't consume a chunk retry while honoring it.
                                idle = MediaIdle(client, CHUNK_IDLE_TIMEOUT)
                                allowed, sample, ceiling = limits()
                                # Probe upward only with available work and when
                                # existing lanes are busy. Tiny serial windows
                                # cannot establish a higher useful lane budget.
                                saturated = in_flight >= allowed and (
                                    next_window < size or bool(returned_ranges)
                                )
                                epoch = sample.epoch if sample is not None else 0
                                started = time.monotonic()
                                try:
                                    block = await idle.run(next_block())
                                except (MediaFetchTimeout, ConnectionError, TimeoutError):
                                    active, current, _ = limits()
                                    # DiagnosticTelegramClient wraps exhausted
                                    # media RPC timeouts in MediaFetchTimeout.
                                    # Observe it here; the same exception still
                                    # reaches the retry policy below.
                                    if (sample is not None and current is sample
                                            and not idle.server_wait_until
                                            and sample.stall(epoch, min(allowed, active), time.monotonic())):
                                        notify()
                                    raise
                            except StopAsyncIteration as exc:
                                raise ChunkDownloadStalled(
                                    f"Monitor window {start}:{end} ended at {position}"
                                ) from exc
                            count = checked_block_size(block, end - position, REQUEST_BYTES)
                            # Ignore server-directed sleeps. Measure only the
                            # network await, never the writer or local pacing.
                            finished = time.monotonic()
                            _, current, current_ceiling = limits()
                            if (sample is not None and saturated and current is sample
                                    and not idle.server_wait_until and count == REQUEST_BYTES
                                    and sample.success(epoch, min(ceiling, current_ceiling),
                                                       finished - started, finished, count)):
                                notify()
                            await writer.commit(position, memoryview(block)[:count])
                            position += count
                            server_failures = 0
                            await flow.limiter.consume(count, pause=flow.pause)
                            if on_bytes:
                                on_bytes(count)
                    except ChunkWriteError:
                        raise
                    except REFERENCE_ERRORS as exc:
                        if reference is None:
                            raise
                        expired = exc
                    except (TimeoutError, OSError, ChunkDownloadStalled, MediaIdleTimeout) as exc:
                        if attempt >= CHUNK_RETRIES:
                            raise ChunkDownloadStalled(
                                f"Monitor window {start}:{end} stalled at {position}"
                            ) from exc
                        attempt += 1
                        await asyncio.sleep(min(2 ** (attempt - 1), 8))
                    except ValueError as exc:
                        # Only this block failed: keep the file and repeat it.
                        # A lasting failure reaches the file retry policy as
                        # the same exception, not as an ordinary fallback.
                        if not exhausted_block(exc) or server_failures >= CHUNK_RETRIES:
                            raise
                        server_failures += 1
                        await asyncio.sleep(min(2 ** (server_failures - 1), 8))
                    finally:
                        await close_chunk_stream(stream)
                    if handed_off:
                        break
                    if expired is not None:
                        # Continue this window at the same position, without
                        # spending a retry, once the reference is renewed.
                        await reference.renew(used, expired)
                if position != end and not handed_off:
                    raise ChunkDownloadStalled(f"Incomplete monitor window {position} != {end}")
            finally:
                if owns_window:
                    in_flight -= 1
                    notify()
                flow.pause.unregister()

    with parallel_media_waits(client) as observed_waits:
        tasks = [asyncio.create_task(worker(i)) for i in range(min(lanes, (size + REQUEST_BYTES - 1)//REQUEST_BYTES))]
        await await_parallel_lanes(tasks, observed_waits)
    if (await run_staging_write(output.stat, path=output)).st_size != size:
        raise IOError("Monitor document file size mismatch")
    return output
