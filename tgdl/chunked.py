"""Bounded parallel byte-range downloads for Telegram documents.

A single video is downloaded in non-overlapping ranges using Telethon's
iter_download, with separate file descriptors per range. FFmpeg is unnecessary.
The caller must use a temporary path and publish only after validation.
"""
from __future__ import annotations

import asyncio
import inspect
import mimetypes
import re
import time
from pathlib import Path
from typing import Callable

from telethon.client.downloads import _CdnRedirect, _DirectDownloadIter

from tgdl.async_cleanup import join_cleanup
from tgdl.media_idle import MediaIdle, MediaIdleTimeout
from tgdl.media_reference import REFERENCE_ERRORS, DocumentReference
from tgdl.media_transport import MIN_LANE_BLOCKS, PREMIUM_MAX_REQUESTS, current_file_transport
from tgdl.chunk_io import ChunkWriteError, ChunkWriter
from tgdl.monitor_rpc import MEDIA_WAIT_ERRORS, ParallelMediaWaits, exhausted_block, parallel_media_waits
from tgdl.temp_cleanup import prepare_staging_file, run_staging_write

REQUEST_BYTES = 128 * 1024
# Only the physical requirement for two nonempty request blocks remains.
MIN_CHUNKED_BYTES = REQUEST_BYTES + 1
CHUNK_IDLE_TIMEOUT = 45
CHUNK_RETRIES = 2


class ChunkDownloadStalled(IOError):
    """Chunk transfer exhausted its idle/retry budget; use regular download."""


class ChunkDownloadRedirect(RuntimeError):
    """Native download_media must handle Telegram's CDN redirection."""


def raise_cdn_fallback(error: BaseException, outcomes: list, observed_waits: ParallelMediaWaits) -> None:
    """Translate only Telethon 1.46's exact CDN control signal, after joining lanes."""
    if type(error) is not _CdnRedirect:
        return
    for outcome in outcomes:
        observed_waits.observe_raised(outcome)
    waiting = observed_waits.pending()
    if waiting is not None:
        # A raw future can receive a wait before its awaiting task resumes,
        # or its lane can be canceled during iterator close. Preserve the
        # still-active original server deadline instead of starting fallback.
        raise waiting
    raise ChunkDownloadRedirect("Telegram 要求 CDN 重定向") from error


async def await_parallel_lanes(tasks: list[asyncio.Task], observed_waits: ParallelMediaWaits) -> None:
    group = asyncio.gather(*tasks)
    try:
        # Intercept the first caller cancellation promptly, then explicitly
        # cancel the network lanes. Do not let repeated cancellation of the
        # gather itself interrupt a sender return or replace the first stop.
        await asyncio.shield(group)
    except BaseException as error:
        for task in tasks:
            task.cancel()
        outcomes = await join_cleanup(
            asyncio.gather(group, *tasks, return_exceptions=True),
            cancellation=error if isinstance(error, asyncio.CancelledError) else None,
        )
        raise_cdn_fallback(error, outcomes, observed_waits)
        raise


async def close_chunk_stream(stream, *, timeout: float | None = None) -> None:
    """Close once; cancellation must not interrupt an already-owned sender return."""
    close = getattr(stream, "close", None) or getattr(stream, "aclose", None)
    if close is None:
        return
    try:
        closing = close()
        if inspect.isawaitable(closing):
            # Keep the fixed path's old close deadline for custom streams.
            # Telethon's close can await its shared sender lock, so canceling
            # that operation on a deadline would strand a borrowed sender.
            if timeout is not None and not isinstance(stream, _DirectDownloadIter):
                closing = asyncio.wait_for(closing, timeout=timeout)
            await join_cleanup(closing)
    except AttributeError as exc:
        # Telethon 1.46 may be canceled before initial sender acquisition.
        if exc.name != "_sender" or exc.obj is not stream:
            raise


def aligned_stream_limit(offset: int, end: int, request_bytes: int) -> int:
    """Choose an iterator bound that keeps Telethon in its raw Direct path.

    Besides byte alignment Telethon 1.46 checks offset % limit == 0, with
    limit measured in chunks. The Generic iterator can conceal malformed
    raw responses by slicing them before our exact block validation. A
    power-of-two bound divides all normal aligned offsets (including after
    retry), for Telegram's supported document sizes. The caller stops at its
    actual range end, not this rounded iterator bound.
    """
    blocks = (end - offset + request_bytes - 1) // request_bytes
    if blocks <= 0 or offset % request_bytes:
        raise ChunkDownloadStalled("Unaligned Telegram download range")
    limit = 1 << (blocks - 1).bit_length()
    if offset % limit:
        raise ChunkDownloadStalled("Cannot use a direct iterator for this range")
    return limit


def chunkable_document(source: object, parts: int) -> object | None:
    """Choose a known-size document with at least two request blocks.

    Native photos, unknown-size media, and a manual request for one lane keep
    the ordinary Telethon path. No artificial large-file size gate remains.
    """
    if parts <= 1:
        return None
    media = getattr(source, "media", source)
    document = getattr(media, "document", None)
    if document is None and getattr(media, "file_reference", None) is not None:
        document = media
    size = getattr(document, "size", None)
    return document if isinstance(size, int) and size >= MIN_CHUNKED_BYTES else None


def document_suffix(document: object) -> str:
    """Use only a safe extension from Telegram metadata, not an unsafe name."""
    for attr in getattr(document, "attributes", None) or ():
        filename = getattr(attr, "file_name", None)
        if filename:
            extension = Path(str(filename).replace("\\", "/")).suffix
            if re.fullmatch(r"\.[a-zA-Z0-9]{1,10}", extension):
                return extension
    mime = getattr(document, "mime_type", "") or ""
    extension = {
        "video/mp4": ".mp4",
        "video/x-matroska": ".mkv",
        "video/webm": ".webm",
        "video/quicktime": ".mov",
        "image/jpeg": ".jpg",
        "image/png": ".png",
        "image/gif": ".gif",
    }.get(mime, mimetypes.guess_extension(mime) or ".bin")
    return extension if re.fullmatch(r"\.[a-zA-Z0-9]{1,10}", extension) else ".bin"


def byte_ranges(size: int, parts: int) -> list[tuple[int, int]]:
    """Return disjoint ranges, balancing whole request blocks over actual lanes."""
    if size <= 0:
        raise ValueError("size must be positive")
    if not 1 <= parts <= PREMIUM_MAX_REQUESTS:
        raise ValueError(f"chunk concurrency must be 1-{PREMIUM_MAX_REQUESTS}")
    blocks = (size + REQUEST_BYTES - 1) // REQUEST_BYTES
    lanes = min(parts, blocks)
    whole, extra = divmod(blocks, lanes)
    ranges = []
    start = 0
    for lane in range(lanes):
        end = min(size, start + (whole + (lane < extra)) * REQUEST_BYTES)
        ranges.append((start, end))
        start = end
    return ranges


def checked_block_size(block: bytes | memoryview, remaining: int, request_bytes: int) -> int:
    """Only advance an aligned range by a full block or its legitimate tail.

    A malformed short non-tail response outside the final range must not make
    the next Telethon request start at an unaligned position. Reject it before
    the caller commits bytes or advances progress; the existing retry policy
    reopens the same offset. An oversized response is also rejected: silently
    clipping to the declared file length could publish a truncated file.
    """
    expected = min(remaining, request_bytes)
    take = len(block)
    if take != expected or take <= 0:
        raise ChunkDownloadStalled(f"Unexpected Telegram block length {take}; expected {expected}")
    return take


async def download_chunked(
    client: object,
    document: object,
    output: Path,
    *,
    parts: int,
    on_bytes: Callable[[int], None] | None = None,
    idle_timeout: float = CHUNK_IDLE_TIMEOUT,
    retries: int = CHUNK_RETRIES,
    timings: dict[str, float] | None = None,
    diagnostic_label: str = "",
    diagnostic_idle_seconds: float = 10.0,
    diagnostic_repeat_seconds: float = 20.0,
    before_request: Callable[[], None] | None = None,
    reference: DocumentReference | None = None,
) -> Path:
    """Download exact ranges and reject any truncated part before publishing."""
    size = getattr(document, "size", None)
    if not isinstance(size, int) or size <= 0:
        raise ValueError("Unknown Telegram document size")
    if idle_timeout <= 0 or retries < 0:
        raise ValueError("idle_timeout must be positive and retries nonnegative")
    if diagnostic_idle_seconds <= 0 or diagnostic_repeat_seconds <= 0:
        raise ValueError("diagnostic intervals must be positive")
    if not 1 <= parts <= PREMIUM_MAX_REQUESTS:
        raise ValueError(f"chunk concurrency must be 1-{PREMIUM_MAX_REQUESTS}")
    transport = getattr(client, "_tgdl_transport", None)
    if transport is not None:
        scope = current_file_transport(client)
        parts = min(parts, scope.logical_cap if scope is not None else transport.native_capacity())
    ranges = byte_ranges(size, parts)
    output = Path(output)
    prepare_started = time.perf_counter()
    await run_staging_write(prepare_staging_file, output, size, path=output)
    writer = ChunkWriter(output, retries=retries)
    if timings is not None:
        timings["prepare_s"] = time.perf_counter() - prepare_started

    completed = 0
    changed = asyncio.Event()
    announced = 0

    def new_state(start: int, end: int) -> dict:
        return {"start": start, "end": end, "offset": start, "last": time.monotonic(), "bytes": 0,
                "attempt": 0, "done": False, "warned": False, "next_log": 0.0}

    states = [new_state(start, end) for start, end in ranges]
    # With one connection every range has its own lane from the start. Further
    # connections add lanes, and those take over part of an existing range.
    growth = (max(0, scope.lanes((size + REQUEST_BYTES - 1) // REQUEST_BYTES) - scope.logical_cap)
              if transport is not None and scope is not None else 0)

    def extra_lanes() -> int:
        return min(growth, max(0, scope.ceiling() - scope.logical_cap)) if growth else 0

    def wake_lanes() -> None:
        nonlocal changed
        changed.set()
        changed = asyncio.Event()

    def report_progress(amount: int) -> None:
        nonlocal completed, announced
        completed += amount
        if on_bytes:
            on_bytes(amount)
        if growth:
            allowed = extra_lanes()
            if allowed > announced or completed >= size:
                wake_lanes()
            announced = allowed

    def split_range() -> int | None:
        """Give the unrequested second half of the longest range to a new lane."""
        longest = max((state for state in states if not state["done"]),
                      key=lambda state: state["end"] - state["offset"], default=None)
        if longest is None:
            return None
        # The block at its offset may be on the wire or being written.
        first = longest["offset"] + REQUEST_BYTES
        blocks = (longest["end"] - first + REQUEST_BYTES - 1) // REQUEST_BYTES
        if blocks < MIN_LANE_BLOCKS:
            return None
        middle = first + (blocks - blocks // 2) * REQUEST_BYTES
        states.append(new_state(middle, longest["end"]))
        longest["end"] = middle
        return len(states) - 1

    async def extra_lane(position: int) -> None:
        while completed < size:
            index = split_range() if position < extra_lanes() else None
            if index is None:
                await changed.wait()
            else:
                await fetch_range(index)

    async def first_lane(index: int) -> None:
        await fetch_range(index)
        if growth:
            await extra_lane(0)  # Help the others while there are extra connections.

    async def fetch_range(index: int) -> None:
        state = states[index]
        start = offset = state["start"]
        attempt = 0
        server_failures = 0  # In a row, at the current offset.
        while True:
            state["attempt"] = attempt + server_failures + 1
            if before_request:
                before_request()
            # The stream copies the reference when it opens. Remember which
            # one it used, so only a really newer one counts as a renewal.
            used = getattr(document, "file_reference", None)
            expired = None
            stream = client.iter_download(
                document, offset=offset,
                limit=aligned_stream_limit(offset, state["end"], REQUEST_BYTES),
                chunk_size=REQUEST_BYTES, request_size=REQUEST_BYTES,
                file_size=size,
            )
            try:
                iterator = aiter(stream)

                async def next_block():
                    try:
                        return await anext(iterator)
                    except MEDIA_WAIT_ERRORS as wait:
                        observed_waits.observe_raised(wait)
                        raise

                while offset < state["end"]:
                    try:
                        if getattr(client, "_tgdl_transport", None) is not None:
                            # Gate admission and server waits are local wait,
                            # not data starvation. Each actual block retains
                            # the previous network idle timeout.
                            idle = MediaIdle(client, idle_timeout)
                            state["idle"] = idle
                            try:
                                chunk = await idle.run(next_block())
                            finally:
                                state["idle"] = None
                        else:
                            chunk = await asyncio.wait_for(next_block(), timeout=idle_timeout)
                    except StopAsyncIteration as exc:
                        raise ChunkDownloadStalled(
                            f"Range {start}:{state['end']} ended at {offset}"
                        ) from exc
                    take = checked_block_size(chunk, state["end"] - offset, REQUEST_BYTES)
                    now = time.monotonic()
                    if state["warned"]:
                        print(
                            f"[分块诊断] {diagnostic_label} 路{index + 1} 数据恢复，"
                            f"此前网络等待{state.get('warned_idle', now - state['last']):.1f}s"
                        )
                    state["writing"] = True
                    try:
                        await writer.commit(offset, memoryview(chunk)[:take])
                    finally:
                        state["writing"] = False
                    offset += take
                    server_failures = 0
                    state["offset"] = offset
                    state["last"] = time.monotonic()
                    state["bytes"] += take
                    state["warned"] = False
                    state["next_log"] = 0.0
                    report_progress(take)
                state["done"] = True
                return
            except ChunkWriteError:
                raise
            except REFERENCE_ERRORS as exc:
                if reference is None:
                    raise
                expired = exc
            except (TimeoutError, OSError, MediaIdleTimeout) as exc:
                print(
                    f"[分块诊断] {diagnostic_label} 路{index + 1} 请求异常："
                    f"{type(exc).__name__}，已收{state['bytes'] / 1048576:.1f} MiB，"
                    f"重试={attempt}/{retries}"
                )
                if attempt >= retries:
                    raise ChunkDownloadStalled(
                        f"Range {start}:{state['end']} stalled at {offset} "
                        f"after {retries + 1} attempts"
                    ) from exc
                delay = min(2 ** attempt, 8)
                print(f"[分块] 区间 {start}:{state['end']} 停顿，{delay}s 后重试 "
                      f"({attempt + 1}/{retries}): {exc}")
                attempt += 1
                await asyncio.sleep(delay)
            except ValueError as exc:
                # Only this block failed. Ask for it again and keep what every
                # range has written. The ordinary fallback starts from zero, so
                # a lasting failure goes to the caller's retry policy unchanged.
                if not exhausted_block(exc) or server_failures >= retries:
                    raise
                delay = min(2 ** server_failures, 8)
                server_failures += 1
                print(f"[分块] 区间 {start}:{state['end']} 在 {offset} 处服务器反复报错，{delay}s 后从原处重试 "
                      f"({server_failures}/{retries}): {exc}")
                await asyncio.sleep(delay)
            finally:
                try:
                    await close_chunk_stream(stream, timeout=idle_timeout)
                except (TimeoutError, OSError):
                    # A failed network iterator may also fail to close.
                    # The next attempt or outer fallback still owns recovery.
                    pass
            if expired is not None:
                # Not a stalled range: continue at the same offset, without
                # spending a retry, once the shared reference is renewed.
                await reference.renew(used, expired)

    async def monitor_ranges() -> None:
        while True:
            await asyncio.sleep(min(1.0, diagnostic_idle_seconds / 2))
            now = time.monotonic()
            for index, state in enumerate(states):
                if state["done"] or state.get("writing"):
                    continue
                deadline = state.get("idle")
                if deadline is not None:
                    if deadline.in_local_wait or deadline.timer is None:
                        continue
                    # Count only elapsed network-idle budget. Local permit
                    # or explicit server waits are not a stalled request.
                    idle = max(0.0, deadline.seconds - max(0.0, deadline.timer.when() - deadline.loop.time()))
                else:
                    idle = now - state["last"]
                if idle < diagnostic_idle_seconds or now < state["next_log"]:
                    continue
                print(
                    f"[分块诊断] {diagnostic_label} 路{index + 1}/{len(states)} "
                    f"连续{idle:.1f}s未收到数据，累计{state['bytes'] / 1048576:.1f} MiB，"
                    f"尝试次数{state['attempt']}"
                )
                state["warned"] = True
                state["warned_idle"] = idle
                state["next_log"] = now + diagnostic_repeat_seconds

    transfer_started = time.perf_counter()
    with parallel_media_waits(client) as observed_waits:
        tasks = [asyncio.create_task(first_lane(i)) for i in range(len(ranges))]
        tasks += [asyncio.create_task(extra_lane(i)) for i in range(growth)]
        monitor = asyncio.create_task(monitor_ranges())
        cancelled = None
        try:
            await await_parallel_lanes(tasks, observed_waits)
        except asyncio.CancelledError as error:
            cancelled = error
            raise
        finally:
            monitor.cancel()
            await join_cleanup(asyncio.gather(monitor, return_exceptions=True), cancellation=cancelled)

    actual_size = (await run_staging_write(output.stat, path=output)).st_size
    if actual_size != size:
        raise IOError(f"File size mismatch: {actual_size} != {size}")
    if timings is not None:
        timings["transfer_s"] = time.perf_counter() - transfer_started
    return output
