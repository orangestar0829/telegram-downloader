"""Join an already-owned resource cleanup once, even on repeated cancellation."""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable
from typing import TypeVar

T = TypeVar("T")


async def join_cleanup(
    awaitable: Awaitable[T], *, cancellation: asyncio.CancelledError | None = None,
) -> T:
    """Cancel the caller only after this cleanup actually settles.

    Use only for releasing an owned resource or joining canceled children,
    never to shield ordinary network requests from the caller's cancellation.
    """
    task = asyncio.ensure_future(awaitable)
    interrupted = cancellation
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError as exc:
            if interrupted is None:
                interrupted = exc
        except Exception:
            break  # Retrieve and propagate the actual cleanup exception below.
    try:
        result = task.result()
    except BaseException as issue:
        if interrupted is not None and issue is not interrupted:
            raise interrupted from issue
        raise
    if interrupted is not None:
        raise interrupted
    return result
