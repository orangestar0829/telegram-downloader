"""One file's expired Telegram reference, renewed once for all of its lanes."""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

from telethon.errors import (
    AuthKeyError, AuthKeyNotFound, FileReferenceEmptyError, FileReferenceExpiredError,
    FileReferenceInvalidError, FilerefUpgradeNeededError, UnauthorizedError,
)

from tgdl.monitor_rpc import MEDIA_WAIT_ERRORS

REFERENCE_ERRORS = (
    FileReferenceEmptyError, FileReferenceExpiredError, FileReferenceInvalidError, FilerefUpgradeNeededError,
)
# References live for hours. More renewals than this in one file mean the
# server keeps rejecting fresh ones; do not turn that into a metadata storm.
MAX_RENEWALS = 8


class DocumentReference:
    """Replace only the opaque reference of the same document, in place.

    Every lane opens its next stream from the shared document object, so one
    renewal reaches all of them, the ordinary fallback and a later file retry.
    Bytes already committed stay valid: the document itself is unchanged.
    """

    def __init__(self, document: object, refetch: Callable[[], Awaitable[object | None]]) -> None:
        self.document = document
        self._refetch = refetch
        self._lock = asyncio.Lock()
        self._renewals = 0

    async def renew(self, used: bytes | None, error: Exception) -> None:
        """Return once a reference other than ``used`` is in place, or raise."""
        async with self._lock:
            if self.document.file_reference != used:
                return  # A sibling lane renewed it while this one was waiting.
            if self._renewals >= MAX_RENEWALS:
                raise error
            self._renewals += 1
            try:
                fresh = await self._refetch()
            except (*MEDIA_WAIT_ERRORS, UnauthorizedError, AuthKeyError, AuthKeyNotFound):
                raise  # The account must wait or log in; no local substitute.
            except Exception as failure:
                raise error from failure
            reference = getattr(fresh, "file_reference", None)
            if not reference or reference == used or fresh.id != self.document.id:
                raise error
            self.document.file_reference = reference
