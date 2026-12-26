"""Attribute raw media RPCs to the file attempt that actually sent them."""
from __future__ import annotations

import re
import time
import math
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING
from weakref import WeakKeyDictionary, WeakSet

from telethon import functions
from telethon.errors import FloodPremiumWaitError, FloodWaitError
from telethon.tl.functions.upload import GetCdnFileRequest, GetFileRequest

if TYPE_CHECKING:
    from tgdl.auto_throttle import MonitorAutoThrottle


MEDIA_WAIT_ERRORS = (FloodWaitError, FloodPremiumWaitError)
MEDIA_REQUEST_TYPES = (GetFileRequest, GetCdnFileRequest)


def media_requests(request):
    for item in request if isinstance(request, (tuple, list)) else (request,):
        raw = item
        while isinstance(raw,(functions.InvokeWithLayerRequest,functions.InitConnectionRequest,functions.InvokeWithoutUpdatesRequest)):
            raw = raw.query
        if isinstance(raw, MEDIA_REQUEST_TYPES):
            yield raw


@dataclass(frozen=True)
class _WaitDeadline:
    error: FloodWaitError | FloodPremiumWaitError
    until: float
    wall_until: float | None = None


class ParallelMediaWaits:
    """Scope one native parallel transfer, not a client-global failure list.

    A lane can receive a raw FloodWait before its awaiting Telethon task runs
    again. Capture that response at the future, and separately capture waits
    that did propagate through anext. CDN fallback honors only the unexpired
    absolute deadline; it must not restart an already elapsed inline wait.
    """

    def __init__(self, client: object, clock: Callable[[], float] = time.monotonic,
                 wall_clock: Callable[[], float] = time.time) -> None:
        self.client = client
        self.active = True
        self._clock = clock
        self._wall_clock = wall_clock
        # Only weak Future identities and numbers; a repeated callback cannot
        # extend the deadline or pin old requests throughout a long file.
        self._seen_raw = WeakKeyDictionary()
        # Keep the actual deadline for each raw exception identity until that
        # error is no longer referenced by Telethon (values do not pin keys).
        self._raw_by_error = WeakKeyDictionary()
        self._raw: _WaitDeadline | None = None
        # At most one terminal propagated error per parallel lane; retain
        # identity so gathering canceled lanes cannot refresh its deadline.
        self._raised: list[_WaitDeadline] = []

    def observe_future(self, future) -> _WaitDeadline | None:
        if future.cancelled():
            return None
        error = future.exception()
        if not isinstance(error, MEDIA_WAIT_ERRORS):
            return None
        deadlines = self._seen_raw.get(future)
        if deadlines is None:
            seconds = max(1, error.seconds)
            deadlines = self._clock() + seconds, self._wall_clock() + seconds
            self._seen_raw[future] = deadlines
        deadline = _WaitDeadline(error, *deadlines)
        self.observe_deadline(deadline)
        return deadline

    def observe_deadline(self, deadline: _WaitDeadline) -> None:
        if not self.active:
            return
        self.note_deadline_error(deadline, deadline.error)
        if self._raw is None or deadline.until > self._raw.until:
            self._raw = deadline

    def note_deadline_error(self, deadline: _WaitDeadline | _MethodDeadline, error) -> None:
        if not self.active:
            return
        prior = self._raw_by_error.get(error)
        # A genuinely new future may re-use an exception object; an old
        # callback must not overwrite the newer actual event's deadline.
        if prior is None or deadline.until > prior[0]:
            self._raw_by_error[error] = (deadline.until, deadline.wall_until)

    def observe_raised(self, error) -> None:
        if not self.active or not isinstance(error, MEDIA_WAIT_ERRORS):
            return
        if any(previous.error is error for previous in self._raised):
            return
        # For the same original raw error, processing or cancellation time
        # does not extend the waiting period that started upon its arrival.
        raw = self._raw_by_error.get(error)
        deadline = (_WaitDeadline(error, *raw) if raw is not None
                    else _WaitDeadline(error, self._clock() + max(1, error.seconds)))
        self._raised.append(deadline)

    def pending(self) -> FloodWaitError | FloodPremiumWaitError | None:
        if not self.active:
            return None
        now = self._clock()
        waits = [record for record in [*self._raised, self._raw]
                 if record is not None and record.until > now]
        if not waits:
            return None
        strongest = max(waits, key=lambda record: record.until)
        error = strongest.error
        seconds = math.ceil(strongest.until - now)
        if seconds == error.seconds:
            return error
        return type(error)(request=error.request, capture=seconds)

    def retire(self) -> None:
        self.active = False
        self.client = None
        self._raw = None
        self._raw_by_error.clear()
        self._raised.clear()


@dataclass(frozen=True)
class _MethodDeadline:
    error_type: type[FloodWaitError] | type[FloodPremiumWaitError]
    until: float
    wall_until: float


class MediaSendDeferred(Exception):
    """Internal guard signal, deliberately NOT a Telegram RPC response."""

    def __init__(self, request, deadline: _MethodDeadline) -> None:
        self.request = request
        self.deadline = deadline


@dataclass(frozen=True, eq=False)
class OwnWait:
    """One server wait that only the request which received it sits out."""

    client: MediaWaitDeadlines
    method: int
    error: FloodWaitError | FloodPremiumWaitError
    deadline: _MethodDeadline
    scope: ParallelMediaWaits | None


class MediaWaitDeadlines:
    """Authoritative monotonic deadlines for one actual sending client.

    A wait short enough for its own request stays with that request. Only a
    wait nobody sits out is shared with every other request of its method.

    Telethon's wall-clock cache can be overwritten by a concurrent shorter
    response or removed while sleeping. Observe only completed, genuinely
    sent media Futures and enforce the longest outstanding deadline at each
    actual send, including retries that bypass Telethon's cached-wait entry.
    """

    def __init__(self, mirror: Callable[[int, _MethodDeadline], None],
                 clock: Callable[[], float] = time.monotonic,
                 wall_clock: Callable[[], float] = time.time) -> None:
        self._mirror = mirror
        self._authority = self
        self._clock = clock
        self._wall_clock = wall_clock
        self._pending = WeakKeyDictionary()
        self._seen = WeakSet()
        self._latest: dict[int, _MethodDeadline] = {}
        self._owned: set[OwnWait] = set()
        # Weak provenance, including expired raw responses while their
        # actual native callers might still be handling them.
        self._raw_errors = WeakKeyDictionary()

    def share_authority(self, owner: MediaWaitDeadlines) -> None:
        """A newly created CDN child shares its account's true deadlines.

        Native Telethon cache/provenance stays with the actual caller, not
        with the account owner. No timing state is merged from an unrelated
        already-used client, and other Telegram methods stay independent.
        """
        authority = owner._authority
        if self._authority is authority:
            return
        if self._authority is not self or self._pending or self._latest:
            raise RuntimeError("Media deadline authority must be bound before the first media send")
        self._authority = authority

    def watch(self, request, future, scope: ParallelMediaWaits | None,
              claim: Callable[[int, OwnWait], bool] | None = None) -> None:
        """Observe one sent request; `claim` lets its caller sit a wait out alone."""
        authority = self._authority
        if future in authority._seen:
            return
        authority._seen.add(future)
        authority._pending[future] = self, request.CONSTRUCTOR_ID, scope, claim
        if future.done():
            authority._finish(future)
        else:
            future.add_done_callback(authority._finish)

    def _finish(self, future) -> None:
        receipt = self._pending.pop(future, None)
        if receipt is None or future.cancelled():
            return
        error = future.exception()
        actual, method, scope, claim = receipt
        if not isinstance(error, MEDIA_WAIT_ERRORS):
            return
        seconds = max(1, error.seconds)
        deadline = _MethodDeadline(type(error), self._clock() + seconds, self._wall_clock() + seconds)
        own = OwnWait(actual, method, error, deadline, scope)
        if claim is not None and claim(seconds, own):
            actual._raw_errors[error] = (method, None)
            self._owned.add(own)
            return
        actual._raw_errors[error] = (method, deadline)
        self._share(own)

    def _share(self, wait: OwnWait) -> None:
        """Hold every later request of this method, on the whole account."""
        method, deadline = wait.method, wait.deadline
        prior = self._latest.get(method)
        if prior is None or deadline.until > prior.until:
            self._latest[method] = deadline
        if wait.scope is not None:
            wait.scope.observe_deadline(_WaitDeadline(wait.error, deadline.until, deadline.wall_until))
        wait.client._mirror(method, deadline)

    def own_remaining(self, wait: OwnWait) -> float:
        return max(0.0, wait.deadline.until - self._authority._clock())

    def abandon(self, wait: OwnWait) -> None:
        """Its request is gone, but the server's unexpired answer still stands."""
        self._authority._owned.discard(wait)
        if self.own_remaining(wait) > 0:
            self._authority._share(wait)

    def _refresh(self) -> None:
        # A raw response can be done while its callback and/or the awaiting
        # request task have yet to run. Settle it once before allowing any
        # more sends; later scheduled callbacks then become harmless no-ops.
        for future in tuple(self._pending):
            if future.done():
                self._finish(future)
        now = self._clock()
        self._owned = {wait for wait in self._owned if wait.deadline.until > now}
        for method, deadline in tuple(self._latest.items()):
            if deadline.until <= now:
                del self._latest[method]

    def has_active_wait(self) -> bool:
        authority = self._authority
        authority._refresh()
        return bool(authority._latest)

    def has_any_wait(self) -> bool:
        """Existing requests may proceed during a private short wait; do not expand routes."""
        authority = self._authority
        authority._refresh()
        return bool(authority._latest or authority._owned)

    def blocked(self, request) -> MediaSendDeferred | None:
        if self._authority is not self:
            return self._authority.blocked(request)
        requests = tuple(media_requests(request))
        if not requests:
            return None
        self._refresh()
        blocked = [MediaSendDeferred(req, self._latest[req.CONSTRUCTOR_ID]) for req in requests
                   if req.CONSTRUCTOR_ID in self._latest]
        return max(blocked, key=lambda wait: wait.deadline.until, default=None)

    def reconcile_raised_cache(self, request, error, cache: dict[int, float]) -> None:
        # Only a directly propagated original raw error can prove that
        # Telethon just wrote a duplicate of this exact wait to its cache.
        # Its pre-send cached error is a new exception object; do not touch
        # that or a different/unknown native method-cache entry.
        receipt = self._raw_errors.get(error)
        if (receipt is None or receipt[0] != request.CONSTRUCTOR_ID
                or error.request is not request):
            return
        method, deadline = receipt
        written = cache.get(method)
        wall = self._authority._wall_clock()
        if written is None or abs(written - (wall + error.seconds)) > 0.1:
            return
        if deadline is None:
            # Only this request waits. Telethon's cache would stop all others.
            deadline = self._authority._latest.get(method)
        remaining = max(0.0, deadline.until - self._authority._clock()) if deadline is not None else 0.0
        due = wall + remaining
        if written > due:
            if remaining:
                cache[method] = due
            else:
                cache.pop(method, None)

    def cached_wait(self, request, cache: dict[int, float]) -> int:
        """Telethon's own cached wait, rounded and measured on its wall clock."""
        return round(cache.get(request.CONSTRUCTOR_ID, 0) - self._authority._wall_clock())

    def remaining(self, blocked: MediaSendDeferred) -> float:
        return max(0.0, blocked.deadline.until - self._authority._clock())

    def as_error(self, blocked: MediaSendDeferred, scope: ParallelMediaWaits | None):
        error = blocked.deadline.error_type(request=blocked.request, capture=math.ceil(self.remaining(blocked)))
        if scope is not None:
            scope.note_deadline_error(blocked.deadline, error)
        return error


_parallel_waits: ContextVar[ParallelMediaWaits | None] = ContextVar("tgdl_parallel_waits", default=None)


@contextmanager
def parallel_media_waits(client: object) -> Iterator[ParallelMediaWaits]:
    waits = ParallelMediaWaits(client)
    token = _parallel_waits.set(waits)
    try:
        yield waits
    finally:
        waits.retire()
        _parallel_waits.reset(token)


def current_parallel_waits(client: object) -> ParallelMediaWaits | None:
    waits = _parallel_waits.get()
    return waits if waits is not None and waits.active and waits.client is client else None


@dataclass
class _FileDiagnostic:
    client: object
    key: tuple[int, int] | None


_diagnostic: ContextVar[_FileDiagnostic | None] = ContextVar("tgdl_file_diagnostic", default=None)


@contextmanager
def media_file_diagnostics(client: object, key: tuple[int, int] | None) -> Iterator[None]:
    # Manual transfers can have a file key without opting into monitor retry policy.
    scope = _FileDiagnostic(client, key)
    token = _diagnostic.set(scope)
    try:
        yield
    finally:
        scope.key = None  # Retire inherited scopes in any surviving child tasks.
        _diagnostic.reset(token)


def current_file_key(client: object) -> tuple[int, int] | None:
    scope = _diagnostic.get()
    return scope.key if scope is not None and scope.client is client else None


@dataclass
class _Transfer:
    client: object
    governor: MonitorAutoThrottle | None
    active: bool = True


_transfer: ContextVar[_Transfer | None] = ContextVar("tgdl_monitor_media_transfer", default=None)


@contextmanager
def monitor_media_requests(client: object, governor: MonitorAutoThrottle | None) -> Iterator[None]:
    # Child chunk tasks / wait_for(anext) inherit this scope. Other downloads
    # sharing the same client (including manual and gallery) do not.
    scope = _Transfer(client, governor)
    token = _transfer.set(scope)
    try:
        yield
    finally:
        scope.active = False
        _transfer.reset(token)


@dataclass(frozen=True)
class MediaRequest:
    scope: _Transfer
    generation: int
    sent_at: float
    sender: object
    transport: object
    reconnecting: bool

    def current_governor(self) -> MonitorAutoThrottle | None:
        governor = self.scope.governor
        if self.scope.active and governor is not None and governor.enabled and governor.generation == self.generation:
            return governor
        return None

    def uninterrupted(self) -> bool:
        # Pinned Telethon 1.46 recreates the sender loop at every connection.
        # A successful re-sent future still contains real bytes but its RTT
        # includes reconnect downtime: never credit it toward rate/recovery.
        return (not self.reconnecting and not getattr(self.sender, "_reconnecting", False)
                and self.transport is getattr(self.sender, "_send_loop_handle", None))


def capture_request(client: object, sender: object) -> MediaRequest | None:
    scope = _transfer.get()
    if scope and scope.active and scope.client is client and scope.governor is not None and scope.governor.enabled:
        return MediaRequest(scope, scope.governor.generation, time.monotonic(), sender,
                            getattr(sender, "_send_loop_handle", None),
                            getattr(sender, "_reconnecting", False))
    return None


class MediaTransferFailure(ValueError):
    """A message's media transport failed, not its account setup or publication."""


def exhausted_request(exc: BaseException) -> bool:
    return type(exc) is ValueError and re.fullmatch(
        r"Request was unsuccessful \d+ time\(s\)", str(exc),
    ) is not None


class MediaFetchTimeout(MediaTransferFailure):
    """A monitored Telegram media RPC exhausted Telethon's retries with a timeout."""


def mark_exhausted_block(exc: ValueError) -> None:
    """Note on Telethon's own exception, otherwise unchanged, that a file block caused it."""
    exc._tgdl_exhausted_block = True


def exhausted_block(exc: BaseException) -> bool:
    """Did the server keep failing the request for one file block?

    Telethon's exception alone does not tell: a control request, such as those
    that prepare another DC's connection, ends with the same one. Subclasses
    such as a CDN or local transport failure have their own recovery.
    """
    if type(exc) in (MediaTransferFailure, MediaFetchTimeout):
        return exc.__cause__ is not None and exhausted_request(exc.__cause__)
    return exhausted_request(exc) and getattr(exc, "_tgdl_exhausted_block", False)


def in_monitor_media_transfer(client: object) -> bool:
    scope = _transfer.get()
    return bool(scope and scope.active and scope.client is client)
