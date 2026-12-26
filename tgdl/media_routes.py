"""Technical window policy for already supplied native media senders.

This module never opens a connection or authorizes a sender. The provider
owns validation and retirement. Its real RequestState/Future accounting
and the account/DC/file gate remain authoritative; selection intentions
are only hints for choosing a route before its eventual native enqueue.
"""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from weakref import ReferenceType

from telethon.network.mtprotosender import MTProtoSender

BLOCK_BYTES = 128 * 1024
COLD_ROUTE = 4
MAX_ROUTE = 16
MAX_ROUTES = 8  # Telethon's own connection of that DC plus at most seven more.
MAX_RETIREMENTS = 64
GOOD_RTT_SECONDS = 8.0
TIMEOUTS_TO_RETIRE = 4
RETIRE_COOLDOWN = 8.0
IDLE_SECONDS = 60.0


def supplied_sender_gate(sender):
    # Bound only at the original Diagnostic client/sender factory. A
    # legitimate CDN child's existing parent relationship resolves to
    # the same native account gate. Mere observation cannot assign it.
    origin_ref = getattr(sender, "_tgdl_native_route_owner", None)
    origin = origin_ref() if isinstance(origin_ref, ReferenceType) else None
    root = getattr(origin, "_tgdl_cdn_parent", origin)
    return getattr(root, "_tgdl_transport", None)


@dataclass(eq=False)
class SenderRoute:
    sender: MTProtoSender
    gate: object
    generation: object
    ordinal: int
    limit: int
    last_activity: float
    successes: int = 0
    intentions: int = 0
    intended_bytes: int = 0
    retiring: bool = False

    def current(self) -> bool:
        return (not self.retiring and supplied_sender_gate(self.sender) is self.gate
                and self.sender.is_connected() and not self.sender._reconnecting
                and self.sender._send_loop_handle is self.generation and not self.generation.done())


@dataclass(eq=False)
class _Selection:
    pool: SenderPoolPolicy
    route: SenderRoute
    amount: int
    active: bool = True

    def release(self) -> None:
        if self.active:
            self.active = False
            self.route.intentions -= 1
            self.route.intended_bytes -= self.amount


_selection: ContextVar[_Selection | None] = ContextVar("tgdl_native_route_selection", default=None)


@dataclass(eq=False)
class PackedRoute:
    """One genuine first-packed media permit; never a second reservation."""
    pool: SenderPoolPolicy
    route: SenderRoute
    started: float
    window_at_pack: int
    count_at_pack: int
    bytes_at_pack: int
    retire_epoch: object
    replayed: bool = False
    observed: bool = False


class SenderPoolPolicy:
    def __init__(self, gate, dc: int, *, retire=None) -> None:
        self.gate = gate
        self.dc = dc
        self.routes: dict[MTProtoSender, SenderRoute] = {}
        self.retirements = [0] * MAX_ROUTES
        self.retry_after = 0.0
        self.timeout_debt = 0  # Shared by the real DC, not one independent debt per route.
        self.retire_epoch = object()
        self.on_retire = retire
        self.closed = False

    def inherit(self, former: SenderPoolPolicy) -> None:
        self.retirements = list(former.retirements)
        self.retry_after = former.retry_after

    def forget(self) -> None:
        """An idle DC starts over, without its earlier timeouts."""
        self.retirements = [0] * MAX_ROUTES
        self.retry_after = 0.0
        self.timeout_debt = 0

    def register(self, sender: MTProtoSender, *, warm_primary: bool = False) -> SenderRoute:
        """Provider supplies a verified connected sender and its real loop.

        An existing primary can start warm only when the provider has
        already established full healthy network evidence. New routes are
        always cold. This is not a permit or a credential acquisition.
        """
        generation = getattr(sender, "_send_loop_handle", None)
        dc_ids = {dc for dc in (getattr(sender, "dc_id", None),
                                getattr(getattr(sender, "_connection", None), "_dc_id", None)) if dc}
        if (self.closed or not isinstance(sender, MTProtoSender) or not sender.is_connected()
                or sender._reconnecting or generation is None or generation.done() or dc_ids != {self.dc}
                or supplied_sender_gate(sender) is not self.gate or not hasattr(sender, "_tgdl_native_media_futures")
                or any(p.gate is not self.gate for p in sender._tgdl_native_media_futures.values())):
            raise ValueError("An active supplied native sender is required")
        old = self.routes.get(sender)
        if old is not None:
            if old.generation is generation:
                return old
            # New real transport generation: none of its predecessor's
            # evidence transfers. Old raw requests remain in the physical
            # sender's actual tracked load until their own settlement.
            ordinal = old.ordinal
        else:
            slots = {route.ordinal for route in self.routes.values()}
            ordinal = next((i for i in range(MAX_ROUTES) if i not in slots), None)
            if ordinal is None:
                raise ValueError("Native route policy capacity reached")
        route = SenderRoute(sender, self.gate, generation, ordinal,
                            MAX_ROUTE if warm_primary and ordinal == 0 and old is None else COLD_ROUTE,
                            self.gate._clock())
        self.routes[sender] = route
        self.reset_health()  # Subsequent expansion needs a fresh cohort from every live lane.
        return route

    def load(self, sender, *, packed_only=False) -> tuple[int, int]:
        permits = getattr(sender, "_tgdl_native_media_futures", {})
        owned = [p for p in permits.values() if p.gate is self.gate and p.dc == self.dc
                 and (not packed_only or p.packed)]
        # A request sitting out its own server wait keeps its place here too.
        held, held_bytes = self.gate.held_on(sender)
        return len(owned) + held, sum(p.amount for p in owned) + held_bytes

    def route_for(self, sender, dc: int) -> SenderRoute | None:
        # Capacity includes the actual sender's old-generation and retiring
        # raw work, even when that route may no longer be selected.
        return self.routes.get(sender) if dc == self.dc else None

    def limited(self, sender, dc: int) -> SenderRoute | None:
        """The route whose own window applies. A sole connection has the DC window."""
        return self.route_for(sender, dc) if len(self.routes) > 1 else None

    def allowance(self) -> int:
        """Requests that the usable extra connections add to this DC's own window."""
        return sum(route.limit for route in self.routes.values()
                   if route.ordinal and not route.retiring and route.sender.is_connected())

    def reduce(self) -> None:
        for route in self.routes.values():
            if route.ordinal:
                route.limit = max(COLD_ROUTE, route.limit // 2)

    def warm(self, sender, limit: int) -> None:
        """Keep what this connection had already proven while it was alone."""
        route = self.routes.get(sender)
        if route is not None:
            route.limit = max(route.limit, limit)

    def choose(self, amount: int):
        if self.closed:
            return None
        candidates = []
        for route in self.routes.values():
            if not route.current():
                continue
            count, size = self.load(route.sender)
            count += route.intentions
            size += route.intended_bytes
            available = count < route.limit and size + amount <= route.limit * BLOCK_BYTES
            candidates.append((not available, size, count, route.ordinal, route.sender))
        return min(candidates)[-1] if candidates else None

    @contextmanager
    def selection(self, sender, amount: int):
        route = self.routes.get(sender)
        if not amount or route is None or not route.current():
            token = _selection.set(None)
            try:
                yield
            finally:
                _selection.reset(token)
            return
        token_value = _Selection(self, route, amount)
        route.intentions += 1
        route.intended_bytes += amount
        token = _selection.set(token_value)
        try:
            yield
        finally:
            token_value.release()
            _selection.reset(token)

    def accepted(self, sender, amount: int) -> None:
        # Exactly one handoff of the hint, after the genuine raw Future
        # has become part of the sender's actual pending load. Never count
        # this short-lived intention in the packing or account budget.
        chosen = _selection.get()
        if (chosen is not None and chosen.pool is self and chosen.route.sender is sender
                and chosen.amount == amount):
            chosen.release()

    def packed(self, permit) -> PackedRoute | None:
        route = self.route_for(permit.sender, permit.dc)
        if route is None or not route.current():
            return None
        # Admission/load retains every raw reservation until its genuine
        # settlement callback. Health evidence is different: a real reply
        # may already have completed its Future before that callback runs,
        # and an old transport generation may still own unresolved raws.
        # Neither can certify current-generation first-pack saturation.
        live = [p for p in route.sender._tgdl_native_media_futures.values()
                if p.gate is self.gate and p.dc == self.dc and p.sender is route.sender
                and p.transport is route.generation and p.packed and p.raw is not None and not p.raw.done()]
        count, size = len(live), sum(p.amount for p in live)
        now = self.gate._clock()
        route.last_activity = now
        return PackedRoute(self, route, now, route.limit, count, size, self.retire_epoch)

    def _current(self, evidence: PackedRoute) -> bool:
        route = evidence.route
        return (not self.closed and not evidence.observed and evidence.retire_epoch is self.retire_epoch
                and self.routes.get(route.sender) is route
                and route.current())

    def success(self, evidence: PackedRoute, *, demand: bool, amount: int, now: float) -> None:
        if not self._current(evidence):
            return
        route = evidence.route
        route.last_activity = now
        if not evidence.replayed and amount == BLOCK_BYTES and now - evidence.started >= GOOD_RTT_SECONDS:
            self.timeout(evidence, now)
            return
        evidence.observed = True
        if evidence.replayed or amount != BLOCK_BYTES:
            return
        # The lane window grows only on a true timely full response at
        # that lane's own saturation. A shared DC timeout debt is paid only
        # by a complete fresh cohort from *every* live sender, never one
        # reply that can conceal pressure on another connection.
        route.successes = min(self._cohort_target(), route.successes + 1)
        # A late response from a 4-request full window cannot certify
        # that the current 5-request window was saturated. Remember the
        # real first-pack threshold and require the exact live byte limit.
        if (demand and evidence.window_at_pack == route.limit
                and evidence.bytes_at_pack == route.limit * BLOCK_BYTES
                and evidence.count_at_pack <= route.limit):
            route.limit = max(route.limit, min(MAX_ROUTE, route.limit + 1))
        if self.timeout_debt and self._cohort_ready():
            self.timeout_debt -= 1
            self.reset_health()

    def timeout(self, evidence: PackedRoute, now: float) -> None:
        if not self._current(evidence):
            return
        evidence.observed = True
        route = evidence.route
        route.last_activity = now
        self.reset_health()
        extra = [r for r in self.routes.values() if r.ordinal and not r.retiring]
        if not extra:
            # A sole supplied sender cannot shrink the session pool. The
            # existing account/DC governor still sees the real failure.
            return
        self.timeout_debt += 1
        if self.timeout_debt >= TIMEOUTS_TO_RETIRE:
            self.timeout_debt = 0
            self.retire(max(extra, key=lambda r: r.ordinal), now, reason="timeout")

    def reset_health(self) -> None:
        for route in self.routes.values():
            route.successes = 0

    def _cohort_target(self) -> int:
        used = {route.ordinal for route in self.routes.values()}
        ordinal = next((i for i in range(MAX_ROUTES) if i not in used), None)
        return 3 * (1 + (self.retirements[ordinal] if ordinal is not None else 0))

    def _cohort_ready(self) -> bool:
        required = self._cohort_target()
        return all(route.current() and route.successes >= required for route in self.routes.values())

    def can_expand(self, *, demand: bool, blocked: bool, now: float) -> bool:
        # Session growth is distinct from each route's window growth. It
        # requires every live lane's actual healthy replies, not all lanes
        # reaching their maximum. The provider's own admission can be stricter.
        if self.closed or not demand or blocked or now < self.retry_after or not 0 < len(self.routes) < MAX_ROUTES:
            return False
        return (self.timeout_debt == 0 and self._cohort_ready()
                and all(now - route.last_activity < IDLE_SECONDS for route in self.routes.values()))

    def retire(self, route: SenderRoute, now: float, *, reason: str, notify: bool = True) -> None:
        if not route.ordinal or route.retiring or self.routes.get(route.sender) is not route:
            return
        route.retiring = True
        # Old true raw results still settle and may report real server
        # waits/global faults, but cannot seed a new pool's health/debt.
        self.retire_epoch = object()
        if reason != "provider":
            # The provider closes healthy connections too, such as all extra
            # ones when the primary reconnects. That is not their failure.
            self._penalize(route.ordinal, now)
        self.reset_health()
        if notify and self.on_retire is not None:
            self.on_retire(route, reason)

    def _penalize(self, ordinal: int, now: float) -> None:
        self.retirements[ordinal] = min(MAX_RETIREMENTS, self.retirements[ordinal] + 1)
        self.retry_after = max(self.retry_after, now + RETIRE_COOLDOWN * (1 + self.retirements[ordinal]))

    def refused(self, now: float) -> None:
        """The provider could not open the next connection at all."""
        used = {route.ordinal for route in self.routes.values()}
        ordinal = next((i for i in range(1, MAX_ROUTES) if i not in used), None)
        if ordinal is not None:
            self._penalize(ordinal, now)
        self.reset_health()

    def idle(self, now: float) -> SenderRoute | None:
        # No socket manipulation: stop selecting an actually idle extra
        # route and ask its provider to remove it after the real drain.
        for route in sorted(self.routes.values(), key=lambda r: r.ordinal, reverse=True):
            if (route.ordinal and not route.retiring and not route.intentions
                    and self.load(route.sender) == (0, 0) and now - route.last_activity >= IDLE_SECONDS):
                self.retire(route, now, reason="idle")
                return route
        return None

    def remove(self, route: SenderRoute) -> bool:
        # A closed connection has settled every request it had accepted. A
        # caller that still intends to use it will pick another one.
        if not route.retiring or route.sender.is_connected() or self.routes.get(route.sender) is not route:
            return False
        del self.routes[route.sender]
        self.retire_epoch = object()
        self.reset_health()
        return True

    def blocked_by_orphans(self, permit, expired) -> bool:
        route = self.limited(permit.sender, permit.dc)
        if route is None:
            return False
        own = [old for old in expired if old.sender is permit.sender and old.dc == permit.dc and old.packed]
        return (len(own) >= route.limit or sum(old.amount for old in own) + permit.amount > route.limit * BLOCK_BYTES)
