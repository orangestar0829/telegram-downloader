"""Read-only, event-level native media connection diagnostics.

These identifiers are random local labels, never derived from Telegram IDs,
addresses, authorization data, session storage or request payloads.
"""
from __future__ import annotations

import asyncio
import re
import time
from dataclasses import dataclass, field
from uuid import uuid4
from weakref import ReferenceType, ref


def _anonymous_id() -> str:
    try:
        return uuid4().hex
    except Exception:
        return "unknown"


@dataclass(frozen=True)
class MediaTrace:
    token: str = field(default_factory=_anonymous_id)
    started: float = field(default_factory=time.monotonic)

    def age(self, now: float) -> str:
        return f"{max(0.0, now - self.started):.3f}"


def exception_class(error) -> str:
    # Never use str(error), repr(error), request/state reprs, or endpoint data.
    name = type(error).__name__ if isinstance(error, BaseException) else ""
    return name if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", name) else "unknown"


@dataclass(frozen=True)
class TerminalObservation:
    future: ReferenceType
    generation: ReferenceType


def _stored_terminal(state: dict):
    # Pinned Telethon's _disconnected property creates a completed Future
    # when first read. Never invoke that property merely for diagnostics.
    if "_MTProtoSender__disconnected" in state:
        return state["_MTProtoSender__disconnected"]
    return state.get("_disconnected")  # An already stored explicit fixture value.


def observe_live_terminal(sender) -> TerminalObservation | None:
    """Remember only a pending terminal Future of an already connected loop."""
    try:
        state = vars(sender)
        pending = _stored_terminal(state)
        generation = state.get("_send_loop_handle")
        if (state.get("_user_connected") is True and state.get("_connection") is not None
                and isinstance(pending, asyncio.Future) and not pending.done()
                and isinstance(generation, asyncio.Future) and not generation.done()):
            return TerminalObservation(ref(pending), ref(generation))
    except Exception:
        pass
    return None


def _terminal(sender, evidence) -> tuple[str, str]:
    if evidence is None:
        return "unknown", "unknown"
    try:
        state = vars(sender)
        ended = evidence.future()
        generation = evidence.generation()
        # A natural reconnect can retain the same terminal Future, even as
        # it changes the send loop. Neither an old generation's evidence nor
        # a new Future can confirm termination of the observed generation.
        if (ended is None or ended is not _stored_terminal(state)
                or generation is None or generation is not state.get("_send_loop_handle")
                or state.get("_user_connected") is not False
                or "_connection" not in state or state["_connection"] is not None
                or not ended.done()):
            return "unknown", "unknown"
        if ended.cancelled():
            return "cancelled", "CancelledError"
        # Inspect the already-completed native Future without retrieving
        # its exception or changing asyncio's unhandled-error bookkeeping.
        error = getattr(ended, "_exception", None)
        return ("error", exception_class(error)) if error is not None else ("complete", "none")
    except Exception:
        return "unknown", "unknown"


def media_counts(sender) -> dict:
    """A snapshot of this sender's tracked raw requests, not its capacity."""
    names = ("tracked_count", "tracked_bytes", "raw_unsettled_count", "raw_unsettled_bytes",
             "packed_tracked_count", "packed_tracked_bytes", "packed_unsettled_count", "packed_unsettled_bytes")
    unknown = dict.fromkeys(names, "unknown")
    tracked = getattr(sender, "_tgdl_native_media_futures", None)
    if not isinstance(tracked, dict):
        return unknown
    values = dict.fromkeys(names, 0)
    for raw, permit in tracked.items():
        amount = getattr(permit, "amount", None)
        if (not isinstance(raw, asyncio.Future) or getattr(permit, "raw", None) is not raw
                or getattr(permit, "sender", None) is not sender
                or type(amount) is not int or amount < 0
                or type(getattr(permit, "packed", None)) is not bool):
            return unknown
        values["tracked_count"] += 1
        values["tracked_bytes"] += amount
        if permit.packed:
            values["packed_tracked_count"] += 1
            values["packed_tracked_bytes"] += amount
        if not raw.done():
            values["raw_unsettled_count"] += 1
            values["raw_unsettled_bytes"] += amount
            if permit.packed:
                values["packed_unsettled_count"] += 1
                values["packed_unsettled_bytes"] += amount
    return values


def permit_generation(sender, permits) -> str:
    # This is the permit's recorded send-loop identity, not a claim about
    # which socket still carries a retransmission or a physical packet.
    current = getattr(sender, "_send_loop_handle", None)
    generations = [getattr(p, "transport", None) for p in permits]
    if not generations:
        return "none"
    if current is None or any(g is None for g in generations):
        return "unknown"
    matches = [g is current for g in generations]
    return "current" if all(matches) else "mixed" if any(matches) else "previous"


def _fields(manager, pool, member, sender, *, event, reason, error=None, dc=None):
    now = time.monotonic()
    if pool is not None:
        dc = pool.dc
        trace = member.trace if member is not None else pool.primary_trace
        pool_id, pool_age = pool.trace.token, pool.trace.age(now)
        sender_id, sender_age = trace.token, trace.age(now)
        role = "extra" if member is not None else "original"
        routes = list(pool.routes.routes.values())
        route_count = len(routes)
        registered = manager._pools.get(pool.dc) is pool
        active_routes = sum(registered and not pool.routes.closed and route.current() for route in routes)
        members = [a for a in manager.members if a.pool is pool]
        member_count = len(members)
        ready_members = sum(a.ready and not a.retiring for a in members)
        evidence = (getattr(member, "diagnostic_terminal", None) if member is not None
                    else getattr(pool, "diagnostic_terminal", None))
    else:
        evidence = None
        pool_id = pool_age = sender_id = sender_age = role = "unknown"
        route_count = active_routes = member_count = ready_members = registered = "unknown"
    terminal, terminal_class = _terminal(sender, evidence)
    counts = media_counts(sender)
    tracked = getattr(sender, "_tgdl_native_media_futures", None)
    generation = (permit_generation(sender, [p for raw, p in tracked.items() if not raw.done()])
                  if counts["tracked_count"] != "unknown" else "unknown")
    return {
        "event": event, "reason": reason,
        "dc": dc if type(dc) is int and dc > 0 else "unknown",
        "role": role, "pool_id": pool_id, "sender_id": sender_id,
        "pool_age_s": pool_age, "sender_observed_age_s": sender_age,
        "pool_registered": ("yes" if registered is True else "no" if registered is False else "unknown"),
        "routes": route_count, "active_routes": active_routes,
        "members": member_count, "ready_members": ready_members,
        **counts, "raw_permit_generation": generation,
        "error_class": exception_class(error),
        "terminal": terminal, "terminal_class": terminal_class,
    }


def _format(fields: dict) -> str:
    return "｜media_diag " + " ".join(f"{key}={value}" for key, value in fields.items())


def lifecycle_suffix(manager, pool, member=None, *, event, reason, error=None) -> str:
    try:
        sender = member.sender if member is not None else pool.primary
        return _format(_fields(manager, pool, member, sender, event=event, reason=reason, error=error))
    except Exception:
        # An optional diagnostic must never interfere with a real transfer.
        return "｜media_diag unknown"


def lost_reply_suffix(sender, lost, *, blocked_orphans: bool) -> str:
    """Decorate the already-decided watchdog message; never decide recovery."""
    try:
        dcs = {p.dc for p in lost}
        dc = next(iter(dcs)) if len(dcs) == 1 else None
        owners = {p.scope.owner for p in lost}
        manager = getattr(next(iter(owners)), "_tgdl_media_assist", None) if len(owners) == 1 else None
        member = getattr(sender, "_tgdl_media_assist_member", None)
        pool = None
        if manager is not None:
            route = member.pool.routes.routes.get(sender) if member is not None else None
            if (member is not None and member in manager.members and member.sender is sender
                    and member.pool.dc == dc and manager._pools.get(dc) is member.pool
                    and route is not None and route.generation is getattr(sender, "_send_loop_handle", None)):
                pool = member.pool
            else:
                member = None
                candidate = manager._pools.get(dc)
                if (candidate is not None and candidate.primary is sender
                        and candidate.primary_loop is getattr(sender, "_send_loop_handle", None)
                        and candidate.connection is getattr(sender, "_connection", None)):
                    pool = candidate
        fields = _fields(manager, pool, member, sender, event="reply_watch_restart",
                         reason="blocked_orphans" if blocked_orphans else "reply_timeout", dc=dc)
        fields.update(lost_scopes=len({p.scope for p in lost}),
                      lost_count=len(lost), lost_request_bytes=sum(p.amount for p in lost),
                      lost_permit_generation=permit_generation(sender, lost))
        return _format(fields)
    except Exception:
        return "｜media_diag unknown"
