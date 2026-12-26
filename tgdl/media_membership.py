"""Passive runtime media capacity from the currently authenticated Telegram self.

Only actual standard application self requests and verified current root
transport evidence are observed. Never issue an identity RPC, change a
control method's native wait/queue, or persist account identity information.
"""
from __future__ import annotations

import math
import time
from dataclasses import dataclass
from weakref import WeakKeyDictionary

from telethon import errors, functions, types

MEMBERSHIP_TTL = 24 * 60 * 60
_MAX_PENDING_SELF = 32
_MAX_PENDING_PRIMARY_MEDIA = 64
# Explicit current primary account/credential terminal errors only. An
# unrelated media DC credential, generic permission error or timeout is
# not an identity witness for the root authorization.
_PRIMARY_AUTH_LOST = (errors.AuthKeyDuplicatedError, errors.AuthKeyInvalidError,
                      errors.AuthKeyUnregisteredError, errors.SessionRevokedError,
                      errors.SessionExpiredError, errors.UserDeactivatedError,
                      errors.UserDeactivatedBanError)


def self_request(request) -> bool:
    return (isinstance(request, functions.users.GetUsersRequest)
            and len(request.id) == 1 and isinstance(request.id[0], types.InputUserSelf))


@dataclass(frozen=True)
class _Source:
    sender: object
    key_id: int
    generation: object
    dc: int


@dataclass(frozen=True)
class _Proof:
    source: _Source
    user_id: int
    premium: bool
    observed: float


class MediaMembership:
    def __init__(self, owner, clock=time.monotonic) -> None:
        self.owner = owner
        self._clock = clock
        self._sequence = self._applied = 0
        self._pending = WeakKeyDictionary()
        self._primary_media = WeakKeyDictionary()
        self._proof: _Proof | None = None
        self._verified: tuple[_Source, int] | None = None
        self._paid_active = False
        self._capacity_epoch = self._downgrade_epoch = 0

    def source(self) -> _Source | None:
        owner = self.owner
        if getattr(owner, "_tgdl_cdn_parent", owner) is not owner or owner._authorized is False:
            return None
        sender = owner._sender
        generation = sender._send_loop_handle
        key_id = getattr(sender.auth_key, "key_id", None)
        if (not key_id or generation is None or generation.done()
                or not owner.is_connected() or sender._reconnecting):
            return None
        return _Source(sender, key_id, generation, owner.session.dc_id)

    def _next(self) -> int:
        self._sequence += 1
        return self._sequence

    @staticmethod
    def _full_self(user) -> bool:
        return (isinstance(user, types.User) and user.is_self is True
                and not user.min and not user.deleted and not user.bot
                and type(user.id) is int and user.id > 0)

    def _apply(self, source, sequence, user, expected_id, *, verified: bool, started: float) -> None:
        if sequence < self._applied or source != self.source():
            return
        self._track_capacity()  # Observe any expiry before replacing evidence.
        self._applied = sequence
        current_id = self.owner._self_id
        if (self._full_self(user) and ((expected_id is not None and user.id != expected_id)
                                      or (current_id is not None and user.id != current_id))):
            # Two complete identity claims disagree. Discard the old
            # verification; do not correct the actual application's login,
            # cached self ID or control request outcome here.
            self._reject(source)
            return
        if not self._full_self(user):
            self._proof = None
            self._track_capacity()
            return
        if verified:
            self._verified = source, user.id
        self._proof = _Proof(source, user.id, user.premium is True, started)
        self._track_capacity()

    def watch(self, sender, request, future) -> None:
        if sender is not self.owner._sender or not self_request(request):
            return
        source = self.source()
        if source is None or future in self._pending:
            return
        seq = self._next()
        if len(self._pending) >= _MAX_PENDING_SELF:
            # An extraordinary burst cannot preserve an older paid proof
            # if potentially newer self observations are omitted.
            self._reject(source)
            return
        self._pending[future] = source, seq, self.owner._self_id, self._clock()
        if future.done():
            self._finish(future)
        else:
            future.add_done_callback(self._finish)

    def _finish(self, future) -> None:
        observed = self._pending.pop(future, None)
        if observed is None:
            return
        source, seq, expected_id, started = observed
        result = None
        if not future.cancelled() and isinstance(future.exception(), (errors.UnauthorizedError, errors.AuthKeyError)):
            if seq >= self._applied and source == self.source():
                self._reject(source)
                return
        if not future.cancelled() and future.exception() is None:
            response = future.result()
            if isinstance(response, (tuple, list)) and len(response) == 1:
                result = response[0]
        self._apply(source, seq, result, expected_id, verified=True, started=started)

    def watch_primary_media(self, sender, future) -> None:
        if sender is not self.owner._sender:
            return
        source = self.source()
        if source is None or future in self._primary_media:
            return
        if len(self._primary_media) >= _MAX_PENDING_PRIMARY_MEDIA:
            self._reject(source)
            return
        self._primary_media[future] = source
        if future.done():
            self._finish_primary_media(future)
        else:
            future.add_done_callback(self._finish_primary_media)

    def _reject(self, source) -> None:
        if source != self.source():
            return
        self._applied = self._next()
        self._verified = None
        self._proof = None
        self._track_capacity()

    def _finish_primary_media(self, future) -> None:
        source = self._primary_media.pop(future, None)
        if (source is not None and not future.cancelled()
                and isinstance(future.exception(), _PRIMARY_AUTH_LOST)):
            self._reject(source)

    def _observe_ready(self) -> None:
        # A real raw response can be done before its callback runs.
        # Revocation first; older in-progress proof cannot restore it.
        if self._primary_media:
            for future in tuple(self._primary_media):
                if future.done():
                    self._finish_primary_media(future)
        if self._pending:
            for future in tuple(self._pending):
                if future.done():
                    self._finish(future)

    def natural_self_update(self, updates, users) -> None:
        self._observe_ready()
        source = self.source()
        user_id = self.owner._self_id
        if (source is None or not user_id
                or not any(isinstance(update, types.UpdateUser) and update.user_id == user_id
                           for update in updates)):
            return
        # An ordered update stream and a GetUsers RPC have no shared
        # version clock: a possibly delayed positive vector cannot grant
        # or extend Premium. A negative/incomplete self event can only
        # withdraw proof and fence older outstanding queries.
        matching = [user for user in users if getattr(user, "id", None) == user_id]
        current = matching[0] if len(matching) == 1 else None
        if self._full_self(current) and current.premium is True:
            if self._verified == (source, user_id) and not self.premium():
                self._proof = None
                self._track_capacity()
            return
        # The ordinary application can already know its actual self ID
        # before our first verified profile returns. Such a matching
        # negative/incomplete event must fence that earlier in-flight
        # self query too, without treating the update as paid evidence.
        self._apply(source, self._next(), current, user_id, verified=False,
                    started=self._proof.observed if self._proof else -math.inf)

    def identity(self):
        return self.source(), self.owner._self_id

    def verified_current_identity(self) -> bool:
        """Existing passive, standard full self proof for this generation."""
        self._observe_ready()
        source, user_id = self.identity()
        return bool(source is not None and user_id and self._verified == (source, user_id)
                    and self._proof is not None
                    and (self._proof.source, self._proof.user_id) == (source, user_id))

    def _fresh(self, identity=None) -> bool:
        proof = self._proof
        return bool(proof and (proof.source, proof.user_id) == (self.identity() if identity is None else identity)
                    and not self.owner._tgdl_monitor_connection_unverified
                    and self._clock() - proof.observed < MEMBERSHIP_TTL)

    def _track_capacity(self, identity=None) -> bool:
        paid = bool(self._fresh(identity) and self._proof.premium)
        if paid != self._paid_active:
            self._paid_active = paid
            self._capacity_epoch += 1
            if not paid:
                self._downgrade_epoch = self._capacity_epoch
        return paid

    def premium(self) -> bool:
        self._observe_ready()
        return self._track_capacity()

    def capacity_snapshot(self):
        # Remember even a downgrade followed by a new real proof before
        # the next network admission; discard the interrupted healthy credit.
        self._observe_ready()
        identity = self.identity()
        paid = self._track_capacity(identity)
        return paid, identity, (self._capacity_epoch, self._downgrade_epoch)
