"""Up to seven more official media-only connections per DC of a native account.

This module deliberately does not establish accounts, read/write sessions,
expand the media request budget, or own file dispatch/publication policy.
"""
from __future__ import annotations

import asyncio
import ipaddress
import math
import os
import time
from contextlib import contextmanager, nullcontext
from contextvars import Context, ContextVar
from copy import copy
from dataclasses import dataclass, field
from weakref import ref

from telethon import errors, functions, types
from telethon.crypto import AuthKey
from telethon.network.connection import ConnectionTcpAbridged, ConnectionTcpFull, ConnectionTcpIntermediate
from telethon.network.mtprotosender import MTProtoSender
from telethon.tl.alltlobjects import LAYER

from tgdl.async_cleanup import join_cleanup
from tgdl.media_observability import MediaTrace, TerminalObservation, lifecycle_suffix, observe_live_terminal
from tgdl.media_routes import MAX_ROUTES, SenderPoolPolicy, supplied_sender_gate
from tgdl.media_transport import (
    MediaAuthorizationCapacityUnavailable, MediaAuthorizationUnavailable, actual_media_dc, install_native_sender,
)
from tgdl.monitor_rpc import MEDIA_WAIT_ERRORS, MediaTransferFailure

CONNECT_SECONDS = 5.0
IDLE_SECONDS = 60.0
DRAIN_GRACE_SECONDS = 30.0
# A connection removed for timeouts may still answer what it already accepted.
# After this long the rest is sent again on the remaining connections.
TIMEOUT_DRAIN_SECONDS = 8.0
CONFIG_RETRY_SECONDS = 120.0
CONFIG_RENEW_SECONDS = 300.0
MAX_REVOKED_IDENTITIES = 64
EXPERIMENT_ENV = "TGDL_NATIVE_MEDIA_ASSIST"


def experiment_enabled() -> bool:
    # On unless switched off. It changes no membership.
    return os.environ.get(EXPERIMENT_ENV, "").strip().lower() not in {"0", "false", "no", "off"}


_TCP_CONNECTIONS = (ConnectionTcpFull, ConnectionTcpAbridged, ConnectionTcpIntermediate)
_AUTH_ERRORS = tuple(t for name in (
    "AuthKeyNotFound", "AuthKeyDuplicatedError", "AuthKeyInvalidError",
    "AuthKeyUnregisteredError", "SessionRevokedError", "SessionExpiredError",
    "UserDeactivatedError", "UserDeactivatedBanError", "UnauthorizedError",
) if isinstance(t := getattr(errors, name, None), type))


# These are explicit shared-credential/identity failures, unlike a
# media-only endpoint that simply has not registered this existing key.
_SHARED_AUTH_LOST = tuple(getattr(errors, name) for name in (
    "AuthKeyDuplicatedError", "AuthKeyInvalidError", "SessionRevokedError",
    "SessionExpiredError", "UserDeactivatedError", "UserDeactivatedBanError",
) if isinstance(getattr(errors, name, None), type))
_ACCOUNT_AUTH_LOST = (errors.UserDeactivatedError, errors.UserDeactivatedBanError)


class MediaAssistUnavailable(MediaTransferFailure):
    """Local auxiliary transport is unavailable; never a fake Telegram wait."""


def unwrap_rpc(request):
    while isinstance(request, (functions.InvokeWithLayerRequest,
                               functions.InitConnectionRequest,
                               functions.InvokeWithoutUpdatesRequest)):
        request = request.query
    return request


def _address(value):
    try:
        return ipaddress.ip_address(value)
    except (TypeError, ValueError):
        return None


def _same_endpoint(left, right):
    if left is None or right is None:
        return False
    address = _address(left.ip_address)
    return address is not None and address == _address(right.ip_address) and left.port == right.port


def verified_endpoint(config, *, dc: int, ipv6: bool, now: float):
    if not isinstance(config, types.Config) or getattr(config, "test_mode", False):
        return None
    expires = getattr(config, "expires", None)
    try:
        if expires is None or expires.timestamp() <= now:
            return None
    except (AttributeError,TypeError,ValueError,OverflowError):
        return None
    options = config.dc_options
    if not isinstance(options, (list, tuple)):
        return None
    for option in options:
        if (not isinstance(option, types.DcOption) or option.id != dc
                or not option.media_only or option.cdn or option.tcpo_only or option.secret
                or bool(option.ipv6) != ipv6 or not 0 < option.port <= 65535):
            continue
        address = _address(option.ip_address)
        if address is None or (address.version == 6) != ipv6:
            continue
        # An endpoint also advertised as non-media is not unambiguously a
        # dedicated media-only service. No fallback to an ordinary DC IP.
        if any(isinstance(o, types.DcOption) and o.id == dc and _same_endpoint(o, option)
               and (not o.media_only or o.cdn) for o in options):
            continue
        return option
    return None


class _AuthorizedMediaSender(MTProtoSender):
    async def _try_gen_auth_key(self, attempt):
        # Only an existing authorization is supported for this media-only
        # session. Never let a vanished/invalid in-memory key turn the trial
        # into another authorization handshake or a new account login.
        raise MediaAssistUnavailable("原有授权不可核实，未启用辅助媒体线")


async def close_sender(sender, error=None) -> None:
    """Close a connection of our own; `error` goes to its unanswered requests."""
    wire = sender._connection
    try:
        if error is None:
            await sender.disconnect()
        else:
            # Pinned sender.disconnect cancels its own reconnect task
            # before terminal _disconnect. Preserve that lifecycle but
            # supply the real local generation-loss error for consumers.
            if sender._reconnect_task is not None:
                sender._reconnect_task.cancel()
                await asyncio.gather(sender._reconnect_task, return_exceptions=True)
            await sender._disconnect(error=error)
    finally:
        # Pinned connect may be cancelled after publishing a writer but
        # before Connection._connected. Only our extra writer is owned.
        writer = getattr(wire, "_writer", None)
        if writer is not None and not writer.is_closing():
            writer.close()
            try:
                await asyncio.wait_for(writer.wait_closed(), timeout=CONNECT_SECONDS)
            except (OSError, asyncio.TimeoutError):
                pass
        ended = sender._disconnected
        if ended.done() and not ended.cancelled():
            ended.exception()  # Its requests already carry this error.


def _key_identity(sender):
    # The pinned library has already derived this identity. Do not read
    # raw key bytes, serialize the holder, or put the identity in logs.
    key = getattr(sender, "auth_key", None)
    if not isinstance(key, AuthKey) or not key:
        return None
    identity = key.key_id
    return identity if isinstance(identity, int) and identity else None


@dataclass(frozen=True, repr=False)
class _AuthorizationIdentity:
    account_id: int | None
    root_key_id: int | None
    dc: int
    key_id: int | None
    generation: object

    @property
    def context(self):
        return ((self.account_id, self.root_key_id)
                if self.account_id is not None and self.root_key_id is not None else None)

    @property
    def credential(self):
        return ((self.account_id, self.key_id)
                if self.account_id is not None and self.key_id is not None else None)


@dataclass(eq=False)
class _Pool:
    """The connections of one DC, for one generation of its original connection."""
    primary: MTProtoSender
    connection: object
    primary_loop: object
    dc: int
    authorization: _AuthorizationIdentity
    routes: SenderPoolPolicy
    last_used: float
    on_primary_end: object = None
    trace: MediaTrace = field(default_factory=MediaTrace)
    primary_trace: MediaTrace = field(default_factory=MediaTrace)
    diagnostic_terminal: TerminalObservation | None = None


@dataclass(eq=False)
class _Auxiliary:
    pool: _Pool
    endpoint: types.DcOption
    sender: MTProtoSender | None = None
    setup: asyncio.Task | None = None
    trial: bool = False  # One request is proving this connection.
    trial_raw: asyncio.Future | None = None
    trial_verified: bool = False
    ready: bool = False
    retiring: bool = False
    calls: int = 0
    idle_timer: asyncio.TimerHandle | None = None
    drain_timer: asyncio.TimerHandle | None = None
    close_task: asyncio.Task | None = None
    terminal_error: Exception | None = None
    trace: MediaTrace = field(default_factory=MediaTrace)
    diagnostic_retire_reason: str = "unknown"
    diagnostic_close_reason: str = "unknown"
    diagnostic_terminal: TerminalObservation | None = None


def _auxiliary(sender) -> _Auxiliary | None:
    return getattr(sender, "_tgdl_media_assist_member", None)


@dataclass(eq=False)
class _SelectedCall:
    finished: bool = False
    raised: BaseException | None = None
    authorization_error: BaseException | None = None
    authorization_identity: _AuthorizationIdentity | None = None


_selected_call: ContextVar[_SelectedCall | None] = ContextVar("tgdl_auxiliary_call", default=None)


class MediaAssist:
    def __init__(self, owner) -> None:
        self.owner = owner
        self.enabled = experiment_enabled()
        self.config = None
        self._config_source = None
        self._config_date = None
        self._config_signature = None
        self._config_conflict = False
        self._config_pending = {}
        self._config_request: asyncio.Task | None = None
        self._config_due = -math.inf
        self._endpoints = {}
        self.closed = False  # Until the account connects again.
        self._pools: dict[int, _Pool] = {}
        self._former: dict[int, _Pool] = {}
        self.members: list[_Auxiliary] = []  # Every extra connection not yet closed.
        self._refused = set()  # Media endpoints that do not know the existing key.
        self.fatal: BaseException | None = None
        self._fatal_context = None
        self._invalid_context = None
        self._identity_capacity_exhausted = False
        self._revoked_keys = set()
        self._raw_auth_observations = {}
        self.logged: set[str] = set()

    def _log_event(self, reason: str) -> None:
        try:
            print(f"[网络诊断] 原生媒体专线｜{reason}")
        except Exception:
            pass  # Logging must not interrupt the original transport lifecycle.

    def _lifecycle(self, text: str, pool: _Pool, member=None, *, event: str,
                   reason: str, error=None) -> None:
        try:
            self._log_event(text + lifecycle_suffix(self, pool, member, event=event, reason=reason, error=error))
        except Exception:
            pass  # Optional diagnostics never govern transport.

    def _log_once(self, reason: str, *, pool=None, member=None, event="notice",
                  diagnostic_reason="unknown", error=None) -> None:
        if reason in self.logged:
            return
        self.logged.add(reason)
        if pool is None:
            self._log_event(reason)
        else:
            self._lifecycle(reason, pool, member, event=event, reason=diagnostic_reason, error=error)

    @staticmethod
    def _options_signature(config):
        # Compare dedicated-connection metadata, normalized so different
        # IPv6 spellings are not an artificial endpoint conflict.
        if not isinstance(config.dc_options, (tuple, list)):
            return None
        return (config.expires, bool(config.test_mode), frozenset(
            (o.id, str(_address(o.ip_address)), o.port, bool(o.ipv6), bool(o.media_only),
             bool(o.cdn), bool(o.tcpo_only), bool(o.secret), bool(o.static), bool(o.this_port_only))
            for o in config.dc_options if isinstance(o, types.DcOption)
        ))

    def _source_current(self, source):
        if source is None:
            return False
        sender, wire, generation = source
        return bool(sender is self.owner._sender and sender._connection is wire
                    and sender._send_loop_handle is generation
                    and self._route_valid(sender, actual_media_dc(self.owner, sender)))

    def observe_config(self, sender, future):
        # Capture the actual owner/main GetConfig sender generation before
        # processing its raw response. Initial connect can precede self ID.
        self._config_pending[future] = (sender, sender._connection, sender._send_loop_handle)
        future.add_done_callback(self.record_config)

    def _refresh_config(self):
        # A revoked endpoint's raw response may be done while its
        # scheduled callback has not yet executed. Recheck on final dispatch.
        for future in tuple(self._config_pending):
            if future.done():
                self.record_config(future)

    def record_config(self, future) -> None:
        source = self._config_pending.pop(future, None)
        if source is None or not self.enabled or future.cancelled() or future.exception() is not None:
            return
        result = future.result()
        if (not isinstance(result, types.Config) or not self._source_current(source)
                or result.this_dc != actual_media_dc(self.owner, source[0])):
            return
        try:
            received_date = result.date.timestamp()
        except (AttributeError, TypeError, ValueError, OverflowError):
            return
        signature = self._options_signature(result)
        if self._config_date is not None and received_date < self._config_date:
            return  # Delayed earlier Config can never resurrect an endpoint.
        if received_date == self._config_date and signature != self._config_signature:
            self._config_conflict = True
        elif self._config_date is None or received_date > self._config_date:
            self._config_conflict = False
            self._config_date = received_date
            self._config_signature = signature
        self.config = result if not self._config_conflict else None
        self._config_source = source
        self._endpoints.clear()
        self._drop_unverified()

    def _refresh_authorization(self):
        # Raw Future completion precedes its scheduled observer. A main
        # permit or packer ready in the same event-loop turn must still see
        # the actual media authorization result before a new packet.
        for future in tuple(self._raw_auth_observations):
            if future.done():
                self._media_done(future)

    def authorization_identity(self, sender, dc=None):
        return _AuthorizationIdentity(
            getattr(self.owner._mb_entity_cache, "self_id", None) or None,
            _key_identity(self.owner._sender),
            actual_media_dc(self.owner, sender) if dc is None else dc,
            _key_identity(sender),
            getattr(sender, "_send_loop_handle", None),
        )

    def _owner_context(self):
        account = getattr(self.owner._mb_entity_cache, "self_id", None)
        root_key = _key_identity(self.owner._sender)
        return (account, root_key) if account and root_key is not None else None

    @property
    def authorization_invalid(self):
        return self._invalid_context is not None and self._invalid_context == self._owner_context()

    def media_authorization_blocked(self, identity=None, sender=None):
        self._refresh_authorization()
        context = self._owner_context()
        if self.authorization_invalid or self._identity_capacity_exhausted:
            return True
        if identity is None:
            return False
        if identity.credential is not None and identity.credential in self._revoked_keys:
            return True
        # A formerly accepted local RequestState must not be replayed under
        # a different account/key; ordinary same-key reconnect is allowed.
        return sender is not None and (identity.key_id != _key_identity(sender)
                                       or identity.context != context)

    def authorization_rejection(self, identity=None, sender=None):
        if not self.media_authorization_blocked(identity,sender):
            return None
        if self._identity_capacity_exhausted:
            return MediaAuthorizationCapacityUnavailable()
        return MediaAuthorizationUnavailable()

    def _stash_authorization_error(self, error, identity):
        context = self._owner_context()
        if (identity is not None and context is not None
                and (identity.context == context or self._related_credential(identity))):
            self.fatal = error
            self._fatal_context = context
            self._log_event("已退役媒体调用收到真实授权异常")
        else:
            # An already retired old account/key's original caller still
            # receives its error if interested. A new identity never gets
            # that stale error injected into its own request.
            self._log_event(f"已退役旧身份媒体调用收到真实授权异常（{type(error).__name__}），不影响当前身份")

    def raise_pending_auth(self, identity=None):
        if (not self.enabled and self.fatal is None and self._invalid_context is None
                and not self._identity_capacity_exhausted):
            return
        self._refresh_authorization()
        if self.fatal is not None:
            error, self.fatal = self.fatal, None
            context, self._fatal_context = self._fatal_context, None
            if context is not None and context == self._owner_context():
                raise error
            self._log_event(f"旧身份授权异常（{type(error).__name__}），不影响当前身份")
        rejection = self.authorization_rejection(identity)
        if rejection is not None:
            raise rejection

    def _related_credential(self, identity):
        context = self._owner_context()
        if (context is None or identity.account_id != context[0]
                or identity.key_id is None):
            return False
        if identity.key_id == context[1]:
            return True
        # The raw may have entered the real sender before this helper
        # existed. Re-evaluate the current/pending trial's exact identity
        # when its true result arrives, regardless of sender object/DC.
        return any(a.pool.authorization.context == context
                   and identity.key_id == a.pool.authorization.key_id
                   and _key_identity(a.pool.primary) == identity.key_id
                   and (a.sender is None or _key_identity(a.sender) == identity.key_id)
                   for a in self.members)

    def _remember_revoked(self, identity):
        credential = identity.credential
        if credential is None or credential in self._revoked_keys or self._identity_capacity_exhausted:
            return
        if len(self._revoked_keys) >= MAX_REVOKED_IDENTITIES:
            # Do not evict or forget this overflowed real identity. Changing
            # the main or DC key cannot make that same exported key safe.
            # Permanently stop media for this one runtime instance, not an
            # unrelated account instance or its normal control/ACK path.
            self._identity_capacity_exhausted = True
            self._log_event("本地媒体授权身份保护记录已满，停止本实例媒体准入")
            self.owner._tgdl_transport.authorization_invalidated(MediaAuthorizationCapacityUnavailable)
            self._drain_all("本地媒体授权身份保护记录已满，停止使用额外连接", diagnostic_reason="identity_capacity")
            return
        self._revoked_keys.add(credential)
        self.owner._tgdl_transport.authorization_identity_changed()

    def _note_authorization_loss(self, error, identity):
        if not isinstance(error, _SHARED_AUTH_LOST):
            return
        self._remember_revoked(identity)
        context = self._owner_context()
        if not (self._related_credential(identity) or
                (context is not None and identity.context == context and isinstance(error, _ACCOUNT_AUTH_LOST))):
            return
        if self.authorization_invalid:
            return
        self._invalid_context = context
        self._log_event("服务端确认关联媒体授权失效，停止本实例原生媒体准入")
        self.owner.disable_monitor_recovery()
        self.owner._tgdl_transport.authorization_invalidated()
        self._drain_all("已确认关联授权异常，停止使用额外连接", diagnostic_reason="authorization_loss", error=error)

    def _route_valid(self, primary, dc) -> bool:
        if (self.closed or not isinstance(primary, MTProtoSender) or not dc
                or not primary.is_connected() or primary._reconnecting
                or primary._send_loop_handle is None or primary._send_loop_handle.done()
                or not isinstance(primary.auth_key, AuthKey) or not primary.auth_key):
            return False
        wire = primary._connection
        connection_cls = self.owner._connection
        try:
            return bool(type(wire) is connection_cls and connection_cls in _TCP_CONNECTIONS
                        and wire._connected and wire._proxy == self.owner._proxy
                        and wire._local_addr == self.owner._local_addr
                        and actual_media_dc(self.owner, primary) == dc
                        and (ipaddress.ip_address(wire._ip).version == 6) == bool(self.owner._use_ipv6))
        except (AttributeError, ValueError):
            return False

    def _base_valid(self, primary, dc) -> bool:
        return (not getattr(self.owner, "_tgdl_monitor_connection_unverified", False)
                and self._owner_context() is not None and _key_identity(primary) is not None
                and self._route_valid(primary, dc))

    def _current(self, pool: _Pool) -> bool:
        return bool(supplied_sender_gate(pool.primary) is self.owner._tgdl_transport
                    and self._base_valid(pool.primary, pool.dc) and pool.primary._connection is pool.connection
                    and pool.primary._send_loop_handle is pool.primary_loop
                    and pool.authorization.context == self._owner_context()
                    and pool.authorization.key_id == _key_identity(pool.primary))

    def _usable(self, a: _Auxiliary) -> bool:
        return bool(not self.closed and not a.retiring and self._current(a.pool) and self._endpoint_current(a)
                    and (a.sender is None or (supplied_sender_gate(a.sender) is self.owner._tgdl_transport
                                              and _key_identity(a.sender) == a.pool.authorization.key_id)))

    def _endpoint(self, primary, dc):
        self._refresh_config()
        if self.config is None or not self._base_valid(primary, dc) or not self._source_current(self._config_source):
            return None
        now, ipv6 = time.time(), bool(self.owner._use_ipv6)
        if (dc, ipv6) not in self._endpoints:
            self._endpoints[dc, ipv6] = verified_endpoint(self.config, dc=dc, ipv6=ipv6, now=now)
        endpoint = self._endpoints[dc, ipv6]
        if endpoint is None or self.config.expires.timestamp() <= now:
            return None
        if (primary is self.owner._sender
                and _address(endpoint.ip_address) == _address(primary._connection._ip)
                and endpoint.port == primary._connection._port):
            return None  # Never open a second parallel main-control endpoint.
        return endpoint

    def _endpoint_current(self, a):
        # A newer or now expired official Config can revoke our choice.
        # Stop new dispatch to the old address; previously accepted raw
        # requests still retain their proven transport lifetime.
        return _same_endpoint(self._endpoint(a.pool.primary, a.pool.dc), a.endpoint)

    def _config_ending(self) -> bool:
        return (self.config is None or not self._source_current(self._config_source)
                or self.config.expires.timestamp() - time.time() < CONFIG_RENEW_SECONDS)

    def _renew_config(self) -> None:
        """Ask for the official endpoints again once the known ones go stale."""
        now = time.monotonic()
        if now < self._config_due or (self._config_request is not None and not self._config_request.done()):
            return
        self._config_due = now + CONFIG_RETRY_SECONDS
        # Not a part of the media call that noticed it.
        self._config_request = Context().run(asyncio.create_task, self._fetch_config())

    async def _fetch_config(self) -> None:
        try:
            await self.owner(functions.help.GetConfigRequest())
        except Exception as exc:
            self._log_event(f"官方端点列表未能更新（{type(exc).__name__}），稍后再试")

    def owns(self, sender) -> bool:
        return getattr(sender, "_tgdl_media_assist_owner", None) is self

    def can_send(self, sender, scope) -> bool:
        if not self.owns(sender):
            return True
        a = _auxiliary(sender)
        return bool(self._usable(a) and sender.is_connected() and not sender._reconnecting
                    and (a.ready or not self.owner._tgdl_media_waits.has_any_wait()))

    def trial_rejection(self, sender):
        if self.owns(sender) and not _auxiliary(sender).ready and self.owner._tgdl_media_waits.has_any_wait():
            return MediaAssistUnavailable("服务端等待期间暂停新媒体连接试探")
        return None

    def moved(self, sender, error) -> bool:
        """Is this failure only the loss of one extra connection?

        The request then never got an answer, and its caller never got a
        block: it is simply sent again on one of the remaining connections.
        """
        if self.closed or not self.owns(sender):
            return False
        if isinstance(error, MediaAssistUnavailable):
            return True
        if isinstance(error, _AUTH_ERRORS):
            return not isinstance(error, _SHARED_AUTH_LOST)
        return not sender.is_connected() and not isinstance(error, (errors.RPCError, MediaAuthorizationUnavailable))

    def _of(self, pool: _Pool) -> list[_Auxiliary]:
        return [a for a in self.members if a.pool is pool]

    def _pool(self, primary, dc) -> _Pool | None:
        pool = self._pools.get(dc)
        if pool is not None:
            if self._current(pool):
                return pool if pool.primary is primary else None
            self._end(pool, "原媒体连接代际已变化，关闭额外连接", diagnostic_reason="original_generation_changed")
        gate = self.owner._tgdl_transport
        identity = self.authorization_identity(primary, dc)
        if (supplied_sender_gate(primary) is not gate or not self._base_valid(primary, dc)
                or self.media_authorization_blocked(identity)):
            return None
        routes = SenderPoolPolicy(gate, dc, retire=self._timed_out)
        now = gate._clock()
        former = self._former.get(dc)
        if former is not None and now - former.last_used < IDLE_SECONDS:
            routes.inherit(former.routes)  # A reconnect does not forgive earlier timeouts.
        try:
            routes.register(primary)
            gate.set_route_policy(routes)
        except ValueError:
            return None
        self._former.pop(dc, None)
        pool = _Pool(primary, primary._connection, primary._send_loop_handle, dc, identity, routes, now)
        # Observes the exact original sender's real loop. When that ends, only
        # the independently owned extra connections are closed.
        pool.on_primary_end = lambda _: self._end(pool, "原媒体连接代际已终止，关闭额外连接", diagnostic_reason="original_loop_ended")
        pool.primary_loop.add_done_callback(pool.on_primary_end)
        self._pools[dc] = pool
        pool.diagnostic_terminal = observe_live_terminal(primary)
        self._lifecycle("原媒体连接代际已登记", pool, event="pool_start", reason="registered")
        return pool

    def _end(self, pool: _Pool, reason: str, *, diagnostic_reason="unknown") -> None:
        if self._pools.get(pool.dc) is not pool:
            return
        del self._pools[pool.dc]
        self._former[pool.dc] = pool
        pool.primary_loop.remove_done_callback(pool.on_primary_end)
        self.owner._tgdl_transport.clear_route_policy(pool.routes)
        self._lifecycle("原媒体连接代际结束登记", pool, event="pool_end", reason=diagnostic_reason)
        self._notice_lost()  # Before closing the healthy ones, which is not their failure.
        for a in self._of(pool):
            self._close(a, reason, diagnostic_reason=diagnostic_reason)

    def select(self, primary, request, scope):
        if (not self.enabled or self.closed or not isinstance(request, functions.upload.GetFileRequest)
                or scope is None or not scope.summary):
            return primary
        pool = self._pool(primary, actual_media_dc(self.owner, primary))
        if pool is None:
            return primary
        now = self.owner._tgdl_transport._clock()
        if now - pool.last_used >= IDLE_SECONDS:
            pool.routes.forget()
        pool.last_used = now
        self._drop_unverified()
        members = self._of(pool)
        if members and self._config_ending():
            self._renew_config()
        # A dial or trial can have started before the wait arrived. Keep
        # healthy ready connections usable, but do not admit a new route.
        if not self.owner._tgdl_media_waits.has_any_wait():
            for a in members:
                if a.trial_verified and not a.ready and not a.retiring:
                    self._activate(a)
            self._expand(pool, scope, now)
            for a in members:
                if not (a.ready or a.trial_verified or a.trial or a.retiring
                        or a.setup is not None or a.sender._reconnecting):
                    a.trial = True
                    return self._take(a)
        a = _auxiliary(pool.routes.choose(request.limit))
        return self._take(a) if a is not None else primary

    def _take(self, a: _Auxiliary) -> MTProtoSender:
        a.calls += 1
        self._touch(a)
        return a.sender

    def _expand(self, pool: _Pool, scope, now: float) -> None:
        if any(not a.ready or a.retiring for a in self._of(pool)):
            return  # One change at a time, each judged by its own replies.
        if sum(a.pool.dc == pool.dc for a in self.members) >= MAX_ROUTES - 1:
            return  # Those of an earlier generation count until they are really closed.
        if (not pool.routes.can_expand(demand=True, blocked=self.owner._tgdl_media_waits.has_any_wait(), now=now)
                or not self.owner._tgdl_transport.wants_route(pool.dc, scope)
                or (pool.dc, pool.authorization.key_id) in self._refused):
            return
        endpoint = self._endpoint(pool.primary, pool.dc)
        if endpoint is None:
            if self._config_ending():
                self._renew_config()
            else:
                self._log_once(f"DC{pool.dc} 没有可核实的官方媒体专用端点，沿用原连接",
                               pool=pool, event="endpoint_unavailable", diagnostic_reason="endpoint_unverified")
            return
        a = _Auxiliary(pool, endpoint)
        self.members.append(a)
        self._lifecycle("额外媒体连接申请已登记", pool, a, event="allocate", reason="healthy_demand")
        a.setup = asyncio.create_task(self._open(a))
        a.setup.add_done_callback(lambda _: self._opened(a))

    async def _connect(self, a: _Auxiliary) -> None:
        # AuthKey's pinned library constructor accepts another AuthKey,
        # creating a distinct in-memory holder. No raw key extraction,
        # session persistence, login or new authentication agreement.
        sender = _AuthorizedMediaSender(AuthKey(a.pool.primary.auth_key), loggers=self.owner._log,
                                        retries=0, delay=0, auto_reconnect=False,
                                        connect_timeout=CONNECT_SECONDS)
        if not sender.auth_key or _key_identity(sender) != a.pool.authorization.key_id:
            raise MediaAssistUnavailable("原有授权不可核实")
        # Only this already verified provider's newly constructed sender
        # inherits its original factory owner; observation cannot claim one.
        sender._tgdl_native_route_owner = ref(self.owner)
        a.sender = sender
        sender.dc_id = a.pool.dc
        sender._tgdl_media_assist_owner = self
        sender._tgdl_media_assist_member = a
        install_native_sender(sender)
        wire = self.owner._connection(a.endpoint.ip_address, a.endpoint.port, a.pool.dc,
                                      loggers=self.owner._log, proxy=self.owner._proxy,
                                      local_addr=self.owner._local_addr)
        self._lifecycle("额外媒体连接开始连接", a.pool, a, event="dial_begin", reason="allocated")
        await asyncio.wait_for(sender.connect(wire), timeout=CONNECT_SECONDS)
        if not sender.is_connected():
            raise MediaAssistUnavailable("辅助媒体连接未建立")
        a.diagnostic_terminal = observe_live_terminal(sender)
        self._lifecycle("额外媒体连接连接调用返回且已连接", a.pool, a, event="connect_return", reason="connected")

    async def _open(self, a: _Auxiliary) -> None:
        def allowed():
            return self._usable(a) and not self.owner._tgdl_media_waits.has_any_wait()

        try:
            # Recheck even after scheduling: a late FLOOD/changed primary
            # must not initiate another connection or a media request.
            if not allowed():
                self._drain(a, "条件已变化，暂不增加媒体连接", diagnostic_reason="before_dial_ineligible")
                return
            await self._connect(a)
            if not allowed():
                self._drain(a, "连接期间条件已变化，沿用现有连接", diagnostic_reason="after_dial_ineligible")
                return
            self._wrap_first_media(a)
            self.owner._tgdl_observe_sender(a.sender)
            self._touch(a)
        except Exception as exc:
            self._lifecycle("额外媒体连接建立过程异常", a.pool, a, event="setup_error",
                            reason="setup_error", error=exc)
            if isinstance(exc, _SHARED_AUTH_LOST):
                self._stash_authorization_error(exc, a.pool.authorization)
                self._note_authorization_loss(exc, a.pool.authorization)
            elif isinstance(exc, _AUTH_ERRORS):
                self._refuse(a, error=exc)
            else:
                a.pool.routes.refused(self.owner._tgdl_transport._clock())
            self._drain(a, f"额外的媒体连接未能建立（{type(exc).__name__}），沿用现有连接",
                        diagnostic_reason="setup_error", error=exc)

    def _opened(self, a: _Auxiliary) -> None:
        # Also reached when the task was cancelled before its first step.
        if a.setup is not None and a.setup.cancelled():
            self._lifecycle("额外媒体连接建立任务已取消", a.pool, a, event="setup_cancelled",
                            reason=a.diagnostic_close_reason)
        a.setup = None
        self._retire_if_quiet(a)

    def _wrap_first_media(self, a: _Auxiliary) -> None:
        sender = a.sender
        send = sender.send

        def first_media(request, ordered=False):
            if not isinstance(unwrap_rpc(request), functions.upload.GetFileRequest):
                raise MediaAssistUnavailable("辅助媒体线只接纳原生GetFile")
            initial = not a.ready
            if initial:
                # The server may have refused an earlier one before it took
                # note of initConnection: repeat it until one real reply.
                init = copy(self.owner._init_request)
                init.query = request  # only this real media call; no probe RPC
                request = functions.InvokeWithLayerRequest(LAYER, init)
            future = send(request, ordered=ordered)
            if initial:
                a.trial_raw = future
            self._raw_auth_observations[future] = (
                a, initial, _selected_call.get(), self.authorization_identity(sender, a.pool.dc))
            future.add_done_callback(self._media_done)
            return future

        # The normal client observer is installed *outside* this wrapper,
        # so every underlying GetFile retains the exact raw method identity,
        # absolute wait, pipe permit and actual RequestState/Future mapping.
        sender.send = first_media

    def observe_native_authorization(self, sender, future, identity):
        # The same real failure may instead arrive on the original primary
        # or another native media DC/CDN. Observe only actual managed media
        # raws, skip an auxiliary wrapper's already tracked identity.
        if future in self._raw_auth_observations:
            return
        self._raw_auth_observations[future] = None, False, _selected_call.get(), identity
        future.add_done_callback(self._media_done)

    def _activate(self, a: _Auxiliary) -> None:
        # The first accepted media reply makes this connection a route of its
        # own, with a cold window. The others keep what they have proven.
        if self.owner._tgdl_media_waits.has_any_wait():
            return  # Real trial reply can settle, but not widen the budget yet.
        pool, gate = a.pool, self.owner._tgdl_transport
        try:
            if not self._usable(a):
                raise ValueError
            if len(pool.routes.routes) == 1:
                pool.routes.warm(pool.primary, gate._window(pool.dc).limit)
            pool.routes.register(a.sender)
        except ValueError:
            self._drain(a, "媒体连接代际已变化，沿用现有连接", diagnostic_reason="registration_ineligible")
            return
        a.ready = True
        self._lifecycle(f"DC{pool.dc} 已使用 {len(pool.routes.routes)} 条媒体连接", pool, a,
                        event="ready", reason="first_media_verified")

    def _refuse(self, a: _Auxiliary, *, error=None) -> None:
        # Not a loss of the account: its original connection keeps working.
        self._refused.add((a.pool.dc, a.pool.authorization.key_id))
        self._lifecycle(f"DC{a.pool.dc} 的媒体专用端点不接受现有授权，本次运行沿用原连接", a.pool, a,
                        event="refused", reason="endpoint_authorization", error=error)

    def _media_done(self, future):
        info = self._raw_auth_observations.pop(future, None)
        if info is None:
            return
        a, initial, call, identity = info
        error = None if future.cancelled() else future.exception()
        if a is not None and initial and not a.ready:
            if a.trial_raw is future:
                a.trial_raw = None
            if (not future.cancelled() and error is None
                    and isinstance(future.result(), (types.upload.File, types.upload.FileCdnRedirect))):
                if not a.trial_verified:
                    self._lifecycle("额外媒体连接收到首个真实试探回应", a.pool, a,
                                    event="first_reply", reason="media_result")
                a.trial_verified = True
                self._activate(a)
            elif future.cancelled() or isinstance(error, (*MEDIA_WAIT_ERRORS, errors.BadRequestError,
                                                          errors.InvalidDCError, MediaAssistUnavailable)):
                a.trial = a.trial_raw is not None  # About this request, not this connection.
            elif not a.retiring and not isinstance(error, _AUTH_ERRORS):
                a.pool.routes.refused(self.owner._tgdl_transport._clock())
                self._drain(a, "额外的媒体连接首个响应异常，停止使用", diagnostic_reason="trial_error", error=error)
        if isinstance(error, _SHARED_AUTH_LOST):
            self._note_authorization_loss(error, identity)
            # If a cancelled consumer no longer has a path to the actual
            # response, deliver this exact authorization error on the next
            # native media call. Do not invent a failure or repeat an error
            # that its original active consumer already received.
            if call is not None:
                call.authorization_error = error
                call.authorization_identity = identity
            if call is None or (call.finished and call.raised is not error):
                self._stash_authorization_error(error, identity)
            if identity.context == self._owner_context() or self._related_credential(identity):
                self._drain_all("原生媒体收到真实授权异常，停止使用额外连接", diagnostic_reason="authorization_loss", error=error)
        elif a is not None and isinstance(error, _AUTH_ERRORS):
            # The original connection gets this request next. If the login
            # really is gone, its own reply says so.
            self._refuse(a, error=error)
            self._drain(a, "媒体专用端点不接受现有授权，停止使用", diagnostic_reason="endpoint_authorization", error=error)
        if a is not None:
            asyncio.get_running_loop().call_soon(self._retire_if_quiet, a)

    @contextmanager
    def selected_call(self, sender, primary, *, media, amount=0):
        if not media or not self.enabled:
            yield
            return
        a = _auxiliary(sender) if sender is not primary else None
        pool = a.pool if a is not None else self._pools.get(actual_media_dc(self.owner, primary))
        call = _SelectedCall()
        token = _selected_call.set(call)
        failure = None
        try:
            with pool.routes.selection(sender, amount) if pool is not None else nullcontext():
                yield
        except BaseException as exc:
            failure = exc
            raise
        finally:
            _selected_call.reset(token)
            call.finished = True
            call.raised = failure
            if call.authorization_error is not None and failure is not call.authorization_error:
                self._stash_authorization_error(call.authorization_error, call.authorization_identity)
            if a is not None:
                self._finish(a)

    def _finish(self, a: _Auxiliary) -> None:
        a.calls -= 1
        if not a.retiring:
            if not a.sender.is_connected():
                self._lost(a)
            else:
                if not a.ready and a.trial_raw is None:
                    a.trial = False  # Never sent: the next request proves it.
                self._touch(a)
        self._retire_if_quiet(a)

    def _touch(self, a):
        if a.retiring:
            return
        if a.idle_timer is not None:
            a.idle_timer.cancel()
        a.idle_timer = asyncio.get_running_loop().call_later(IDLE_SECONDS, self._idle_retire, a)

    def _idle_retire(self, a):
        if a.retiring:
            return
        pending = getattr(a.sender, "_tgdl_native_media_futures", {})
        if a.calls or any(p.interested() for p in pending.values()):
            self._touch(a)  # Not genuinely idle; never cut off a live caller.
        else:
            self._drain(a, "额外的媒体连接已空闲，关闭", cause="idle", diagnostic_reason="idle")

    def _timed_out(self, route, reason) -> None:
        a = _auxiliary(route.sender)
        self._drain(a, "多次响应超时，减少一条媒体连接", diagnostic_reason="timeout_retirement")
        if a.close_task is None:
            if a.drain_timer is not None:
                a.drain_timer.cancel()
            a.drain_timer = asyncio.get_running_loop().call_later(
                TIMEOUT_DRAIN_SECONDS, self._close, a, "媒体连接因多次超时被移除",
                "timeout_drain_elapsed")

    def _notice_lost(self) -> None:
        for a in tuple(self.members):
            if not a.retiring and a.setup is None and not a.sender.is_connected():
                self._lost(a)

    def _lost(self, a: _Auxiliary) -> None:
        if not a.ready:
            a.pool.routes.refused(self.owner._tgdl_transport._clock())
        self._drain(a, "额外的媒体连接已断开，未完成的请求改由其他连接发送",
                    cause="lost", diagnostic_reason="native_disconnected")

    def _drop_unverified(self) -> None:
        self._notice_lost()  # An endpoint that is gone does not excuse an earlier failure.
        for a in tuple(self.members):
            if not a.retiring and not self._endpoint_current(a):
                self._drain(a, "原媒体专用端点已无法核实，停止新的分派", diagnostic_reason="endpoint_unverified")

    def _drain_all(self, reason: str, *, diagnostic_reason="unknown", error=None) -> None:
        for a in tuple(self.members):
            self._drain(a, reason, diagnostic_reason=diagnostic_reason, error=error)

    def _drain(self, a: _Auxiliary, reason: str, *, cause: str = "provider",
               diagnostic_reason="unknown", error=None) -> None:
        """No new requests from now on; close it once the accepted ones settled."""
        if not a.retiring:
            a.retiring = True
            a.diagnostic_retire_reason = diagnostic_reason
            if (route := a.pool.routes.routes.get(a.sender)) is not None:
                # No new choices on a retiring route. Its already accepted
                # raw states keep the stricter packing budget until settlement.
                a.pool.routes.retire(route, a.pool.routes.gate._clock(), reason=cause, notify=False)
            if a.idle_timer is not None:
                a.idle_timer.cancel()
                a.idle_timer = None
            self._lifecycle(reason, a.pool, a, event="retire", reason=diagnostic_reason, error=error)
        self._retire_if_quiet(a)

    def _close(self, a: _Auxiliary, reason: str, diagnostic_reason="unknown") -> None:
        """Close it now. Whatever it has not answered is sent again elsewhere."""
        if a.terminal_error is None:
            a.terminal_error = ConnectionError(reason)
            a.diagnostic_close_reason = diagnostic_reason
            self._lifecycle("额外媒体连接请求立即关闭", a.pool, a, event="close_requested", reason=diagnostic_reason)
        self._drain(a, reason, diagnostic_reason=diagnostic_reason)
        if a.setup is not None:
            a.setup.cancel()
        else:
            self._start_close(a)

    def _start_close(self, a: _Auxiliary) -> None:
        if a.close_task is None and a in self.members:
            a.close_task = asyncio.create_task(self._retire(a))

    def _retire_if_quiet(self, a):
        if not a.retiring or a.setup is not None or a.close_task is not None:
            return
        if a.sender is not None and a.sender.is_connected():
            if a.calls:
                return
            pending = getattr(a.sender, "_tgdl_native_media_futures", {})
            if pending:
                # Only this independently-owned retired line, never a main or
                # exported connection. Give genuinely abandoned raws a bounded
                # chance to return a late result/FLOOD before terminal close.
                if not any(p.interested() for p in pending.values()) and a.drain_timer is None:
                    a.drain_timer = asyncio.get_running_loop().call_later(
                        DRAIN_GRACE_SECONDS, self._finish_abandoned_drain, a
                    )
                return
        self._start_close(a)

    def _finish_abandoned_drain(self, a):
        a.drain_timer = None
        pending = getattr(a.sender, "_tgdl_native_media_futures", {})
        if a.calls or any(p.interested() for p in pending.values()):
            return
        self._close(a, "已取消的辅助媒体请求排空宽限结束，关闭自有辅助连接",
                    diagnostic_reason="abandoned_drain_elapsed")

    async def _retire(self, a):
        for timer in (a.drain_timer, a.idle_timer):
            if timer is not None:
                timer.cancel()
        a.drain_timer = a.idle_timer = None
        diagnostic_reason = a.diagnostic_close_reason if a.diagnostic_close_reason != "unknown" else a.diagnostic_retire_reason
        if diagnostic_reason == "unknown" and self.closed:
            diagnostic_reason = "account_stop"
        if a.sender is not None:
            # Telethon cancels the requests of a sender closed without an
            # error, which would look like the user's own stop to a caller.
            error = None if self.closed else a.terminal_error or ConnectionError("额外的媒体连接已关闭")
            self._lifecycle("额外媒体连接开始关闭调用", a.pool, a, event="close_begin", reason=diagnostic_reason)
            try:
                await join_cleanup(close_sender(a.sender, error))
            except Exception as exc:
                # Never affect the original sender when an extra connection
                # has a shutdown error. It stays retired and blocks growth;
                # explicit account close attempts its own cleanup again.
                self._lifecycle("额外媒体连接关闭调用异常", a.pool, a, event="close_error",
                                reason=diagnostic_reason, error=exc)
                self._log_once("额外的媒体连接关闭异常，已禁止继续使用")
                a.close_task = None
                return
            # Returning from close_sender is not proof of physical FD closure.
            self._lifecycle("额外媒体连接关闭调用已返回", a.pool, a, event="close_return", reason=diagnostic_reason)
        removed = a in self.members
        if removed:
            self.members.remove(a)
        if (route := a.pool.routes.routes.get(a.sender)) is not None:
            a.pool.routes.remove(route)
        if removed:
            self._lifecycle("额外媒体连接已退出成员登记", a.pool, a, event="member_removed", reason=diagnostic_reason)

    async def close(self):
        self.closed = True
        for pool in tuple(self._pools.values()):
            self._end(pool, "账号连接正在关闭", diagnostic_reason="account_stop")
        self.config = None
        self._config_source = None
        self._config_pending.clear()
        tasks = [task for task in (self._config_request, *(a.setup for a in self.members)) if task is not None]
        for task in tasks:
            task.cancel()
        await join_cleanup(asyncio.gather(*tasks, return_exceptions=True))
        for a in tuple(self.members):
            # Explicit account shutdown owns these distinct extra wires; the
            # real terminal sender hook settles their accepted raw Futures.
            a.setup = None
            a.retiring = True
            self._start_close(a)
        await join_cleanup(asyncio.gather(*(a.close_task for a in self.members), return_exceptions=True))
