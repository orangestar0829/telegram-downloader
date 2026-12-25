"""One optional, bounded official media-only transport per native account.

This module deliberately does not establish accounts, read/write sessions,
expand the media request budget, or own file dispatch/publication policy.
"""
from __future__ import annotations

import asyncio
import ipaddress
import os
import time
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from copy import copy
from dataclasses import dataclass
from weakref import ref

from telethon import errors, functions, types
from telethon.crypto import AuthKey
from telethon.network.connection import ConnectionTcpAbridged, ConnectionTcpFull, ConnectionTcpIntermediate
from telethon.network.mtprotosender import MTProtoSender
from telethon.tl.alltlobjects import LAYER

from tgdl.async_cleanup import join_cleanup
from tgdl.media_routes import SenderPoolPolicy, supplied_sender_gate
from tgdl.media_transport import (
    MediaAuthorizationCapacityUnavailable, MediaAuthorizationUnavailable, actual_media_dc, install_native_sender,
)
from tgdl.monitor_rpc import MEDIA_WAIT_ERRORS, MediaTransferFailure

CONNECT_SECONDS = 5.0
IDLE_SECONDS = 60.0
REOPEN_COOLDOWN_SECONDS = 60.0
DRAIN_GRACE_SECONDS = 30.0
MAX_REVOKED_IDENTITIES = 64
EXPERIMENT_ENV = "TGDL_NATIVE_MEDIA_ASSIST"


def experiment_enabled() -> bool:
    # The experimental switch changes no membership or network budget.
    return os.environ.get(EXPERIMENT_ENV, "").strip().lower() in {"1", "true", "yes", "on"}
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
class _Auxiliary:
    primary: MTProtoSender
    connection: object
    primary_loop: object
    dc: int
    endpoint: types.DcOption
    authorization: _AuthorizationIdentity
    sender: MTProtoSender | None = None
    initializing: bool = False
    first_enqueued: bool = False
    ready: bool = False
    retiring: bool = False
    reusable: bool = False
    calls: int = 0
    idle_timer: asyncio.TimerHandle | None = None
    drain_timer: asyncio.TimerHandle | None = None
    close_task: asyncio.Task | None = None
    primary_watch: asyncio.Task | None = None
    terminal_error: Exception | None = None
    routes: SenderPoolPolicy | None = None


@dataclass(eq=False)
class _SelectedCall:
    auxiliary: _Auxiliary | None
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
        self.attempted = False
        self.retry_after = 0.0
        self.closed = False
        self.aux: _Auxiliary | None = None
        self.setup: asyncio.Task | None = None
        self.fatal: BaseException | None = None
        self._fatal_context = None
        self._invalid_context = None
        self._identity_capacity_exhausted = False
        self._revoked_keys = set()
        self._raw_auth_observations = {}
        self.logged: set[str] = set()

    def _log_event(self, reason: str) -> None:
        print(f"[网络诊断] 原生媒体专线｜{reason}")

    def _log_once(self, reason: str) -> None:
        if reason in self.logged:
            return
        self.logged.add(reason)
        self._log_event(reason)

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
        a = self.aux
        if a is not None and not self._endpoint_current(a):
            self._request_retire(a, "原媒体专用端点已无法核实，停止新的分派")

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
        a = self.aux
        return bool(a is not None and a.authorization.context == context
                    and identity.key_id == a.authorization.key_id
                    and _key_identity(a.primary) == identity.key_id
                    and (a.sender is None or _key_identity(a.sender) == identity.key_id))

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
            self.attempted = True
            self._log_event("本地媒体授权身份保护记录已满，停止本实例媒体准入")
            self.owner._tgdl_transport.authorization_invalidated(MediaAuthorizationCapacityUnavailable)
            if self.aux is not None:
                self._request_retire(self.aux, "本地媒体授权身份保护记录已满，停止辅助试用")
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
        if self.aux is not None:
            self._request_retire(self.aux, "已确认关联授权异常，停止辅助线分派")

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

    def _current_primary(self, a: _Auxiliary) -> bool:
        return bool(supplied_sender_gate(a.primary) is self.owner._tgdl_transport
                    and (a.sender is None or supplied_sender_gate(a.sender) is self.owner._tgdl_transport)
                    and self._base_valid(a.primary, a.dc) and a.primary._connection is a.connection
                    and a.primary._send_loop_handle is a.primary_loop
                    and a.authorization.context == self._owner_context()
                    and a.authorization.key_id == _key_identity(a.primary)
                    and (a.sender is None or a.authorization.key_id == _key_identity(a.sender)))

    def _qualifies(self, primary, dc, scope) -> bool:
        return (supplied_sender_gate(primary) is self.owner._tgdl_transport
                and not self.media_authorization_blocked(self.authorization_identity(primary, dc)) and self._base_valid(primary, dc)
                and not self.owner._tgdl_media_waits.has_active_wait()
                and self.owner._tgdl_transport.wants_assist(dc, scope, primary))

    def _endpoint(self, primary, dc):
        self._refresh_config()
        if not self._base_valid(primary, dc) or not self._source_current(self._config_source):
            return None
        endpoint=verified_endpoint(self.config, dc=dc, ipv6=bool(self.owner._use_ipv6), now=time.time())
        if (endpoint is not None and primary is self.owner._sender
                and _address(endpoint.ip_address) == _address(primary._connection._ip)
                and endpoint.port == primary._connection._port):
            return None  # Never open a second parallel main-control endpoint.
        return endpoint

    def _endpoint_current(self, a):
        # A newer or now expired official Config can revoke our choice.
        # Stop new dispatch to the old address; previously accepted raw
        # requests still retain their proven transport lifetime.
        return _same_endpoint(self._endpoint(a.primary, a.dc), a.endpoint)

    def owns(self, sender) -> bool:
        return getattr(sender, "_tgdl_media_assist_owner", None) is self

    def can_send(self, sender, scope) -> bool:
        if not self.owns(sender):
            return True
        a = self.aux
        return bool(a is not None and a.sender is sender and not a.retiring and self._current_primary(a)
                    and self._endpoint_current(a) and sender.is_connected() and not sender._reconnecting
                    and not self.owner._tgdl_media_waits.has_active_wait()
                    and self.owner._tgdl_transport.assist_safe(a.dc, scope))

    def select(self, primary, request, scope):
        if (not self.enabled or self.closed or not isinstance(request, functions.upload.GetFileRequest)
                or scope is None or not scope.summary):
            return primary
        dc = actual_media_dc(self.owner, primary)
        a = self.aux
        if a is not None:
            if (not self._current_primary(a) or not self._endpoint_current(a)
                    or self.owner._tgdl_media_waits.has_active_wait()):
                self._request_retire(a, "主链代际变化或服务端等待，已停止分派辅助线")
            if self.setup is not None:
                # _connect owns a partially constructed sender. No request
                # may select it until its original socket AND wrapped first
                # media path have both been installed; primary continues.
                if a.retiring:
                    self.setup.cancel()
                return primary
            if a.primary is primary and not self.owner._tgdl_transport.assist_safe(dc, scope):
                self._request_retire(a,"现有自动降档或主动限速，停止辅助线分派")
            if (not a.retiring and a.sender is not None and not a.sender.is_connected()):
                self._request_retire(a, "辅助媒体连接已终止")
            if (a.primary is primary and a.sender is not None and not a.retiring
                    and self._current_primary(a) and not self.owner._tgdl_media_waits.has_active_wait()
                    and self.owner._tgdl_transport.may_use_assist(dc,scope)):
                if not a.ready:
                    if a.initializing:
                        return primary
                    a.initializing = True
                elif a.routes is None or a.routes.choose(request.limit) is not a.sender:
                    return primary
                a.calls += 1
                self._touch(a)
                return a.sender
            return primary
        if self.attempted or time.monotonic() < self.retry_after:
            return primary
        if not self._qualifies(primary, dc, scope):
            self._log_once("尚无连续健康满窗需求，沿用原连接")
            return primary
        endpoint = self._endpoint(primary, dc)
        if endpoint is None:
            self._log_once("无同DC已验证兼容媒体专用端点，沿用原连接")
            return primary
        self.attempted = True  # A failed/pressured trial never loops in this runtime.
        a = self.aux = _Auxiliary(primary, primary._connection, primary._send_loop_handle, dc, endpoint,
                                  self.authorization_identity(primary, dc))
        self.setup = asyncio.create_task(self._open(a, endpoint, scope))
        return primary  # Existing transfer always continues during setup.

    async def _connect(self, a: _Auxiliary, endpoint):
        # AuthKey's pinned library constructor accepts another AuthKey,
        # creating a distinct in-memory holder. No raw key extraction,
        # session persistence, login or new authentication agreement.
        sender = _AuthorizedMediaSender(AuthKey(a.primary.auth_key), loggers=self.owner._log,
                                        retries=0, delay=0, auto_reconnect=False,
                                        connect_timeout=CONNECT_SECONDS)
        if not sender.auth_key or _key_identity(sender) != a.authorization.key_id:
            raise MediaAssistUnavailable("原有授权不可核实")
        # Only this already verified provider's newly constructed sender
        # inherits its original factory owner; observation cannot claim one.
        sender._tgdl_native_route_owner = ref(self.owner)
        a.sender = sender
        sender.dc_id = a.dc
        sender._tgdl_media_assist_owner = self
        install_native_sender(sender)
        wire = self.owner._connection(endpoint.ip_address, endpoint.port, a.dc,
                                      loggers=self.owner._log, proxy=self.owner._proxy,
                                      local_addr=self.owner._local_addr)
        await asyncio.wait_for(sender.connect(wire), timeout=CONNECT_SECONDS)
        if not sender.is_connected():
            raise MediaAssistUnavailable("辅助媒体连接未建立")
        return sender

    async def _open(self, a: _Auxiliary, endpoint, scope):
        try:
            # Recheck even after scheduling: a late FLOOD/changed primary
            # must not initiate an auxiliary connection or a media request.
            if not self._qualifies(a.primary, a.dc, scope) or not self._current_primary(a) or not self._endpoint_current(a):
                self._request_retire(a,"媒体专线条件已变化，沿用原连接")
                return
            sender = await self._connect(a, endpoint)
            a.sender = sender
            if self.closed or a.retiring or not self._current_primary(a) or not self._endpoint_current(a) or not self._qualifies(a.primary,a.dc,scope):
                self._request_retire(a,"媒体专线连接期间条件已变化，沿用原连接")
                return
            self._wrap_first_media(a)
            self.owner._tgdl_observe_sender(sender)
            a.primary_watch = asyncio.create_task(self._watch_primary(a))
            self._touch(a)
            self._log_event("已连接官方媒体专用端点，等待同预算首个媒体回应")
        except asyncio.CancelledError:
            self._request_retire(a,"辅助媒体连接试用已取消")
            raise
        except Exception as exc:
            if isinstance(exc,_AUTH_ERRORS):
                self._stash_authorization_error(exc, a.authorization)
                self._note_authorization_loss(exc, a.authorization)
                self._request_retire(a,"辅助媒体线收到真实授权异常，停止试用")
            else:
                self._request_retire(a,"辅助媒体连接未能安全建立，沿用原连接")
        finally:
            self.setup = None
            if a.retiring:
                self._retire_if_quiet(a)

    def _wrap_first_media(self, a: _Auxiliary) -> None:
        sender = a.sender
        send = sender.send

        def first_media(request, ordered=False):
            raw = unwrap_rpc(request)
            if not isinstance(raw,functions.upload.GetFileRequest):
                raise MediaAssistUnavailable("辅助媒体线只接纳原生GetFile")
            initial = not a.first_enqueued
            if initial:
                if not a.initializing:
                    raise MediaAssistUnavailable("辅助媒体线初始化尚未获准")
                init = copy(self.owner._init_request)
                init.query = request  # only this real media call; no probe RPC
                packet = functions.InvokeWithLayerRequest(LAYER, init)
            else:
                if not a.ready:
                    raise MediaAssistUnavailable("辅助媒体线首个响应尚未确认")
                packet = request
            future = send(packet, ordered=ordered)
            if initial:
                a.first_enqueued = True
            call = _selected_call.get()
            self._raw_auth_observations[future] = a, initial, call, self.authorization_identity(sender, a.dc)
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

    def _activate_routes(self, a: _Auxiliary) -> bool:
        # Keep the existing verified endpoint/provider and account gate.
        # Only the first accepted media reply activates the stricter
        # per-sender window; never create more senders here.
        if (self.aux is not a or a.retiring or not self._current_primary(a)
                or not self._endpoint_current(a) or self.owner._tgdl_media_waits.has_active_wait()):
            self._request_retire(a, "媒体路由代际已变化，沿用原调度")
            return False
        pool = SenderPoolPolicy(self.owner._tgdl_transport, a.dc,
                                retire=lambda route, reason: self._request_retire(
                                    a, "逐连接真实超时达到阈值，停止辅助线分派"))
        try:
            pool.register(a.primary, warm_primary=True)
            pool.register(a.sender)
            self.owner._tgdl_transport.set_route_policy(pool)
        except ValueError:
            self._request_retire(a, "媒体路由代际已变化，沿用原调度")
            return False
        a.routes = pool
        return True

    def _media_done(self, future):
        info = self._raw_auth_observations.pop(future, None)
        if info is None:
            return
        a, initial, call, identity = info
        error = None if future.cancelled() else future.exception()
        if a is not None and initial:
            if not future.cancelled() and error is None and isinstance(future.result(), (types.upload.File,types.upload.FileCdnRedirect)):
                if not a.retiring:
                    a.ready = True
                    if self._activate_routes(a):
                        self._log_event("辅助媒体线首个真实响应确认，独立冷窗4，仍共享原请求上限")
            else:
                self._request_retire(a,"辅助媒体线首个响应未确认，停止试用")
        if a is not None and isinstance(error, MEDIA_WAIT_ERRORS):
            self._request_retire(a,"收到服务器媒体等待，停止辅助线分派")
        if isinstance(error, _AUTH_ERRORS) and (a is not None or isinstance(error, _SHARED_AUTH_LOST)):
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
            if self.aux is not None and (identity.context == self._owner_context()
                                         or self._related_credential(identity)):
                self._request_retire(self.aux,"原生媒体收到真实授权异常，停止辅助试用")
        if a is not None:
            asyncio.get_running_loop().call_soon(self._retire_if_quiet,a)

    @contextmanager
    def selected_call(self, sender, primary, *, media, amount=0):
        if not media or not self.enabled:
            yield
            return
        a = self.aux if sender is not primary else None
        call = _SelectedCall(a)
        token = _selected_call.set(call)
        failure = None
        routes = self.aux.routes if self.aux is not None else None
        try:
            with routes.selection(sender, amount) if routes is not None else nullcontext():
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
                self.finish(a, failure)

    def finish(self, a, failure=None):
        a.calls -= 1
        if failure is not None and (not isinstance(failure, asyncio.CancelledError) or not a.ready):
            self._request_retire(a,"辅助媒体调用未完成，后续沿用原调度")
        else:
            self._touch(a)
        self._retire_if_quiet(a)

    def _touch(self, a):
        if a.retiring:
            return
        if a.idle_timer is not None:
            a.idle_timer.cancel()
        a.idle_timer = asyncio.get_running_loop().call_later(IDLE_SECONDS,self._idle_retire,a)

    def _idle_retire(self, a):
        if a.retiring:
            return
        pending = getattr(a.sender, "_tgdl_native_media_futures", {})
        if a.calls or any(p.interested() for p in pending.values()):
            self._touch(a)  # Not genuinely idle; never cut off a live caller.
            return
        if pending:
            self._request_retire(a, "辅助媒体线只剩已取消的请求，等待真实退场")
            return
        reusable = bool(a.ready and self._current_primary(a) and not self.owner._tgdl_media_waits.has_active_wait())
        self._request_retire(a,"辅助媒体线正常空闲退休",reusable=reusable)

    def _request_retire(self, a, reason, *, reusable=False):
        first = not a.retiring
        a.retiring = True
        a.reusable = reusable
        if a.routes is not None and (route := a.routes.routes.get(a.sender)) is not None:
            # No new choices on a retiring route. Its already accepted
            # raw states keep the stricter packing budget until settlement.
            a.routes.retire(route, a.routes.gate._clock(), reason="provider", notify=False)
        if first:
            self._log_event(reason)
        if a.idle_timer is not None:
            a.idle_timer.cancel()
            a.idle_timer = None
        self._retire_if_quiet(a)

    async def _watch_primary(self, a):
        # Observes the exact primary sender's real loop terminal state. A
        # cancelled watcher must never cancel that shared control transport.
        try:
            await asyncio.shield(a.primary_loop)
        except asyncio.CancelledError:
            if not a.primary_loop.done():
                return
        except Exception:
            pass
        if self.closed or self.aux is not a or a.close_task is not None:
            return
        if a.calls or (a.sender is not None and a.sender._tgdl_native_media_futures):
            # The primary authorization/transport generation has gone away.
            # Stop admission and terminally close only the independently
            # owned auxiliary line. Its accepted raw Futures settle through
            # the existing real terminal hook, never by invented free slots.
            a.terminal_error = ConnectionError("原媒体连接代际已终止，辅助媒体线随之关闭")
            self._request_retire(a,"原媒体连接代际已终止，关闭辅助线")
            if a.close_task is None:
                a.close_task = asyncio.create_task(self._retire(a))
        else:
            # Ordinary exported-sender idle cleanup can coincide with the
            # auxiliary idle period. A later generation may re-qualify only
            # after a fresh full health proof and the normal cooldown.
            reusable = bool(a.ready and not self.owner._tgdl_media_waits.has_active_wait() and not a.retiring)
            self._request_retire(a,"原媒体连接已退休，关闭空闲辅助线",reusable=reusable)

    def _retire_if_quiet(self, a):
        if not a.retiring or self.setup is not None or a.calls or a.close_task is not None:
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
        if a.drain_timer is not None:
            a.drain_timer.cancel()
            a.drain_timer = None
        a.close_task = asyncio.create_task(self._retire(a))

    def _finish_abandoned_drain(self, a):
        a.drain_timer = None
        if self.aux is not a or a.close_task is not None or not a.retiring or a.calls:
            return
        pending = getattr(a.sender, "_tgdl_native_media_futures", {})
        if any(p.interested() for p in pending.values()):
            return
        if pending:
            a.terminal_error = ConnectionError("已取消的辅助媒体请求排空宽限结束，关闭自有辅助连接")
            self._log_event("已取消的辅助媒体请求排空宽限结束，关闭自有辅助连接")
        a.close_task = asyncio.create_task(self._retire(a))

    async def _disconnect_sender(self, sender, error=None):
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
                    await asyncio.gather(sender._reconnect_task,return_exceptions=True)
                await sender._disconnect(error=error)
        finally:
            # Pinned connect may be cancelled after publishing a writer but
            # before Connection._connected. Only our extra writer is owned.
            writer = getattr(wire,"_writer",None)
            if writer is not None and not writer.is_closing():
                writer.close()
                try:
                    await asyncio.wait_for(writer.wait_closed(),timeout=CONNECT_SECONDS)
                except (OSError,asyncio.TimeoutError):
                    pass

    async def _retire(self, a):
        if a.drain_timer is not None:
            a.drain_timer.cancel()
            a.drain_timer = None
        try:
            if a.primary_watch is not None and not a.primary_watch.done():
                a.primary_watch.cancel()
                await join_cleanup(asyncio.gather(a.primary_watch,return_exceptions=True))
            if a.sender is not None:
                await join_cleanup(self._disconnect_sender(a.sender,a.terminal_error))
        except Exception:
            # Never start another trial or affect the main sender when a
            # dedicated line has a shutdown error. Explicit account close
            # may attempt its own bounded cleanup again below.
            self._log_once("辅助媒体线退休异常，已禁止继续使用")
            a.close_task = None
            return
        if self.aux is a:
            if a.routes is not None:
                self.owner._tgdl_transport.clear_route_policy(a.routes)
            self.aux = None
            if a.reusable and not self.closed:
                # Healthy idle retirement is allowed to re-open later, but
                # only with fresh continuous saturation evidence and cooldown.
                self.attempted = False
                self.retry_after = time.monotonic()+REOPEN_COOLDOWN_SECONDS
                self.owner._tgdl_transport.reset_assist_evidence(a.dc)

    async def close(self):
        self.closed = True
        self.config = None
        self._config_source = None
        self._config_pending.clear()
        task = self.setup
        if task is not None:
            task.cancel()
            await join_cleanup(asyncio.gather(task,return_exceptions=True))
        a = self.aux
        if a is None:
            return
        a.retiring = True
        if a.routes is not None:
            a.routes.closed = True  # Retain bounds, discard all new evidence during close.
        if a.idle_timer is not None:
            a.idle_timer.cancel()
        if a.close_task is None:
            # Explicit account shutdown owns this distinct auxiliary wire;
            # its real terminal sender hook settles accepted raw Futures.
            a.close_task = asyncio.create_task(self._retire(a))
        await join_cleanup(a.close_task)
