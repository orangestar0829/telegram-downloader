from __future__ import annotations

from contextvars import ContextVar
from copy import copy
from dataclasses import dataclass
from functools import partial
from math import ceil
import asyncio
import time

from telethon import TelegramClient, functions
from telethon.network import MTProtoSender
from telethon.tl.alltlobjects import LAYER
from telethon.errors import FloodPremiumWaitError, FloodWaitError
from telethon import errors
from telethon.tl.functions.upload import GetCdnFileRequest, GetFileRequest
from telethon.utils import parse_phone

from tgdl.media_idle import current_media_idle, defer_server_wait
from tgdl.monitor_rpc import (
    MediaFetchTimeout, MediaRequest, MediaTransferFailure, capture_request, exhausted_request,
    current_file_key, in_monitor_media_transfer,
)
from tgdl.config import SESSION_PATH, Settings
from tgdl.errors import TGDLInputError
from tgdl.stream_writer import StreamWriter


@dataclass
class _MediaCall:
    sender: object
    request: object
    client: object
    last_error: Exception | None = None
    waits: int = 0
    wait_until: float = 0

    def observe(self, future) -> None:
        self.last_error = None if future.cancelled() else future.exception()
        if isinstance(self.last_error, (FloodWaitError, FloodPremiumWaitError)):
            self.waits += 1
            self.wait_until = time.monotonic() + max(1, self.last_error.seconds)


_media_call: ContextVar[_MediaCall | None] = ContextVar("tgdl_media_call", default=None)


class DiagnosticTelegramClient(TelegramClient):
    """Observe actual RPC exceptions before Telethon handles/retries them.

    The send result and error are returned to Telethon unchanged. Borrowed
    media DC senders are instrumented independently of the primary sender.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._tgdl_flood_counts = {"FLOOD_WAIT": [0, 0], "FLOOD_PREMIUM_WAIT": [0, 0]}
        self._tgdl_rpc_counts: dict[str, int] = {}
        self._tgdl_reconnect_callbacks = set()
        self._tgdl_observe_sender(self._sender)

    def add_reconnect_callback(self, callback) -> None:
        """Subscribe to successful reconnects of the main Telegram transport."""
        self._tgdl_reconnect_callbacks.add(callback)

    def remove_reconnect_callback(self, callback) -> None:
        self._tgdl_reconnect_callbacks.discard(callback)

    async def _handle_auto_reconnect(self):
        # Telethon 1.46's public is_connected() remains true during automatic
        # reconnect; it has no public reconnect event. Hook the same callback
        # it registers with its main sender, preserving its normal handling.
        for callback in tuple(self._tgdl_reconnect_callbacks):
            try:
                callback()
            except Exception:
                self._log[__name__].exception("Telegram reconnect observer failed")
        await super()._handle_auto_reconnect()

    def flood_snapshot(self) -> dict[str, tuple[int, int]]:
        return {name: tuple(values) for name, values in self._tgdl_flood_counts.items()}

    def rpc_snapshot(self) -> dict[str, int]:
        return dict(self._tgdl_rpc_counts)

    @TelegramClient.flood_sleep_threshold.getter
    def flood_sleep_threshold(self):
        configured = super().flood_sleep_threshold
        call = _media_call.get()
        if call is None or call.client is not self:
            return configured
        # Telethon 1.46 consults this property (not its _call argument) for
        # raw waits. Only one short wait may sleep inside a monitored file
        # request. Yield longer/repeated waits to the durable scheduler before
        # a chunk idle deadline converts a genuine server wait into a failure.
        return min(configured, 15) if call.waits < 2 else 0

    async def _call(self, sender, request, ordered=False, flood_sleep_threshold=None):
        # Telethon 1.46 normally replaces the last RPC exception with a
        # generic ValueError. Keep its retries and all other calls unchanged.
        owner = getattr(self, "_tgdl_cdn_parent", self)
        idle = current_media_idle(owner)
        if idle is not None:
            # Telethon can sleep before sending due to a cached flood wait.
            waited = getattr(self, "_flood_waited_requests", {})
            for req in request if isinstance(request, (tuple, list)) else (request,):
                due = waited.get(getattr(req, "CONSTRUCTOR_ID", None), 0)
                idle.server_wait(max(0, round(due - time.time())))
            self._tgdl_observe_sender(sender)
        if (not isinstance(request, (GetFileRequest, GetCdnFileRequest))
                or not in_monitor_media_transfer(owner)):
            return await super()._call(sender, request, ordered, flood_sleep_threshold)
        self._tgdl_observe_sender(sender)
        call = _MediaCall(sender, request, self)
        # Telethon sleeps a cached wait (>3s) before even calling sender.send.
        # It uses the _call argument for this check but the property for a raw
        # wait below. Count both against this request, not against its client.
        due = getattr(self, "_flood_waited_requests", {}).get(request.CONSTRUCTOR_ID, 0)
        if round(due - time.time()) > 3:
            call.waits = 1
        token = _media_call.set(call)
        try:
            return await super()._call(sender, request, ordered, flood_sleep_threshold)
        except ValueError as exc:
            if not exhausted_request(exc):
                raise
            last = call.last_error
            if isinstance(last, (FloodWaitError, FloodPremiumWaitError)):
                # An inline wait can be the last iteration in Telethon's retry
                # loop. Keep its category, but do not start its whole delay again.
                remaining = max(0, ceil(call.wait_until - time.monotonic()))
                raise type(last)(request=request, capture=remaining) from exc
            if isinstance(last, (errors.TimedOutError, errors.TimeoutError)):
                raise MediaFetchTimeout("Telegram 取文件请求超时") from exc
            cause = type(last).__name__ if last is not None else "底层原因未知"
            raise MediaTransferFailure(f"{type(request).__name__} 重试耗尽（{cause}）") from exc
        finally:
            _media_call.reset(token)

    def _tgdl_observe_sender(self, sender) -> None:
        if getattr(sender, "_tgdl_observed", False):
            return
        send_original = sender.send

        def observing_send(request, ordered=False):
            result = send_original(request, ordered=ordered)
            requests = list(request) if isinstance(request, (tuple, list)) else [request]
            futures = result if isinstance(result, list) else [result]
            owner = getattr(self, "_tgdl_cdn_parent", self)
            idle = current_media_idle(owner)
            for req, future in zip(requests, futures):
                if idle is not None:
                    future.add_done_callback(partial(defer_server_wait, idle))
                call = _media_call.get()
                if call is not None and call.sender is sender:
                    # receive_updates=False may wrap the original object.
                    if getattr(req, "query", req) is call.request:
                        if future.done():
                            call.observe(future)
                        else:
                            future.add_done_callback(call.observe)
                if isinstance(req, GetFileRequest):
                    # Snapshot at send time: the callback may run after this file's scope ends.
                    future.add_done_callback(partial(
                        self._tgdl_record_getfile_result, captured=capture_request(self, sender),
                        file_key=current_file_key(self),
                    ))
                elif isinstance(req, GetCdnFileRequest):
                    # Successful CDN media also proves healthy downloading.
                    # Its errors are NOT GetFile incidents or diagnostic counts.
                    owner = getattr(self, "_tgdl_cdn_parent", self)
                    captured = capture_request(owner, sender)
                    if captured is not None:
                        future.add_done_callback(partial(self._tgdl_record_cdn_bytes, captured))
            return result

        sender.send = observing_send
        sender._tgdl_observed = True

    @staticmethod
    def _tgdl_record_cdn_bytes(captured: MediaRequest, future) -> None:
        if not future.cancelled() and future.exception() is None:
            DiagnosticTelegramClient._tgdl_record_media_bytes(captured, future)

    @staticmethod
    def _tgdl_record_media_bytes(captured: MediaRequest, future) -> None:
        governor = captured.current_governor()
        if governor is not None and captured.uninterrupted():
            payload = getattr(future.result(), "bytes", None)
            if isinstance(payload, bytes) and payload:
                governor.on_success(captured.sent_at, len(payload))

    def _tgdl_record_getfile_result(
        self, future, *, captured: MediaRequest | None = None,
        file_key: tuple[int, int] | None = None,
    ) -> None:
        if future.cancelled():
            return
        exc = future.exception()
        if exc is None:
            if captured is not None:
                self._tgdl_record_media_bytes(captured, future)
            return
        detail = f"｜频道ID={file_key[0]} 消息ID={file_key[1]}" if file_key else ""
        if isinstance(exc, (
            errors.ServerError, errors.RpcCallFailError,
            errors.RpcMcgetFailError, errors.InterdcCallErrorError,
            errors.TimedOutError, errors.InterdcCallRichErrorError,
        )):
            kind = type(exc).__name__
            count = self._tgdl_rpc_counts.get(kind, 0) + 1
            self._tgdl_rpc_counts[kind] = count
            print(
                f"[网络诊断] GetFileRequest RPC异常 {kind}，累计{count}次；"
                f"Telethon 将按原策略等待约2s后重试（非实际阻塞计时）{detail}"
            )
            return
        if not isinstance(exc, (FloodWaitError, FloodPremiumWaitError)):
            return
        kind = "FLOOD_PREMIUM_WAIT" if isinstance(exc, FloodPremiumWaitError) else "FLOOD_WAIT"
        count, seconds = self._tgdl_flood_counts[kind]
        self._tgdl_flood_counts[kind] = [count + 1, seconds + max(0, exc.seconds)]
        print(f"[网络诊断] 服务端原始响应 {kind} {exc.seconds}s (GetFileRequest) | "
              f"累计{count + 1}次，要求等待累计{seconds + max(0, exc.seconds)}s{detail}")

        if captured is not None and (governor := captured.current_governor()) is not None:
            governor.on_wait(captured.sent_at, exc.seconds, kind=kind)

    async def _download_file(self, input_location, file=None, **kwargs):
        # Telethon 1.46 restarts at byte zero on a CDN redirect. With a path
        # it recursively opens "wb"; it instead reuses caller-owned streams.
        if isinstance(file, StreamWriter) and kwargs.get("cdn_redirect") is not None:
            await file.restart()
        return await super()._download_file(input_location, file, **kwargs)

    async def _get_cdn_client(self, cdn_redirect):
        client = await super()._get_cdn_client(cdn_redirect)
        # Telethon may delegate the file to a child with a separate sender.
        # Only its successful CDN bytes may belong to this account's scope.
        client._tgdl_cdn_parent = self
        return client

    async def _create_exported_sender(self, dc_id):
        """Own the new media sender until Telethon can publish it in its cache."""
        # Telethon 1.46 opens two transport tasks *before* generating the key.
        # Its _borrow_exported_sender only registers the sender once this
        # method returns. A realtime sibling win can cancel us in that gap.
        dc = await self._get_dc(dc_id)
        wire = self._connection(
            dc.ip_address, dc.port, dc.id, loggers=self._log,
            proxy=self._proxy, local_addr=self._local_addr,
        )
        sender = MTProtoSender(None, loggers=self._log)
        try:
            await sender.connect(wire)
            auth = await self(functions.auth.ExportAuthorizationRequest(dc_id))
            init = copy(self._init_request)
            init.query = functions.auth.ImportAuthorizationRequest(id=auth.id, bytes=auth.bytes)
            await sender.send(functions.InvokeWithLayerRequest(LAYER, init))
            return sender
        except (Exception, asyncio.CancelledError) as failure:
            # Only this uncached sender belongs to us. Join its disconnect
            # before releasing the borrow lock, including on repeated stop.
            closing = asyncio.gather(sender.disconnect(), return_exceptions=True)
            interrupted = None
            while not closing.done():
                try:
                    await asyncio.shield(closing)
                except asyncio.CancelledError as exc:
                    interrupted = exc
            issue, = closing.result()
            if isinstance(issue, BaseException):
                self._log[__name__].warning("Media DC cleanup failed: %s", type(issue).__name__)
            if interrupted is not None and not isinstance(failure, asyncio.CancelledError):
                raise interrupted
            raise

    async def _borrow_exported_sender(self, dc_id):
        sender = await super()._borrow_exported_sender(dc_id)
        self._tgdl_observe_sender(sender)
        return sender


def build_client(settings: Settings) -> TelegramClient:
    # Telethon 1.x accepts a SOCKS5 proxy tuple. Use python-socks for async sockets.
    proxy = None
    if settings.proxy_host:
        proxy = (
            "socks5",
            settings.proxy_host,
            settings.proxy_port or 1080,
            True,
            settings.proxy_username,
            settings.proxy_password,
        )
    return DiagnosticTelegramClient(
        str(settings.session_path or SESSION_PATH),
        settings.api_id,
        settings.api_hash,
        proxy=proxy,
        device_model="TG Media Downloader",
        app_version="1.0.0",
        system_version="Windows",
    )


def validate_login_phone(raw: str) -> str:
    """Validate before Telethon retries an invalid callable phone forever."""
    digits = parse_phone(raw)
    if not digits or not digits.isascii() or not digits.isdigit():
        raise TGDLInputError("手机号格式无效，请使用带国际区号的号码，例如 +8613800138000。")
    return "+" + digits


async def ensure_login(client: TelegramClient, phone: str | None) -> None:
    if phone:
        await client.start(phone=validate_login_phone(phone))
    else:
        await client.start()  # Keep Telethon's interactive default phone prompt.
    me = await client.get_me()
    if me is None:
        raise TGDLInputError("Login failed.")
    name = " ".join(part for part in (me.first_name, me.last_name) if part)
    username = f"@{me.username}" if me.username else ""
    print(f"Logged in as {name} {username} (id={me.id})".strip())
