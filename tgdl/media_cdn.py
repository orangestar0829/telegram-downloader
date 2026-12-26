"""Files that Telegram hands over to a CDN: own keys, decryption and checks.

A CDN is run by third parties and only stores encrypted parts. Everything that
makes them trustworthy (file key, hashes, public keys) comes from Telegram's own
DCs. The account's authorization key and device details never go to a CDN, and
nothing a CDN answers says anything about the account.
"""
from __future__ import annotations

import asyncio
import math
import os
from contextvars import Context
from hashlib import sha1, sha256
from types import FunctionType

import rsa
from telethon import errors, functions, types
from telethon.crypto import rsa as server_keys
from telethon.network import authenticator
from telethon.network.mtprotoplainsender import MTProtoPlainSender
from telethon.network.mtprotosender import MTProtoSender
from telethon.tl.alltlobjects import LAYER

from tgdl.aes_ctr import aes_ctr
from tgdl.async_cleanup import join_cleanup
from tgdl.media_assist import close_sender, unwrap_rpc
from tgdl.media_transport import (
    MediaAuthorizationUnavailable, MediaTransportBusy, actual_media_dc, install_native_sender,
)
from tgdl.monitor_rpc import MEDIA_WAIT_ERRORS, MediaTransferFailure, exhausted_request

HASH_BYTES = 128 * 1024
MAX_PART_BYTES = 1024 * 1024
MIN_PART_BYTES = 4096
CONNECT_SECONDS = 20.0
IDLE_SECONDS = 60.0
RETRY_SECONDS = 60.0
LINK_ATTEMPTS = 3
MAX_REUPLOADS = 3
MAX_REDIRECTS = 3
HASH_REQUESTS = 4  # At once, per file. One answer covers several parts.
TOKEN_ERRORS = ("FILE_TOKEN_INVALID", "REQUEST_TOKEN_INVALID")
_ANSWERS = tuple(answer.CONSTRUCTOR_ID.to_bytes(4, "little")
                 for answer in (types.upload.CdnFile, types.upload.CdnFileReuploadNeeded))


class CdnUnavailable(MediaTransferFailure):
    """This CDN cannot serve us now; the file's own DC may still do so."""


class CdnContentError(MediaTransferFailure):
    """A part that Telegram's own hashes do not confirm. It is never written."""


class _TokenInvalid(Exception):
    """The redirect is over: ask the file's own DC again."""


class _PublicKeys:
    """What Telethon's key exchange needs of its `rsa` module, for one CDN.

    Telethon would add a CDN's keys to those trusted for every DC.
    """
    get_byte_array = staticmethod(server_keys.get_byte_array)

    def __init__(self, keys) -> None:
        loaded = [rsa.PublicKey.load_pkcs1(key) for key in keys]
        self._keys = {server_keys._compute_fingerprint(key): key for key in loaded}

    def __bool__(self) -> bool:
        return bool(self._keys)

    def encrypt(self, fingerprint, data, *, use_old=False):
        key = self._keys.get(fingerprint)
        if key is None:
            return None
        padded = sha1(data).digest() + data + os.urandom(235 - len(data))
        return rsa.core.encrypt_int(int.from_bytes(padded, "big"), key.e, key.n).to_bytes(256, "big")


class _CdnSender(MTProtoSender):
    def __init__(self, auth_key, public_keys, *, loggers) -> None:
        super().__init__(auth_key, loggers=loggers, retries=0, delay=0, auto_reconnect=False,
                         connect_timeout=CONNECT_SECONDS)
        self._tgdl_cdn = True
        self._public_keys = public_keys

    async def _try_gen_auth_key(self, attempt):
        exchange = authenticator.do_authentication
        exchange = FunctionType(exchange.__code__, {**vars(authenticator), "rsa": self._public_keys})
        plain = MTProtoPlainSender(self._connection, loggers=self._loggers)
        self.auth_key.key, self._state.time_offset = await exchange(plain)
        return True

    async def _handle_rpc_result(self, message):
        # Telethon would follow a migration with the whole account, and would
        # store the users and chats of any answer in the account's session.
        answer = message.obj
        if (answer.error.error_code == 303 if answer.error is not None else answer.body[:4] not in _ANSWERS):
            answer.body, answer.error = None, types.RpcError(400, "CDN_ANSWER_INVALID")
        await super()._handle_rpc_result(message)

    async def _handle_update(self, message):
        pass  # A CDN has no updates to give.


def cdn_endpoint(config, dc: int, ipv6: bool):
    options = [option for option in config.dc_options
               if option.id == dc and option.cdn and not option.tcpo_only and not option.secret]
    return min(options, key=lambda option: bool(option.ipv6) != ipv6, default=None)


def _file_key(location):
    if isinstance(location, (types.InputDocumentFileLocation, types.InputPhotoFileLocation)):
        # The same file keeps its redirect when its reference is renewed.
        return location.CONSTRUCTOR_ID, location.id, location.access_hash, location.thumb_size
    return bytes(location)


class _CdnFile:
    """One redirect of one file, for as long as its token is accepted."""

    def __init__(self, cdn: MediaCdn, redirect) -> None:
        if len(redirect.encryption_key) != 32 or len(redirect.encryption_iv) != 16:
            raise CdnContentError("CDN 文件的密钥参数长度不符")
        self._cdn = cdn
        self.dc = redirect.dc_id
        self.token = redirect.file_token
        self._key = redirect.encryption_key
        self._iv = redirect.encryption_iv
        self._hashes: dict[int, tuple[int, bytes]] = {}
        self._asking = asyncio.Semaphore(HASH_REQUESTS)
        self.learn(redirect.file_hashes)

    def same(self, redirect) -> bool:
        return ((self.dc, self.token, self._key, self._iv)
                == (redirect.dc_id, redirect.file_token, redirect.encryption_key, redirect.encryption_iv))

    def learn(self, hashes) -> None:
        for item in hashes or ():
            if item.offset % MIN_PART_BYTES == 0 and 0 < item.limit <= MAX_PART_BYTES:
                self._hashes[item.offset] = item.limit, item.hash

    def _covering(self, position: int):
        """The hash of the stretch that contains this byte, if it is known."""
        for start in range(position - position % MIN_PART_BYTES, max(-1, position - MAX_PART_BYTES), -MIN_PART_BYTES):
            limit, digest = self._hashes.get(start, (0, b""))
            if position < start + limit:
                return start, limit, digest
        return None

    async def _hash_at(self, position: int, origin):
        if (found := self._covering(position)) is not None:
            return found
        async with self._asking:
            # The answer to another part may have contained this one as well.
            if (found := self._covering(position)) is None:
                self.learn(await self._ask(origin, functions.upload.GetCdnFileHashesRequest(
                    self.token, position - position % HASH_BYTES)))
                found = self._covering(position)
        return found

    @staticmethod
    async def _ask(origin, request):
        """Only the DC that sent the redirect knows its token."""
        try:
            return await origin(request)
        except errors.RPCError as exc:
            if exc.message in TOKEN_ERRORS:
                raise _TokenInvalid from exc
            raise

    async def _part(self, offset: int, limit: int, origin, send) -> bytes:
        # The size of a request is a power of two, also for the last part.
        size = max(MIN_PART_BYTES, 1 << (limit - 1).bit_length())
        for _ in range(MAX_REUPLOADS + 1):
            result = await self._cdn.request(
                self.dc, functions.upload.GetCdnFileRequest(self.token, offset, size), send)
            if isinstance(result, types.upload.CdnFile):
                counter = self._iv[:12] + (offset >> 4).to_bytes(4, "big")
                return aes_ctr(self._key, counter, result.bytes[:limit])
            # The CDN dropped it: have the file's own DC store it there again.
            self.learn(await self._ask(origin, functions.upload.ReuploadCdnFileRequest(
                self.token, result.request_token)))
        raise CdnUnavailable("CDN 反复要求重新上传同一数据块")

    async def read(self, offset: int, limit: int, origin, send) -> bytes:
        position, end, pieces = offset, offset + limit, []
        while position < end:
            known = await self._hash_at(position, origin)
            if known is None:
                # Right only after the last byte, where there is nothing to check.
                if await self._part(position, MIN_PART_BYTES, origin, send):
                    raise CdnContentError(f"CDN 文件在偏移 {position} 处缺少校验值，已拒绝该数据")
                break
            start, size, digest = known
            part = await self._part(start, size, origin, send)
            if sha256(part).digest() != digest:
                raise CdnContentError(f"CDN 文件在偏移 {start} 处校验失败，已拒绝该数据")
            pieces.append(part[position - start:end - start])
            position = start + size
            if len(part) < size or position % MIN_PART_BYTES:
                break  # Confirmed by its hash, and only the end of a file is uneven.
        return b"".join(pieces)


class MediaCdn:
    """One connection per CDN DC of an account, opened on the first redirect."""

    def __init__(self, owner) -> None:
        self.owner = owner
        self._senders: dict[int, _CdnSender] = {}
        self._keys = {}  # Kept for the next connection, in memory only.
        self._dials: dict[int, asyncio.Task] = {}
        self._timers: dict[int, asyncio.TimerHandle] = {}
        self._closers: set[asyncio.Task] = set()
        self._down: dict[int, float] = {}
        self.closed = False  # Until the account connects again.

    def _clock(self) -> float:
        return self.owner._tgdl_transport._clock()

    async def get_file(self, sender, request, scope, send):
        """Answer a GetFile like the file's own DC would, wherever the bytes are."""
        # A redirect is only known to the DC that gave it.
        key = actual_media_dc(self.owner, sender), _file_key(request.location)

        async def origin(question):
            return await send(sender, question)

        for _ in range(MAX_REDIRECTS + 1):
            file = scope.cdn.get(key)
            if file is None:
                request.cdn_supported = True
                result = await send(sender, request)
                if not isinstance(result, types.upload.FileCdnRedirect):
                    return result
                # Parts that were asked for together are each redirected.
                file = scope.cdn.get(key)
                if file is not None and file.same(result):
                    file.learn(result.file_hashes)
                else:
                    file = scope.cdn[key] = _CdnFile(self, result)
            try:
                data = await file.read(request.offset, request.limit, origin, send)
                return types.upload.File(types.storage.FileUnknown(), 0, data)
            except _TokenInvalid:
                if scope.cdn.get(key) is file:
                    del scope.cdn[key]
            except CdnUnavailable:
                request.cdn_supported = None
                result = await send(sender, request)
                if isinstance(result, types.upload.FileCdnRedirect):
                    raise  # Telegram offers this file on that CDN only.
                return result
        raise MediaTransferFailure("CDN 文件令牌反复失效")

    async def request(self, dc: int, request, send):
        for _ in range(LINK_ATTEMPTS):
            sender = await self._connection(dc)
            try:
                return await send(sender, request)
            except (*MEDIA_WAIT_ERRORS, MediaAuthorizationUnavailable, CdnUnavailable):
                raise
            except errors.RPCError as exc:
                if exc.message in TOKEN_ERRORS:
                    raise _TokenInvalid from exc
                if not isinstance(exc, (errors.UnauthorizedError, errors.AuthKeyError)):
                    self._refuse(dc, exc)
                    raise CdnUnavailable(f"CDN 拒绝了文件请求（{type(exc).__name__}）") from exc
                self._forget_key(dc, sender)
                if self._senders.get(dc) is sender:
                    del self._senders[dc]
                    self._close_later(sender)
            except Exception as exc:
                if sender.is_connected():
                    if exhausted_request(exc) or (isinstance(exc, MediaTransferFailure)
                                                  and not isinstance(exc, MediaTransportBusy)):
                        self._refuse(dc, exc)  # It answers, but only with internal errors.
                        raise CdnUnavailable("CDN 反复返回内部错误") from exc
                    raise
                if isinstance(exc, errors.AuthKeyNotFound):
                    self._forget_key(dc, sender)  # A CDN may drop our key at any time.
        self._refuse(dc, ConnectionError())
        raise CdnUnavailable("CDN 连接反复中断")

    def _forget_key(self, dc: int, sender) -> None:
        if self._keys.get(dc) is sender.auth_key:
            del self._keys[dc]

    def _refuse(self, dc: int, reason: Exception) -> None:
        if self._clock() >= self._down.get(dc, -math.inf):
            print(f"[网络诊断] CDN DC{dc} 暂时无法使用（{type(reason).__name__}），"
                  f"{RETRY_SECONDS:g} 秒内改向文件所在 DC 请求")
        self._down[dc] = self._clock() + RETRY_SECONDS

    def send_rejection(self, sender) -> CdnUnavailable | None:
        # A caller can wait for an account permit after obtaining the wire.
        # Revalidate again just before first native pack, not only at dial.
        dc = sender.dc_id
        if self.closed or self._senders.get(dc) is not sender or self._clock() < self._down.get(dc, -math.inf):
            return CdnUnavailable(f"CDN DC{dc} 暂时无法使用")
        return None

    async def _connection(self, dc: int) -> _CdnSender:
        if self.closed or self._clock() < self._down.get(dc, -math.inf):
            raise CdnUnavailable(f"CDN DC{dc} 暂时无法使用")
        task = self._dials.get(dc)
        if task is None:
            sender = self._senders.get(dc)
            if sender is not None and sender.is_connected() and not sender._reconnecting:
                self._touch(dc)
                return sender
            # Shared by all parts, so not a piece of the first one's request.
            task = self._dials[dc] = Context().run(asyncio.create_task, self._dial(dc))
            task.add_done_callback(lambda done: self._dialed(dc, done))
        # Stopping one part leaves the dial to the others. A dial that is stopped
        # because the account closes is not the user's stop of this part.
        await asyncio.wait((task,))
        if task.cancelled():
            raise CdnUnavailable("账号连接正在关闭")
        if self.closed or self._clock() < self._down.get(dc, -math.inf):
            raise CdnUnavailable(f"CDN DC{dc} 暂时无法使用")
        return task.result()

    def _dialed(self, dc: int, task) -> None:
        del self._dials[dc]
        if not task.cancelled():
            task.exception()  # Every part that waited for it may be gone.

    async def _dial(self, dc: int) -> _CdnSender:
        try:
            if (old := self._senders.pop(dc, None)) is not None:
                await join_cleanup(close_sender(old, ConnectionError("CDN 连接已断开")))
            return await asyncio.wait_for(self._open(dc), CONNECT_SECONDS)
        except BaseException as exc:
            if (failed := self._senders.pop(dc, None)) is not None:
                await join_cleanup(close_sender(failed, ConnectionError("CDN 连接未能建立")))
            if not isinstance(exc, Exception):
                raise
            self._refuse(dc, exc)
            raise CdnUnavailable(f"CDN DC{dc} 连接未能建立（{type(exc).__name__}）") from exc

    async def _open(self, dc: int) -> _CdnSender:
        owner = self.owner
        endpoint = cdn_endpoint(await owner(functions.help.GetConfigRequest()), dc, bool(owner._use_ipv6))
        if endpoint is None:
            raise CdnUnavailable("官方配置中没有该 CDN 的地址")
        key, trusted = self._keys.get(dc), None
        if key is None:
            config = await owner(functions.help.GetCdnConfigRequest())
            trusted = _PublicKeys(item.public_key for item in config.public_keys if item.dc_id == dc)
            if not trusted:
                raise CdnUnavailable("官方配置中没有该 CDN 的公钥")
        sender = self._senders[dc] = _CdnSender(key, trusted, loggers=owner._log)
        sender.dc_id = dc
        install_native_sender(sender)
        await sender.connect(owner._connection(
            endpoint.ip_address, endpoint.port, dc, loggers=owner._log,
            proxy=owner._proxy, local_addr=owner._local_addr))
        self._keys[dc] = sender.auth_key
        self._introduce(sender)
        owner._tgdl_observe_sender(sender)
        self._touch(dc)
        print(f"[网络诊断] 已连接 CDN DC{dc}，数据在校验通过后才写入")
        return sender

    def _introduce(self, sender) -> None:
        send = sender.send
        known = False

        def answered(future) -> None:
            nonlocal known
            known = known or (not future.cancelled() and future.exception() is None)

        def cdn_send(request, ordered=False):
            request = unwrap_rpc(request)  # A CDN knows no other wrapper than ours.
            if not isinstance(request, functions.upload.GetCdnFileRequest):
                raise CdnUnavailable("CDN 连接只接受文件分块请求")
            if known:
                return send(request, ordered=ordered)
            # Repeated until the first answer. Nothing here describes the user.
            future = send(functions.InvokeWithLayerRequest(LAYER, functions.InitConnectionRequest(
                api_id=self.owner.api_id, device_model="n/a", system_version="n/a",
                app_version=self.owner._init_request.app_version, system_lang_code="en",
                lang_pack="", lang_code="en", query=request)), ordered=ordered)
            future.add_done_callback(answered)
            return future

        sender.send = cdn_send

    def _touch(self, dc: int) -> None:
        if (timer := self._timers.pop(dc, None)) is not None:
            timer.cancel()
        self._timers[dc] = asyncio.get_running_loop().call_later(IDLE_SECONDS, self._idle, dc)

    def _idle(self, dc: int) -> None:
        del self._timers[dc]
        sender = self._senders.get(dc)
        if sender is None or dc in self._dials:
            return
        if sender._tgdl_native_media_futures:
            self._touch(dc)
        else:
            del self._senders[dc]
            self._close_later(sender)

    def _close_later(self, sender) -> None:
        task = asyncio.create_task(close_sender(sender, ConnectionError("CDN 连接已关闭")))
        self._closers.add(task)
        task.add_done_callback(self._closers.discard)

    async def close(self) -> None:
        self.closed = True
        try:
            dials = tuple(self._dials.values())
            for task in dials:
                task.cancel()
            await join_cleanup(asyncio.gather(*dials, return_exceptions=True))
        finally:
            for timer in self._timers.values():
                timer.cancel()
            self._timers.clear()
            senders = tuple(self._senders.values())
            self._senders.clear()
            self._keys.clear()
            await join_cleanup(asyncio.gather(
                *map(close_sender, senders), *self._closers, return_exceptions=True))
