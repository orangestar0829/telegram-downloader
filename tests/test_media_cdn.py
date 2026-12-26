"""CDN files: a synthetic Telegram DC and a CDN that speaks real MTProto, offline."""
import asyncio
import contextlib
import io
import os
import struct
import time
from hashlib import sha1, sha256
from types import SimpleNamespace

import pytest
import rsa
from telethon import TelegramClient, errors, functions, helpers, types
from telethon.crypto import AES, AuthKey, rsa as server_keys
from telethon.extensions import BinaryReader
from telethon.network.mtprotostate import MTProtoState
from telethon.tl.core import MessageContainer, TLMessage

from tests.test_media_assist import config
from tests.test_media_flood_resume import content, message
from tests.test_parallel_native_cleanup import B, flow, offline
from tgdl import aes_ctr, chunk_io, downloader, media_cdn
from tgdl.client import DiagnosticTelegramClient
from tgdl.media_cdn import CdnContentError, CdnUnavailable
from tgdl.media_transport import media_transport_scope

CDN = 203
# A throwaway key pair made for this test only.
_P = 0xfbac4972b6127fde614c9f2acadbe7d625cca26ce815857c3b64b84a171ea31203dd9fa7a8bc3214056b390bf41c0a7848eccb1779621eec1e092a86898cfb879e14dfec9429a87ad4bf6c701ce13cac7ecdea6aa5012bc4e405236ba96a5ea2e74958111ee401a6bb627755badc7d87bfa5715ec85026a686de554013abd8a2d4bbc5d5d7275ead
_Q = 0xa7af8253e5bb1594051b5a762ab69a3da0dac54e60f29d876d888e681d63e1843dc407fe456160987b2b62ca4afb3b3c8781628a557662e4e7c0245067fecf1d6743123c95d0a96ce1b55206e3cd7561ac6a28e5929a9cb74ec3b74c5bc8d951d43a014eead9932025440cc183fe477b1373d4f4df629b1b
_N = _P * _Q
_D = pow(65537, -1, (_P - 1) * (_Q - 1))
PUBLIC = rsa.PublicKey(_N, 65537)
PEM = PUBLIC.save_pkcs1().decode()
DH_PRIME = 2 ** 2048 - 1942289  # The client checks ranges, not whether it is prime.
MODES = pytest.mark.parametrize("monitored", [False, True], ids=["fixed", "monitor"])


class Wire:
    def __init__(self, server, address):
        self.server, self.address = server, address
        self._connected = False
        self.inbox = asyncio.Queue()

    async def connect(self, timeout=None):
        await self.server.accept(self)
        self._connected = True

    async def disconnect(self):
        self._connected = False

    async def send(self, data):
        self.server.receive(self, data)

    async def recv(self):
        item = await self.inbox.get()
        if isinstance(item, Exception):
            raise item
        return item


class CdnServer:
    """The key exchange and message encryption of a real server, for one CDN."""

    def __init__(self):
        self.parts = {}  # token -> encrypted file
        self.keys = {}
        self.wires = []
        self.served = []
        self.introductions = []
        self.handshakes = 0
        self.accepting = None
        self.answer = lambda index, raw: None  # A different answer to this request.
        self.requests = 0
        self.last_id = 0
        self.callbacks = []

    def connection(self, ip, port, dc, *, loggers, proxy, local_addr):
        assert dc == CDN
        return Wire(self, (ip, port))

    async def accept(self, wire):
        self.wires.append(wire)
        if self.accepting is not None:
            await self.accepting()

    def open(self):
        return [wire for wire in self.wires if wire._connected]

    def receive(self, wire, data):
        key_id, = struct.unpack("<Q", data[:8])
        if not key_id:
            with BinaryReader(data[20:]) as reader:
                body = bytes(self.exchange(wire, reader.tgread_object()))
            wire.inbox.put_nowait(struct.pack("<qqi", 0, self.message_id(), len(body)) + body)
            return
        key = self.keys.get(key_id)
        if key is None:
            wire.inbox.put_nowait(struct.pack("<i", -404))
            return
        plain = AES.decrypt_ige(data[24:], *MTProtoState._calc_key(key.key, data[8:24], True))
        assert sha256(key.key[88:120] + plain).digest()[8:24] == data[8:24]
        with BinaryReader(plain) as reader:
            reader.read_long()
            session, msg_id, seq = reader.read_long(), reader.read_long(), reader.read_int()
            reader.read_int()
            obj = reader.tgread_object()
        for item in obj.messages if isinstance(obj, MessageContainer) else [TLMessage(msg_id, seq, obj)]:
            if type(item.obj).__name__ != "MsgsAck":
                self.handle(wire, key, session, item)

    def exchange(self, wire, request):
        if isinstance(request, functions.ReqPqMultiRequest):
            self.handshakes += 1
            wire.nonce = request.nonce
            wire.server_nonce = int.from_bytes(os.urandom(16), "little", signed=True)
            return types.ResPQ(wire.nonce, wire.server_nonce, (1229739323 * 1402015859).to_bytes(8, "big"),
                               [server_keys._compute_fingerprint(PUBLIC)])
        nonces = wire.nonce, wire.server_nonce
        if isinstance(request, functions.ReqDHParamsRequest):
            secret = pow(int.from_bytes(request.encrypted_data, "big"), _D, _N).to_bytes(255, "big")
            with BinaryReader(secret[20:]) as reader:
                wire.new_nonce = reader.tgread_object().new_nonce
            wire.cipher = helpers.generate_key_data_from_nonce(wire.server_nonce, wire.new_nonce)
            wire.a = int.from_bytes(os.urandom(256), "big")
            inner = bytes(types.ServerDHInnerData(*nonces, 3, DH_PRIME.to_bytes(256, "big"),
                          pow(3, wire.a, DH_PRIME).to_bytes(256, "big"), int(time.time())))
            answer = sha1(inner).digest() + inner
            return types.ServerDHParamsOk(*nonces, AES.encrypt_ige(
                answer + os.urandom(-len(answer) % 16), *wire.cipher))
        assert isinstance(request, functions.SetClientDHParamsRequest)
        with BinaryReader(AES.decrypt_ige(request.encrypted_data, *wire.cipher)[20:]) as reader:
            g_b = int.from_bytes(reader.tgread_object().g_b, "big")
        key = AuthKey(server_keys.get_byte_array(pow(g_b, wire.a, DH_PRIME)))
        self.keys[key.key_id] = key
        return types.DhGenOk(*nonces, key.calc_new_nonce_hash(wire.new_nonce, 1))

    def message_id(self):
        self.last_id = max(self.last_id + 4, int(time.time()) << 32 | 1)
        return self.last_id

    def handle(self, wire, key, session, item):
        raw = item.obj
        if isinstance(raw, functions.InvokeWithLayerRequest):
            self.introductions.append(raw.query)
            raw = raw.query.query
        assert isinstance(raw, functions.upload.GetCdnFileRequest), raw
        assert raw.offset % 4096 == raw.limit % 4096 == 2 ** 20 % raw.limit == 0
        assert raw.offset >> 20 == (raw.offset + raw.limit - 1) >> 20
        self.requests += 1
        result = self.answer(self.requests, raw)
        if isinstance(result, Exception):
            wire.inbox.put_nowait(result)
            return
        if result is None:
            if raw.file_token not in self.parts:
                result = types.RpcError(400, "FILE_TOKEN_INVALID")
            else:
                self.served.append(raw.offset)
                result = types.upload.CdnFile(self.parts[raw.file_token][raw.offset:raw.offset + raw.limit])
        # Answers overtake each other: completion order varies.
        delay = .002 + .002 * (raw.offset // B % 3)
        self.callbacks.append(asyncio.get_running_loop().call_later(
            delay, self.reply, wire, key, session, item.msg_id, result))

    def reply(self, wire, key, session, msg_id, result):
        self.push(wire, key, session, struct.pack("<Iq", 0xf35c6d01, msg_id) + bytes(result))

    def push(self, wire, key, session, body):
        data = struct.pack("<qqqii", 0, session, self.message_id(), 1, len(body)) + body
        data += os.urandom(-(len(data) + 12) % 16 + 12)
        msg_key = sha256(key.key[96:128] + data).digest()[8:24]
        wire.inbox.put_nowait(struct.pack("<Q", key.key_id) + msg_key
                              + AES.encrypt_ige(data, *MTProtoState._calc_key(key.key, msg_key, False)))


class Telegram:
    """The file's own DC. It redirects to the CDN whoever supports that."""

    def __init__(self, data, *, hashes=True):
        self.client = client = offline(DiagnosticTelegramClient)
        self.data = data
        self.cdn = CdnServer()
        self.give_hashes = hashes
        self.sent = []
        self.redirects = lambda raw: True
        self.answer = lambda raw: None
        self.pem = PEM
        self.options = [types.DcOption(CDN, "192.0.2.9", 443, cdn=True)]
        self.token, self.generation = None, 0
        self.renew()
        client._sender.auth_key.key = bytes(range(256))  # Synthetic, in memory only.
        client._sender.send = self.send
        client._sender._tgdl_observed = False
        client._tgdl_observe_sender(client._sender)
        client._connection = self.cdn.connection

    def renew(self):
        self.cdn.parts.pop(self.token, None)
        self.generation += 1
        self.token = b"token-%d" % self.generation
        self.key, self.iv = os.urandom(32), os.urandom(12) + b"\xff" * 4
        self.cdn.parts[self.token] = aes_ctr.aes_ctr(self.key, self.iv[:12] + bytes(4), self.data)

    def hashes(self, start=0, count=None):
        ends = range(start, len(self.data), B)
        return [types.FileHash(i, min(B, len(self.data) - i), sha256(self.data[i:i + B]).digest())
                for i in ends[:count]]

    def asked(self, kind):
        return [raw for raw in self.sent if isinstance(raw, kind)]

    def files(self):
        """Offsets whose bytes came from Telegram itself."""
        return self.from_telegram

    from_telegram = ()

    def send(self, request, ordered=False):
        loop = asyncio.get_running_loop()
        future = loop.create_future()
        raw = request
        while hasattr(raw, "query"):
            raw = raw.query
        self.sent.append(raw)

        def reply():
            if future.done():
                return
            result = self.answer(raw)
            if result is None:
                result = self.respond(raw)
            if isinstance(result, Exception):
                future.set_exception(result)
            else:
                future.set_result(result)
        loop.call_later(.002, reply)
        return future

    def respond(self, raw):
        if isinstance(raw, functions.help.GetConfigRequest):
            return config(self.options)
        if isinstance(raw, functions.help.GetCdnConfigRequest):
            return types.CdnConfig([types.CdnPublicKey(CDN, self.pem)])
        if isinstance(raw, functions.upload.GetFileRequest):
            if raw.cdn_supported and self.redirects(raw):
                return types.upload.FileCdnRedirect(CDN, self.token, self.key, self.iv,
                                                    self.hashes() if self.give_hashes else [])
            self.from_telegram = (*self.from_telegram, raw.offset)
            return types.upload.File(types.storage.FileUnknown(), 0, self.data[raw.offset:raw.offset + raw.limit])
        assert raw.file_token == self.token
        if isinstance(raw, functions.upload.GetCdnFileHashesRequest):
            return self.hashes(raw.offset, 10)
        assert isinstance(raw, functions.upload.ReuploadCdnFileRequest)
        return self.hashes(0, 1)

    def settled(self):
        gate = self.client._tgdl_transport
        return gate._reserved == gate._bytes == gate._packed == gate._held == 0 and not gate._accepted

    async def save(self, path, *, monitored=False, retries=0, output=None):
        with contextlib.redirect_stdout(output or io.StringIO()):
            return await asyncio.wait_for(downloader._download_with_retry(
                self.client, message(len(self.data)), path, "cdn", downloader.DownloadStats(), skip_existing=False,
                retries=retries, chunk_concurrency=8, monitor_flow=flow(8) if monitored else None), 20)

    async def close(self):
        await self.client._tgdl_close_media()
        for callback in self.cdn.callbacks:
            callback.cancel()
        assert not self.cdn.open()
        labels = "_send_loop", "_recv_loop", "MediaCdn", "close_sender", "_reconnect"
        await asyncio.sleep(.01)
        assert not [t for t in asyncio.all_tasks() if any(label in repr(t.get_coro()) for label in labels)]


async def reached(condition, timeout=5):
    async with asyncio.timeout(timeout):
        while not condition():
            await asyncio.sleep(.001)


def offsets(size):
    return list(range(0, size, B))


def test_ctr_matches_the_published_vectors_with_either_library(monkeypatch):
    key = bytes.fromhex("603deb1015ca71be2b73aef0857d77811f352c073b6108d72d9810a30914dff4")
    counter = bytes.fromhex("f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff")
    plain = bytes.fromhex("6bc1bee22e409f96e93d7e117393172aae2d8a571e03ac9c9eb76fac45af8e51"
                          "30c81c46a35ce411e5fbc1191a0a52eff69f2445df4f9b17ad2b417be66c3710")
    cipher = bytes.fromhex("601ec313775789a5b7a7f504bbf3d228f443e3ca4d62b59aca84e990cacaf5c5"
                           "2b0930daa23de94ce87017ba2d84988ddfc9c58db67aada613c2dd08457941a6")
    long = os.urandom(5000)
    expected = aes_ctr.aes_ctr(key, b"\xff" * 16, long)  # The counter wraps around.
    for library in (aes_ctr._openssl(), None):
        monkeypatch.setattr(aes_ctr, "_openssl", lambda: library)
        assert aes_ctr.aes_ctr(key, counter, plain) == cipher
        assert aes_ctr.aes_ctr(key, counter, cipher[:37]) == plain[:37]
        assert aes_ctr.aes_ctr(key, b"\xff" * 16, long) == expected
        assert aes_ctr.aes_ctr(key, counter, b"") == b""
    with pytest.raises(ValueError):
        aes_ctr.aes_ctr(key, counter * 2, plain)


@MODES
def test_file_comes_from_the_cdn_with_a_key_and_introduction_of_its_own(tmp_path, monitored):
    async def run():
        env = Telegram(content(40 * B + 99))
        trusted = dict(server_keys._server_keys)
        try:
            saved = await env.save(tmp_path, monitored=monitored)
            assert saved.read_bytes() == env.data
            assert sorted(env.cdn.served) == offsets(len(env.data)) and not env.files()  # Each block once.
            assert env.cdn.handshakes == len(env.cdn.wires) == 1
            # The account's key never reaches a CDN, and its keys are trusted for it alone.
            assert env.client._sender.auth_key.key_id not in env.cdn.keys
            assert server_keys._server_keys == trusted
            for init in env.cdn.introductions:
                assert (init.device_model, init.system_version, init.lang_code) == ("n/a", "n/a", "en")
                assert init.params is None and init.proxy is None
            assert 0 < len(env.cdn.introductions) < len(env.cdn.served)
            assert not env.asked(functions.upload.GetCdnFileHashesRequest) and env.settled()
        finally:
            await env.close()
    asyncio.run(run())


@MODES
def test_redirect_in_the_middle_continues_at_the_current_offsets(tmp_path, monitored):
    async def run():
        env = Telegram(content(48 * B + 5))
        env.redirects = lambda raw: len(env.files()) >= 20
        try:
            saved = await env.save(tmp_path, monitored=monitored)
            assert saved.read_bytes() == env.data
            assert len(env.files()) == 20 and env.cdn.served
            assert sorted((*env.files(), *env.cdn.served)) == offsets(len(env.data))  # Nothing twice.
        finally:
            await env.close()
    asyncio.run(run())


@pytest.mark.parametrize("size", [1, 4096, 70_000, B])
def test_small_files_use_the_ordinary_path_and_the_same_checks(tmp_path, size):
    async def run():
        env = Telegram(content(size))
        try:
            assert (await env.save(tmp_path)).read_bytes() == env.data
            assert env.cdn.served and not env.files()
        finally:
            await env.close()
    asyncio.run(run())


@MODES
@pytest.mark.parametrize("kind", ["altered", "short", "empty", "no-hash"])
def test_unconfirmed_part_never_reaches_the_disk(tmp_path, monkeypatch, monitored, kind):
    async def run():
        env = Telegram(content(24 * B), hashes=kind != "no-hash")
        bad = 7 * B
        written = []
        write = chunk_io._write_block

        def record(path, offset, data):
            written.append(offset)
            assert bytes(data) == env.data[offset:offset + len(data)]
            write(path, offset, data)
        monkeypatch.setattr(chunk_io, "_write_block", record)

        def tampered(index, raw):
            if raw.offset != bad or kind == "no-hash":
                return None
            block = env.cdn.parts[raw.file_token][bad:bad + B]
            return types.upload.CdnFile({"altered": block[:-1] + bytes([block[-1] ^ 1]),
                                         "short": block[:4096], "empty": b""}[kind])
        env.cdn.answer = tampered
        if kind == "no-hash":
            env.answer = lambda raw: ([item for item in env.hashes() if item.offset != bad]
                                      if isinstance(raw, functions.upload.GetCdnFileHashesRequest) else None)
        output = io.StringIO()
        try:
            assert await env.save(tmp_path, monitored=monitored, output=output) is None
            assert bad not in written and not list(tmp_path.rglob("*.mp4"))
            assert ("缺少校验值" if kind == "no-hash" else "校验失败") in output.getvalue()
            await reached(env.settled)
        finally:
            await env.close()
    asyncio.run(run())


@MODES
def test_missing_hashes_are_requested_from_telegram_itself(tmp_path, monitored):
    async def run():
        env = Telegram(content(40 * B + 99), hashes=False)
        try:
            assert (await env.save(tmp_path, monitored=monitored)).read_bytes() == env.data
            asked = env.asked(functions.upload.GetCdnFileHashesRequest)
            assert 4 <= len(asked) < 41  # One answer serves several parts.
            assert sorted(env.cdn.served) == offsets(len(env.data))
        finally:
            await env.close()
    asyncio.run(run())


@MODES
def test_dropped_part_is_stored_again_and_then_downloaded(tmp_path, monitored):
    async def run():
        env = Telegram(content(24 * B + 9))
        stored = set()

        def answer(index, raw):
            if raw.offset // B % 3 == 0 and raw.offset not in stored:
                return types.upload.CdnFileReuploadNeeded(b"again-%d" % raw.offset)

        def reupload(raw):
            if isinstance(raw, functions.upload.ReuploadCdnFileRequest):
                stored.add(int(raw.request_token.split(b"-")[1]))
        env.cdn.answer, env.answer = answer, reupload
        try:
            assert (await env.save(tmp_path, monitored=monitored)).read_bytes() == env.data
            assert stored == {i for i in offsets(len(env.data)) if i // B % 3 == 0}
            assert len(env.asked(functions.upload.ReuploadCdnFileRequest)) == len(stored) and not env.files()
        finally:
            await env.close()
    asyncio.run(run())


def test_endless_reupload_requests_end_at_the_original_dc(tmp_path):
    async def run():
        env = Telegram(content(4 * B))
        env.cdn.answer = lambda index, raw: types.upload.CdnFileReuploadNeeded(b"again")
        try:
            assert (await env.save(tmp_path)).read_bytes() == env.data
            assert sorted(env.files()) == offsets(len(env.data))
            assert len(env.asked(functions.upload.ReuploadCdnFileRequest)) == 4 * (media_cdn.MAX_REUPLOADS + 1)
        finally:
            await env.close()
    asyncio.run(run())


@MODES
@pytest.mark.parametrize("after", ["new-redirect", "original-dc"])
@pytest.mark.parametrize("error", ["FILE_TOKEN_INVALID", "REQUEST_TOKEN_INVALID"])
def test_invalid_token_returns_to_the_original_dc_and_finishes(tmp_path, monitored, after, error):
    async def run():
        env = Telegram(content(32 * B + 3))
        first = env.token
        ended = False

        def end():
            nonlocal ended
            if not ended:
                ended = True
                env.renew()
                env.redirects = lambda raw: after == "new-redirect"

        def answer(index, raw):
            if raw.file_token == first and (ended or index > 10):
                if error == "REQUEST_TOKEN_INVALID":
                    return types.upload.CdnFileReuploadNeeded(b"stale")
                end()
                return types.RpcError(400, error)

        def reupload(raw):
            if isinstance(raw, functions.upload.ReuploadCdnFileRequest):
                end()
                return errors.BadRequestError(raw, error, 400)
        env.cdn.answer, env.answer = answer, reupload
        try:
            assert (await env.save(tmp_path, monitored=monitored)).read_bytes() == env.data
            assert ended and len(env.cdn.served) >= 10
            assert bool(env.files()) is (after == "original-dc")
            assert sorted((*env.files(), *env.cdn.served)) == offsets(len(env.data))
        finally:
            await env.close()
    asyncio.run(run())


@pytest.mark.parametrize("loss", ["key-forgotten", "connection-dropped"])
def test_lost_key_or_connection_is_renewed_without_losing_a_block(tmp_path, loss):
    async def run():
        env = Telegram(content(48 * B))

        def answer(index, raw):
            if index == 15:
                if loss == "connection-dropped":
                    return ConnectionError("closed by the CDN")
                env.cdn.keys.clear()
        env.cdn.answer = answer
        try:
            assert (await env.save(tmp_path)).read_bytes() == env.data
            assert len(env.cdn.wires) == 2 and not env.files()
            assert env.cdn.handshakes == (2 if loss == "key-forgotten" else 1)
            assert env.settled()
        finally:
            await env.close()
    asyncio.run(run())


@MODES
@pytest.mark.parametrize("reason", ["refused", "foreign-key", "no-key", "no-address", "rejects"])
def test_unusable_cdn_leaves_the_file_to_the_original_dc(tmp_path, monitored, reason):
    async def run():
        env = Telegram(content(24 * B + 1))

        async def refuse():
            raise ConnectionError("offline")
        if reason == "refused":
            env.cdn.accepting = refuse
        elif reason == "foreign-key":  # Whoever answers does not own the published key.
            env.pem = rsa.PublicKey(_N + 2, 65537).save_pkcs1().decode()
        elif reason == "no-key":
            env.respond, respond = (lambda raw: types.CdnConfig([]) if isinstance(
                raw, functions.help.GetCdnConfigRequest) else respond(raw)), env.respond
        elif reason == "no-address":
            env.options = [types.DcOption(CDN, "192.0.2.9", 443)]
        else:
            env.cdn.answer = lambda index, raw: types.RpcError(400, "METHOD_INVALID")
        try:
            assert (await env.save(tmp_path, monitored=monitored)).read_bytes() == env.data
            assert sorted(env.files()) == offsets(len(env.data)) and not env.cdn.served
            assert len(env.cdn.wires) <= 1 and len(env.asked(functions.help.GetConfigRequest)) == 1
            assert not env.cdn.keys or reason == "rejects"
            await reached(env.settled)
        finally:
            await env.close()
    asyncio.run(run())


def test_file_offered_on_an_unusable_cdn_only_fails_without_a_loop(tmp_path):
    async def run():
        env = Telegram(content(4 * B))
        env.options = []
        respond = env.respond

        def always(raw):
            if isinstance(raw, functions.upload.GetFileRequest):
                raw.cdn_supported = True
            return respond(raw)
        env.respond = always
        try:
            assert await env.save(tmp_path) is None
            assert len(env.asked(functions.upload.GetFileRequest)) <= 8
            await reached(env.settled)
        finally:
            await env.close()
    asyncio.run(run())


@pytest.mark.parametrize("error", [(406, "AUTH_KEY_DUPLICATED"), (401, "USER_DEACTIVATED_BAN"),
                                   (401, "SESSION_REVOKED"), (303, "USER_MIGRATE_4")])
def test_nothing_a_cdn_says_affects_the_account(tmp_path, monkeypatch, error):
    async def run():
        env = Telegram(content(12 * B))

        async def forbidden(*args):
            pytest.fail("a CDN must not move the account")
        monkeypatch.setattr(env.client, "_switch_dc", forbidden)
        env.cdn.answer = lambda index, raw: types.RpcError(*error)
        try:
            assert (await env.save(tmp_path)).read_bytes() == env.data
            assist = env.client._tgdl_media_assist
            assert not assist.authorization_invalid and assist.fatal is None and not assist._revoked_keys
            assert not env.client._tgdl_monitor_recovery_disabled
            assert sorted(env.files()) == offsets(len(env.data))
        finally:
            await env.close()
    asyncio.run(run())


def test_updates_and_foreign_answers_of_a_cdn_are_ignored(tmp_path):
    async def run():
        env = Telegram(content(12 * B))
        user = types.User(777, access_hash=1, first_name="spoofed")
        spoofed = types.Updates([], [user], [], date=None, seq=0)
        handle = env.cdn.handle

        def with_updates(wire, key, session, item):
            env.cdn.push(wire, key, session, bytes(spoofed))
            handle(wire, key, session, item)
        env.cdn.handle = with_updates
        env.cdn.answer = lambda index, raw: spoofed if raw.offset == 3 * B else None
        try:
            assert (await env.save(tmp_path)).read_bytes() == env.data
            assert env.client._updates_queue.empty()
            with pytest.raises(ValueError):
                env.client.session.get_input_entity(777)
        finally:
            await env.close()
    asyncio.run(run())


def test_short_flood_of_a_cdn_only_delays_that_part(tmp_path):
    async def run():
        env = Telegram(content(12 * B))
        env.cdn.answer = lambda index, raw: types.RpcError(420, "FLOOD_WAIT_1") if index == 3 else None
        try:
            started = time.monotonic()
            assert (await env.save(tmp_path)).read_bytes() == env.data
            assert time.monotonic() - started >= 1 and not env.files()
            assert sorted(env.cdn.served) == offsets(len(env.data)) and env.settled()
        finally:
            await env.close()
    asyncio.run(run())


@MODES
@pytest.mark.parametrize("when", ["connecting", "transferring"])
def test_stop_leaves_no_budget_and_the_connection_to_other_files(tmp_path, monitored, when):
    async def run():
        env = Telegram(content(64 * B))
        gate = asyncio.Event()
        if when == "connecting":
            env.cdn.accepting = gate.wait
        try:
            task = asyncio.create_task(env.save(tmp_path / "a", monitored=monitored))
            await reached(lambda: env.cdn.wires if when == "connecting" else len(env.cdn.served) > 5)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            await reached(env.settled)
            gate.set()
            assert (await env.save(tmp_path / "b", monitored=monitored)).read_bytes() == env.data
            assert len(env.cdn.wires) == 1 and not env.files()
        finally:
            await env.close()
    asyncio.run(run())


@pytest.mark.parametrize("when", ["connecting", "transferring"])
def test_exit_closes_the_connection_and_opens_no_other_until_the_next_login(tmp_path, monkeypatch, when):
    async def run():
        env = Telegram(content(64 * B))
        if when == "connecting":
            env.cdn.accepting = asyncio.Event().wait
        env.cdn.reply = lambda *args: None
        location = types.InputDocumentFileLocation(1, 2, b"x", "")
        try:
            with media_transport_scope(env.client):
                part = asyncio.create_task(env.client._call(
                    env.client._sender, functions.upload.GetFileRequest(location, 0, B)))
                await reached(lambda: env.cdn.wires if when == "connecting" else env.cdn.served)
                await env.client._tgdl_close_media()
                assert not env.cdn.open()
                outcome, = await asyncio.gather(part, return_exceptions=True)
                if when == "connecting":  # The original DC could still answer here.
                    assert outcome.bytes == env.data[:B]
                else:  # Like a request on the account's own closed connection.
                    assert isinstance(outcome, asyncio.CancelledError)
                # A lane that is still running must not leave a connection behind.
                env.cdn.accepting = None
                late = await env.client._call(
                    env.client._sender, functions.upload.GetFileRequest(location, B, B))
                assert late.bytes == env.data[B:2 * B] and len(env.cdn.wires) == 1
            await reached(env.settled)
            del env.cdn.reply

            async def connected(self):
                return None
            monkeypatch.setattr(TelegramClient, "connect", connected)
            await env.client.connect()
            assert (await env.save(tmp_path)).read_bytes() == env.data
            assert len(env.cdn.wires) == 2 and env.cdn.served
        finally:
            await env.close()
    asyncio.run(run())


def test_idle_connection_is_closed_and_its_key_used_again(tmp_path, monkeypatch):
    async def run():
        env = Telegram(content(8 * B))
        cdn = env.client._tgdl_media_cdn
        try:
            await env.save(tmp_path / "a")
            assert len(env.cdn.open()) == 1
            cdn._timers[CDN].cancel()
            cdn._idle(CDN)
            await reached(lambda: not env.cdn.open())
            assert (await env.save(tmp_path / "b")).read_bytes() == env.data
            assert len(env.cdn.wires) == 2 and env.cdn.handshakes == 1
        finally:
            await env.close()
    asyncio.run(run())


def test_unusable_cdn_is_tried_again_later(tmp_path):
    async def run():
        env = Telegram(content(4 * B))
        now = [100.0]
        env.client._tgdl_media_cdn._clock = lambda: now[0]

        async def refuse():
            raise ConnectionError("offline")
        env.cdn.accepting = refuse
        try:
            await env.save(tmp_path / "a")
            env.cdn.accepting = None
            await env.save(tmp_path / "b")
            assert len(env.cdn.wires) == 1 and not env.cdn.served
            now[0] += media_cdn.RETRY_SECONDS
            assert (await env.save(tmp_path / "c")).read_bytes() == env.data
            assert len(env.cdn.wires) == 2 and sorted(env.cdn.served) == offsets(len(env.data))
        finally:
            await env.close()
    asyncio.run(run())


@pytest.mark.parametrize("offset,limit", [(0, 4 * B), (B // 2, B // 2), (3 * B, B), (4 * B, B)])
def test_reads_that_do_not_match_the_hashed_stretches(offset, limit):
    async def run():
        env = Telegram(content(3 * B + 77), hashes=False)
        location = types.InputDocumentFileLocation(1, 2, b"x", "")
        try:
            request = functions.upload.GetFileRequest(location, offset, limit)
            with contextlib.redirect_stdout(io.StringIO()):
                result = await env.client._call(env.client._sender, request)
            assert isinstance(result, types.upload.File)
            assert result.bytes == env.data[offset:offset + limit]
        finally:
            await env.close()
    asyncio.run(run())


def test_only_the_dc_that_redirected_is_asked_about_the_file():
    async def run():
        env = Telegram(content(2 * B), hashes=False)
        client, elsewhere = env.client, []

        def send(request, ordered=False):
            raw = request
            while hasattr(raw, "query"):
                raw = raw.query
            elsewhere.append(type(raw))
            future = asyncio.get_running_loop().create_future()
            future.set_result(env.respond(raw))
            return future
        exported = SimpleNamespace(dc_id=4, send=send)
        client._tgdl_observe_sender(exported)
        asked = []

        def answer(index, raw):
            if not asked:
                asked.append(raw.offset)
                return types.upload.CdnFileReuploadNeeded(b"again")
        env.cdn.answer = answer
        location = types.InputDocumentFileLocation(1, 2, b"x", "")
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                result = await client._call(exported, functions.upload.GetFileRequest(location, B, B))
            assert result.bytes == env.data[B:]
            assert elsewhere == [functions.upload.GetFileRequest, functions.upload.GetCdnFileHashesRequest,
                                 functions.upload.ReuploadCdnFileRequest]
            assert {type(raw) for raw in env.sent} == {
                functions.help.GetConfigRequest, functions.help.GetCdnConfigRequest}
        finally:
            await env.close()
    asyncio.run(run())


@MODES
def test_files_at_the_same_time_share_one_connection(tmp_path, monitored):
    async def run():
        env = Telegram(content(24 * B + 5))
        try:
            saved = await asyncio.gather(*(env.save(tmp_path / str(i), monitored=monitored) for i in range(3)))
            assert all(path.read_bytes() == env.data for path in saved)
            assert len(env.cdn.wires) == env.cdn.handshakes == 1 and not env.files()
            assert sorted(env.cdn.served) == sorted(offsets(len(env.data)) * 3) and env.settled()
        finally:
            await env.close()
    asyncio.run(run())


def test_redirect_with_a_wrong_key_or_iv_length_is_rejected():
    for key, iv in ((b"k" * 32, b"v" * 32), (b"k" * 16, b"v" * 16)):
        with pytest.raises(CdnContentError):
            media_cdn._CdnFile(None, types.upload.FileCdnRedirect(CDN, b"t", key, iv, []))
    assert issubclass(CdnUnavailable, ValueError)


def test_refused_connected_cdn_is_not_used_during_cooldown(tmp_path):
    async def run():
        env = Telegram(content(4 * B))
        now = [100.0]
        env.client._tgdl_media_cdn._clock = lambda: now[0]
        env.cdn.answer = lambda index, raw: types.RpcError(400, "METHOD_INVALID")
        try:
            assert (await env.save(tmp_path / "a")).read_bytes() == env.data
            first = env.cdn.requests
            assert first > 0 and not env.cdn.served
            env.cdn.answer = lambda index, raw: None
            assert (await env.save(tmp_path / "b")).read_bytes() == env.data
            assert env.cdn.requests == first and not env.cdn.served
            now[0] += media_cdn.RETRY_SECONDS
            assert (await env.save(tmp_path / "c")).read_bytes() == env.data
            assert env.cdn.requests > first and sorted(env.cdn.served) == offsets(len(env.data))
        finally:
            await env.close()
    asyncio.run(run())


def test_cdn_cooldown_cancels_unsent_queued_parts_without_bad_bytes(tmp_path):
    async def run():
        env = Telegram(content(24 * B))
        cdn = env.client._tgdl_media_cdn
        sent_during_cooldown = []
        def answer(index, raw):
            if cdn._clock() < cdn._down.get(CDN, 0):
                sent_during_cooldown.append(raw.offset)
            if index == 1:
                return types.RpcError(400, "METHOD_INVALID")
            return None
        env.cdn.answer = answer
        try:
            # Real CDN key exchange and encrypted native RPCs, more eligible
            # work than the CDN's initial available request slots.
            assert (await env.save(tmp_path, monitored=True)).read_bytes() == env.data
            assert cdn._down.get(CDN, 0) > cdn._clock()
            assert not sent_during_cooldown
            await reached(env.settled)
        finally:
            await env.close()
    asyncio.run(run())


def test_parallel_cdn_parts_already_waiting_for_permits_respect_refusal(tmp_path):
    async def run():
        env = Telegram(content(24 * B))
        cdn = env.client._tgdl_media_cdn
        during = []
        def answer(index, raw):
            if cdn._clock() < cdn._down.get(CDN, 0):
                during.append(raw.offset)
            return types.RpcError(400, "METHOD_INVALID") if index == 1 else None
        env.cdn.answer = answer
        try:
            with media_transport_scope(env.client, summary=True):
                results = await asyncio.wait_for(asyncio.gather(*(
                    env.client._call(env.client._sender, functions.upload.GetFileRequest(
                        types.InputDocumentFileLocation(1, 2, b"x", ""), i * B, B))
                    for i in range(24))), 10)
            assert b"".join(result.bytes for result in results) == env.data
            assert not during and cdn._down.get(CDN, 0) > cdn._clock()
            await reached(env.settled)
        finally:
            await env.close()
    asyncio.run(run())
