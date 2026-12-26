"""A block the server keeps failing is repeated in place; the file is not restarted."""
import asyncio
import contextlib
import io
from collections import Counter
from types import SimpleNamespace

import pytest
from telethon import errors, functions, types
from telethon.client import users
from telethon.network.mtprotosender import MTProtoSender

from tests.test_media_flood_resume import Server, content, message
from tests.test_parallel_native_cleanup import B, flow, offline
from tgdl import chunked, downloader, monitor_flow
from tgdl.client import DiagnosticTelegramClient
from tgdl.media_cdn import CdnUnavailable
from tgdl.media_idle import MediaIdleTimeout
from tgdl.monitor_rpc import (
    MediaFetchTimeout, MediaTransferFailure, exhausted_block, mark_control_failure, monitor_media_requests,
)

ROUND = 6  # Requests in one Telethon call: the first one and five retries.
BLOCKS = 49
MODES = pytest.mark.parametrize("monitored", [False, True], ids=["fixed", "monitor"])
KINDS = pytest.mark.parametrize("kind", [errors.RpcCallFailError, errors.TimeoutError], ids=["internal", "timeout"])


def quick_retries(monkeypatch, monitored):
    """Shorten retry delays only; return those between two calls for one block."""
    real, delays = asyncio.sleep, []

    def shortened(record):
        async def sleep(delay, *args):
            if record is not None and delay >= 1:
                record.append(delay)
            await real(delay / 100, *args)
        names = {name: getattr(asyncio, name) for name in dir(asyncio) if not name.startswith("__")}
        return SimpleNamespace(**{**names, "sleep": sleep})

    monkeypatch.setattr(users, "asyncio", shortened(None))
    if monitored:
        monkeypatch.setattr(monitor_flow, "asyncio", shortened(delays))
    else:
        # The fixed path also polls for diagnostics, with a one second sleep.
        monkeypatch.setattr(chunked, "asyncio", shortened(None))
    return delays


def failing(client, data, failures, kind):
    """Fail each given block that many times; count the requests per block."""
    asked = Counter()

    def answer(_, raw):
        asked[raw.offset // B] += 1
        if asked[raw.offset // B] <= failures.get(raw.offset // B, 0):
            return kind(raw)
    Server(client, data, answer)
    return asked


async def save(client, data, path, monitored, stats=None):
    with contextlib.redirect_stdout(io.StringIO()):
        return await asyncio.wait_for(downloader._download_one(
            client, message(len(data)), path, "test", skip_existing=False,
            stats=stats or downloader.DownloadStats(),
            monitor_flow=flow(8) if monitored else None, chunk_concurrency=8), 20)


@MODES
@KINDS
@pytest.mark.parametrize("rounds", [1, 2])
def test_repeated_server_errors_of_one_block_keep_every_other_block(tmp_path, monkeypatch, monitored, kind, rounds):
    async def run():
        client = offline(DiagnosticTelegramClient)
        delays = quick_retries(monkeypatch, monitored)
        data = content((BLOCKS - 1) * B + 777)
        asked = failing(client, data, {47: rounds * ROUND}, kind)
        result = await save(client, data, tmp_path, monitored)
        assert result.read_bytes() == data
        assert asked.pop(47) == rounds * ROUND + 1
        assert len(asked) == BLOCKS - 1 and set(asked.values()) == {1}
        if monitored:
            assert delays == [1, 2][:rounds]
        gate = client._tgdl_transport
        assert not gate._queue and not gate._accepted and gate._reserved == 0
    asyncio.run(run())


@MODES
def test_each_block_has_its_own_retries(tmp_path, monkeypatch, monitored):
    async def run():
        client = offline(DiagnosticTelegramClient)
        quick_retries(monkeypatch, monitored)
        data = content(BLOCKS * B)
        # A lane owns at least three blocks in a row, so it meets two of these.
        failures = dict.fromkeys((45, 46, 47), 2 * ROUND)
        asked = failing(client, data, failures, errors.RpcCallFailError)
        assert (await save(client, data, tmp_path, monitored)).read_bytes() == data
        assert asked == {n: failures.get(n, 0) + 1 for n in range(BLOCKS)}
    asyncio.run(run())


@MODES
@KINDS
def test_lasting_server_errors_end_without_an_ordinary_fallback(tmp_path, monkeypatch, monitored, kind):
    async def run():
        client = offline(DiagnosticTelegramClient)
        quick_retries(monkeypatch, monitored)

        async def fallback(*args, **kwargs):
            pytest.fail("the ordinary download would start again from the first byte")
        monkeypatch.setattr(client, "download_media", fallback)
        data = content(BLOCKS * B)
        asked = failing(client, data, {20: 10 ** 6}, kind)
        with pytest.raises(ValueError) as raised:
            await save(client, data, tmp_path, monitored)
        # The file retry policy still tells a timeout from another failure.
        expected = ValueError if not monitored else (
            MediaFetchTimeout if kind is errors.TimeoutError else MediaTransferFailure)
        assert type(raised.value) is expected
        assert asked.pop(20) == (chunked.CHUNK_RETRIES + 1) * ROUND
        assert set(asked.values()) == {1}
        assert not list(tmp_path.rglob("*.mp4"))
    asyncio.run(run())


@pytest.mark.parametrize("lasting", [False, True])
@pytest.mark.parametrize("failed_before", [1, ROUND + 1])
def test_lane_taking_over_after_a_downgrade_keeps_the_count(tmp_path, monkeypatch, failed_before, lasting):
    async def run():
        client = offline(DiagnosticTelegramClient)
        quick_retries(monkeypatch, True)
        paid = True
        membership = client._tgdl_transport._membership
        monkeypatch.setattr(membership, "premium", lambda: paid)
        monkeypatch.setattr(membership, "capacity_snapshot", lambda: (paid, (1, 1), (1, int(not paid))))
        data = content(320 * B)
        block = 250  # The first one of lane 25, which a downgrade to 16 lanes stops.
        asked = Counter()

        def answer(_, raw):
            nonlocal paid
            number = raw.offset // B
            asked[number] += 1
            if number == block:
                paid = paid and asked[number] < failed_before
                if lasting or asked[number] <= 2 * ROUND:
                    return errors.RpcCallFailError(raw)
        Server(client, data, answer)
        saving = downloader._download_one(
            client, message(len(data)), tmp_path, "test", skip_existing=False,
            stats=downloader.DownloadStats(), monitor_flow=flow(64), chunk_concurrency=8)
        with contextlib.redirect_stdout(io.StringIO()):
            if lasting:
                with pytest.raises(MediaTransferFailure):
                    await asyncio.wait_for(saving, 20)
            else:
                assert (await asyncio.wait_for(saving, 20)).read_bytes() == data
        assert not paid
        assert asked.pop(block) == ((chunked.CHUNK_RETRIES + 1) * ROUND if lasting else 2 * ROUND + 1)
        assert set(asked.values()) == {1}
    asyncio.run(run())


@MODES
@pytest.mark.parametrize("failing_request", [functions.help.GetConfigRequest, functions.auth.ExportAuthorizationRequest])
def test_failed_preparation_of_another_dc_is_not_a_failed_block(tmp_path, monkeypatch, monitored, failing_request):
    async def run():
        client = offline(DiagnosticTelegramClient)
        delays = quick_retries(monkeypatch, monitored)
        monkeypatch.setattr(DiagnosticTelegramClient, "_config", None)
        asked = Counter()

        def send(request, ordered=False):
            future = asyncio.get_running_loop().create_future()
            asked[type(request)] += 1
            if isinstance(request, failing_request):
                future.set_exception(errors.RpcCallFailError(request))
            else:
                assert isinstance(request, functions.help.GetConfigRequest)
                future.set_result(SimpleNamespace(dc_options=[types.DcOption(4, "192.0.2.4", 443)]))
            return future

        async def connect(sender, connection):
            sender._user_connected = True
        monkeypatch.setattr(MTProtoSender, "connect", connect)
        client._sender.send = send
        client._sender._tgdl_observed = False
        client._tgdl_observe_sender(client._sender)
        media = message(B)
        media.media.document.dc_id = 4
        part = tmp_path / "part"
        with contextlib.redirect_stdout(io.StringIO()), pytest.raises(ValueError) as raised:
            if monitored:
                await monitor_flow.monitor_download_document(client, media.media.document, part, flow(1))
            else:
                await chunked.download_chunked(client, media.media.document, part, parts=1)
        assert type(raised.value) is ValueError and not exhausted_block(raised.value)
        assert asked[failing_request] == ROUND and not delays
    asyncio.run(run())


@MODES
def test_control_failure_inside_the_call_for_a_block_is_not_a_failed_block(tmp_path, monkeypatch, monitored):
    async def run():
        client = offline(DiagnosticTelegramClient)
        delays = quick_retries(monkeypatch, monitored)
        monkeypatch.setattr(DiagnosticTelegramClient, "_config", None)
        asked = Counter()

        def send(request, ordered=False):
            future = asyncio.get_running_loop().create_future()
            asked[type(request)] += 1
            # Telethon looks the other DC up itself, before it repeats the request.
            future.set_exception(errors.UserMigrateError(request, capture=4)
                                 if isinstance(request, functions.upload.GetFileRequest)
                                 else errors.RpcCallFailError(request))
            return future
        client._sender.send = send
        client._sender._tgdl_observed = False
        client._tgdl_observe_sender(client._sender)
        document, part = message(B).media.document, tmp_path / "part"
        with contextlib.redirect_stdout(io.StringIO()), pytest.raises(ValueError) as raised:
            if monitored:
                with monitor_media_requests(client, None):
                    await monitor_flow.monitor_download_document(client, document, part, flow(1))
            else:
                await chunked.download_chunked(client, document, part, parts=1)
        assert type(raised.value) is (MediaTransferFailure if monitored else ValueError)
        assert asked == {functions.upload.GetFileRequest: 1, functions.help.GetConfigRequest: ROUND} and not delays
    asyncio.run(run())


def test_only_an_exhausted_file_request_is_repeated_in_place():
    exhausted = ValueError("Request was unsuccessful 6 time(s)")

    def attributed(kind):
        error = kind("offline")
        error.__cause__ = exhausted
        return error
    assert exhausted_block(exhausted)
    assert exhausted_block(attributed(MediaTransferFailure)) and exhausted_block(attributed(MediaFetchTimeout))
    # These have their own recovery, or are not about one request at all.
    for other in (attributed(CdnUnavailable), attributed(MediaIdleTimeout), MediaFetchTimeout("offline"),
                  MediaTransferFailure("offline"), ValueError("offline")):
        assert not exhausted_block(other)
    mark_control_failure(exhausted)  # Any request ends like this, also one that carries no block.
    for other in (exhausted, attributed(MediaTransferFailure), attributed(MediaFetchTimeout)):
        assert not exhausted_block(other)
