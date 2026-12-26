"""A block the server keeps failing is repeated in place; the file is not restarted."""
import asyncio
import contextlib
import io
from collections import Counter
from types import SimpleNamespace

import pytest
from telethon import errors
from telethon.client import users

from tests.test_media_flood_resume import Server, content, message
from tests.test_parallel_native_cleanup import B, flow, offline
from tgdl import chunked, downloader, monitor_flow
from tgdl.client import DiagnosticTelegramClient
from tgdl.media_cdn import CdnUnavailable
from tgdl.media_idle import MediaIdleTimeout
from tgdl.monitor_rpc import MediaFetchTimeout, MediaTransferFailure, exhausted_block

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


def test_only_an_exhausted_server_request_is_repeated_in_place():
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
