"""Bound the combined catch-up/push writes without losing queue coverage."""
import asyncio
from contextlib import closing

import pytest

from tgdl import realtime
from tgdl.history import DownloadHistory
from tests.test_realtime_ingest import FakeTelegram, PEER, item, pending, photo, wait_for


@pytest.mark.parametrize("interrupt", [None, "write", "generation"])
def test_sparse_history_with_full_push_buffer_uses_proven_prefixes(tmp_path, monkeypatch, interrupt):
    async def run(history):
        client = FakeTelegram([photo(50)])
        rt = realtime.RealtimeMonitor(client, history, "default", log=lambda _: None)
        # Hold the independent push writer: only the catch-up transaction
        # can save these 256 observed posts, now missing from server history.
        monkeypatch.setattr(rt, "_ensure_flusher", lambda _: None)
        monkeypatch.setattr(realtime, "_GAP_SETTLE_SECONDS", 600)
        rt.update([item()])
        try:
            await wait_for(lambda: PEER in rt.ready_peers)
            sub = rt._peers[PEER]
            await client.emit(*(photo(i) for i in range(51, 307)), remember=False)
            client.posts.update({i: photo(i) for i in range(307, 339)})
            sizes = []
            commit = history.commit_realtime

            def record(*args, **kwargs):
                sizes.append(len(args[4]))
                if interrupt == "write" and len(sizes) == 2:
                    raise OSError("second checkpoint write failed")
                return commit(*args, **kwargs)

            monkeypatch.setattr(history, "commit_realtime", record)
            write = rt._commit

            async def checkpoint(*args, **kwargs):
                ok = await write(*args, **kwargs)
                if interrupt == "generation" and len(sizes) == 1:
                    sub.generation += 1  # a reconnect just after this write
                return ok

            monkeypatch.setattr(rt, "_commit", checkpoint)

            if interrupt == "write":
                with pytest.raises(OSError, match="second checkpoint"):
                    await rt._read_window(sub, client.entity, 338, sub.generation)
            else:
                await rt._read_window(sub, client.entity, 338, sub.generation)
            if interrupt:
                assert history.realtime_cursor("default", PEER, "subscription") == 82
                assert pending(history) == list(range(51, 83))
                await rt._read_window(sub, client.entity, 338, sub.generation)
            assert 0 < max(sizes) <= 32
            assert history.realtime_cursor("default", PEER, "subscription") == 338
            assert pending(history) == list(range(51, 339))
        finally:
            await rt.close()

    with closing(DownloadHistory(tmp_path / "state.db")) as history:
        asyncio.run(run(history))


def test_push_in_remaining_prefix_is_included_before_cursor_passes_it(tmp_path, monkeypatch):
    async def run(history):
        client = FakeTelegram([photo(50)])
        rt = realtime.RealtimeMonitor(client, history, "default", log=lambda _: None)
        monkeypatch.setattr(rt, "_ensure_flusher", lambda _: None)
        monkeypatch.setattr(realtime, "_GAP_SETTLE_SECONDS", 600)
        rt.update([item()])
        try:
            await wait_for(lambda: PEER in rt.ready_peers)
            sub = rt._peers[PEER]
            # 90 is present in both sources; 95 arrives while checkpointing
            # and is not in history. Do not rely on a later push flush here.
            await client.emit(*(photo(i) for i in range(51, 89)), photo(90), remember=False)
            client.posts.update({i: photo(i) for i in (90, 120)})
            write = rt._commit
            batches = []

            async def push_between_writes(sub, end, items):
                ok = await write(sub, end, items)
                batches.append([i.message_id for i in items])
                if len(batches) == 1:
                    await client.emit(photo(95), remember=False)
                return ok

            monkeypatch.setattr(rt, "_commit", push_between_writes)
            await rt._read_window(sub, client.entity, 125, sub.generation)
            assert batches == [list(range(51, 83)), [*range(83, 89), 90, 95, 120]]
            assert pending(history) == [*range(51, 89), 90, 95, 120]
            assert history.realtime_cursor("default", PEER, "subscription") == 125
        finally:
            await rt.close()

    with closing(DownloadHistory(tmp_path / "state.db")) as history:
        asyncio.run(run(history))
