"""A local push race must not strand a different, claimable realtime file."""
import asyncio
from contextlib import closing
from dataclasses import replace
from types import SimpleNamespace
from typing import NamedTuple

import pytest
from telethon.tl.types import Channel, ChatPhotoEmpty, PeerChannel

from tests.test_realtime_lifecycle import (
    ACCOUNT, GROUP, PEER, OfflineTelegram, make_app, post, published_photos,
)
from tests.test_realtime_push_dispatch import LIVE, job
from tgdl import gui, monitor_flow, multi_runtime
from tgdl.accounts import Account
from tgdl.history import DownloadHistory
from tgdl.slots import make_plan


SECONDARY = "secondary"
OTHER = dict(LIVE, peer_id=PEER + 1, target="@another_joined_group")


class Request(NamedTuple):
    account: str
    mid: int
    claims: list[tuple[int, int, str]]
    covered: bool


@pytest.mark.parametrize("challenger", [ACCOUNT, SECONDARY])
@pytest.mark.parametrize(("case", "extras"), [
    ("mixed", 0), ("mixed", 3),  # push 1 races, file 2 is known only to SQLite
    ("both-fresh", 0), ("queue-only", 0),
    ("throttled", 0), ("throttled-queue", 0),  # two channels sharing one effective worker
    ("borrow", 3),              # idle ordinary lane, own fixed lane already occupied
    ("cooldown", 0), ("claimed", 0), ("unvalidated", 0), ("busy-channel", 0),
    ("extra-only", 3),          # an extra lane can't take a SQLite-only job
])
def test_dispatch_covers_distinct_work_before_racing(tmp_path, monkeypatch, challenger, case, extras):
    """Hold A on 1, then start B; observe actual media requests before releasing anything."""
    leader = SECONDARY if challenger == ACCOUNT else ACCOUNT
    throttled = case in {"throttled", "throttled-queue"}
    cross_peer = throttled or case in {"unvalidated", "busy-channel"}
    second = replace(job(2), peer_id=OTHER["peer_id"], target=OTHER["target"]) if cross_peer else job(2)
    key2 = second.peer_id, second.message_id
    rows = {leader: [LIVE], challenger: [LIVE, OTHER] if cross_peer else [LIVE]}
    limits = {leader: 1, challenger: 2 if cross_peer or case == "borrow" else 1}
    can_cover = throttled or case in {"mixed", "both-fresh", "queue-only", "borrow"}
    path = tmp_path / "tgdl_download_history.sqlite3"
    monkeypatch.setenv("TGDL_DATA_DIR", str(tmp_path))
    monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(path))
    if throttled:
        monkeypatch.setattr(monitor_flow.MonitorAutoThrottle, "effective_workers", property(lambda self: 1))

    async def run(history):
        entered = asyncio.Queue()
        started, stopped = [], []
        other_group = Channel(OTHER["peer_id"], "Other", ChatPhotoEmpty(), None, broadcast=True)

        class Held(OfflineTelegram):
            def __init__(self, account):
                super().__init__({1: post(1), 2: post(2)})
                self.account = account
                self.server[2].peer_id = PeerChannel(second.peer_id)

            async def get_entity(self, peer):
                return {PEER: GROUP, OTHER["peer_id"]: other_group}[peer.channel_id]

            async def get_messages(self, entity, *, ids):
                self.lookups.append((entity.id, ids))
                return self.server[ids]

            async def download_media(self, message, **kwargs):
                # Snapshot at the transport boundary, not a later completion or an attempted claim.
                claims = [row[:3] for row in history.active_claims()]
                started.append((self.account, message.id))
                covered = not slots.file_available(key2) and slots.file_tasks.running(key2, challenger)
                entered.put_nowait(Request(self.account, message.id, claims, covered))
                try:
                    await asyncio.Future()
                finally:
                    stopped.append((self.account, message.id))

        clients = {a: Held(a) for a in rows}
        app = make_app(tmp_path, clients[ACCOUNT], [LIVE])
        app._monitored = rows[ACCOUNT]
        slots = app._slots
        slots.configure(make_plan([(a, limits[a], rows[a]) for a in rows],
                                  extras={leader: 0, challenger: extras}))
        settings = app.settings = SimpleNamespace(
            download_dir=tmp_path / "files", temp_download_dir=None, media_speed_kib=0,
            media_concurrency=limits[SECONDARY], media_retries=0, chunk_concurrency=1,
        )
        aux = multi_runtime.AccountMonitorRuntime(
            Account(SECONDARY, SECONDARY), app._account_registry, slots=slots,
            ask=None, on_log=lambda *_: None, on_saved=lambda *_: None, on_progress=lambda *_: None,
        )
        aux.client = clients[SECONDARY]
        assert aux.start_monitoring()
        monkeypatch.setattr(aux, "_channels", lambda: rows[SECONDARY])
        monkeypatch.setattr(multi_runtime, "read_env_values", lambda _: vars(settings))
        ready = {ACCOUNT: app._realtime_ready, SECONDARY: aux._realtime_ready}

        def start(account):
            coro = (app._monitor_download_dispatch(limits[ACCOUNT], 0, 1) if account == ACCOUNT
                    else aux._download_loop(settings))
            return asyncio.create_task(coro)

        def push(account, mid):
            durable = asyncio.Event()
            durable.set()
            ready[account].push(LIVE, job(mid), clients[account].server[mid], GROUP, 1, durable)

        for account in rows:
            peers = {row["peer_id"] for row in rows[account]}
            if case == "unvalidated":
                # A saved channel and a durable row are not proof of current access.
                peers.discard(OTHER["peer_id"])
            ready[account].service = SimpleNamespace(ready_peers=peers, valid_push=lambda *_: True)
            history.start_realtime(account, PEER, "live", 0)
            history.commit_realtime(account, PEER, "live", 1, [job(1)])
        assert history.pending_count() == 1 and not published_photos(tmp_path)
        push(leader, 1)
        workers = [start(leader)]
        held = lease = None
        try:
            assert await asyncio.wait_for(entered.get(), 5) == (leader, 1, [], False)
            assert not clients[leader].lookups
            # Do not admit file 2 or wake the challenger until the first real request for 1.
            history.start_realtime(challenger, second.peer_id, "live", 0)
            history.commit_realtime(challenger, second.peer_id, "live", 2, [second])
            assert history.pending_count() == 2 and slots.file_available(key2)
            if case == "cooldown":
                history.defer_realtime_push(challenger, *key2, 3600)
            elif case == "claimed":
                lease = history.try_claim("elsewhere", *key2)
                assert lease
            elif case in {"borrow", "extra-only", "busy-channel"}:
                row = OTHER if case == "busy-channel" else LIVE
                peer = row["peer_id"]
                held = slots.acquire(challenger, limits[challenger], peer, file_key=(peer, 99),
                                     realtime_item=row)
                assert held is not None

            if can_cover:
                assert second in history.pending_for_peer(second.peer_id, account_id=challenger, realtime=True)
            if case not in {"queue-only", "throttled-queue"}:
                push(challenger, 1)
            if case == "both-fresh":
                push(challenger, 2)
            workers.append(start(challenger))
            first = await asyncio.wait_for(entered.get(), 5)
            if not can_cover:
                assert first[:2] == (challenger, 1)
                assert first.claims == ([(*key2, "elsewhere")] if lease else [])
                assert not first.covered and not clients[challenger].lookups
                assert slots.file_available(key2)
                return
            # Two independent tasks may reach the network in either order. A duplicate
            # is only spare capacity if file 2 already owns a permit AND a durable claim.
            assert first.covered, ("file 2 has no transport", first)
            assert first.claims == ([] if case == "both-fresh" else [(*key2, challenger)])
            if extras:
                other = await asyncio.wait_for(entered.get(), 5)
                assert {first[:2], other[:2]} == {(challenger, 1), (challenger, 2)}
                assert other.covered and other.claims == [(*key2, challenger)]
            else:
                assert first[:2] == (challenger, 2)
            assert clients[challenger].lookups == ([] if case == "both-fresh" else [key2])
        finally:
            # Exercise the abort path with the media RPCs still outstanding.
            for task in workers:
                task.cancel()
            outcomes = await asyncio.wait_for(asyncio.gather(*workers, return_exceptions=True), 5)
            slots.release(held)
            if lease:
                history.release_claim("elsewhere", *key2, token=lease)
            assert all(isinstance(result, asyncio.CancelledError) for result in outcomes), outcomes
            assert sorted(stopped) == sorted(started)
            assert not any(slots.base_in_use(a) for a in rows)
            for key in ((PEER, 1), key2):
                assert slots.file_available(key) and not slots.file_tasks.running(key)

    with closing(DownloadHistory(path)) as history:
        asyncio.run(run(history))
        assert not history.active_claims()
        assert history.pending_count() == 2 and not published_photos(tmp_path)
        assert not history.publication_intents()
        assert not any(history.contains(*key) for key in ((PEER, 1), key2))
        # Aborting a claimed transfer must not impose a new account cooldown.
        eligible = history.pending_for_peer(second.peer_id, account_id=challenger, realtime=True)
        assert (second in eligible) == (case != "cooldown")
