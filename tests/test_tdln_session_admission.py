"""Do not start two desktop tdln children on the same saved authorization."""
import asyncio
from contextlib import closing
from dataclasses import replace
from types import SimpleNamespace

import pytest

from tgdl.config import read_env_values, update_env
from tgdl.history import DownloadHistory
from tgdl.slots import SlotCoordinator, make_plan
from tgdl.tdln_backend import session_key
from tests.test_throttle_workers import ORDINARY_JOB, setup_workers


@pytest.mark.parametrize("account", ["default", "secondary"])
def test_tdln_can_reserve_two_files_of_same_channel_inside_one_worker(tmp_path, monkeypatch, account):
    app, owner, db, env, launch, _stop, module = setup_workers(account, tmp_path, monkeypatch)
    state = tmp_path / "tdln"
    state.mkdir()
    update_env({**read_env_values(env), "tdln_executable": str(tmp_path / "tdln.exe"), "tdln_data_dir": str(state),
                "tdln_enabled": "1", "media_speed_kib": "0", "monitor_auto_throttle": "0"}, env)
    if account == "default":
        app._monitor_live_throttle_settings = (False, 0)
    second = replace(ORDINARY_JOB, message_id=2, base="2")

    async def run(ledger):
        started = asyncio.Queue()
        finish = asyncio.Event()

        async def transfer(_client, message, folder, _base, _stats, *, history, peer_id,
                           claim_token, on_claim_committed, scheduled_tdln_settings, **_kw):
            assert scheduled_tdln_settings.tdln_data_dir == state
            started.put_nowait(message.id)
            await finish.wait()
            target = folder / f"{message.id}.mp4"
            assert history.mark_claim_saved(account, peer_id, message.id, "video", target,
                                            token=claim_token)
            on_claim_committed()
            return target

        monkeypatch.setattr(module, "_download_with_retry", transfer)
        worker = launch()
        slots = app._slots if account == "default" else owner._slots
        try:
            assert await asyncio.wait_for(started.get(), 4) == ORDINARY_JOB.message_id
            assert await asyncio.wait_for(started.get(), 4) == second.message_id
            assert slots.base_in_use(account) == 2
            assert len(ledger.active_claims()) == 2
            finish.set()
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)

    with closing(DownloadHistory(db)) as ledger:
        ledger.enqueue_media([ORDINARY_JOB, second])
        asyncio.run(run(ledger))


def test_separate_logged_in_namespaces_can_overlap_and_resume_uses_original_permit():
    slots = SlotCoordinator()
    slots.configure(make_plan([("a", 3, []), ("b", 3, [])]))
    alice, bob = ((11, 21), "alice"), ((11, 21), "bob")
    same_name_different_store = ((11, 34), "alice")
    unknown_store_same_name = (None, "alice")

    def acquire(account, mid, session=None):
        return slots.acquire(account, 3, file_key=(100, mid), scheduled_monitor=True, tdln_session=session)

    original = acquire("a", 1, alice)
    assert original is not None
    assert acquire("a", 2, alice) is None
    assert acquire("b", 2, alice) is None
    assert not slots.tdln_available(unknown_store_same_name)
    assert slots.tdln_available(same_name_different_store)
    other = acquire("b", 3, bob)
    assert other is not None
    assert slots.suspend_scheduled(original)
    following = acquire("a", 2, alice)
    assert following is not None
    assert acquire("a", 1) is None  # resume does not bypass the original session
    assert slots.resume_for_stop("a", 3, (100, 1)) is None
    slots.release(following)
    assert slots.resume_for_stop("a", 3, (100, 1)) is not None
    assert not slots.tdln_available(alice)
    assert slots.tdln_available(None)  # native/routine admission is independent


def test_session_key_uses_store_identity_and_conservative_fallback(tmp_path):
    store = tmp_path / "store"
    store.mkdir()
    other = tmp_path / "other"
    other.mkdir()
    settings = dict(tdln_executable=tmp_path / "tdln.exe", tdln_namespace="test")

    def key(path):
        return asyncio.run(session_key(SimpleNamespace(tdln_data_dir=path, **settings)))

    assert key(store) == key(other / ".." / "store")
    assert key(store) != key(other)
    assert key(tmp_path / "missing") == (None, "test")


@pytest.mark.parametrize(("account", "rival_priority", "third"), [
    ("default", 0, False), ("secondary", 0, False),
    ("default", 5, False), ("secondary", 5, False),
    ("secondary", -5, False), ("secondary", 0, True),
])
def test_tdln_releases_turn_to_waiting_peer_without_pausing_the_batch(
    tmp_path, monkeypatch, account, rival_priority, third,
):
    from telethon.tl.types import Channel, ChatPhotoEmpty
    from tgdl import gui, multi_runtime, tdln_turns
    from tgdl.tdln_turns import TdlnChannelTurns

    app, owner, db, env, launch, _stop, module = setup_workers(account, tmp_path, monkeypatch)
    state = tmp_path / "tdln"
    state.mkdir()
    update_env({**read_env_values(env), "tdln_executable": str(tmp_path / "tdln.exe"),
                "tdln_data_dir": str(state), "tdln_enabled": "1", "media_speed_kib": "0",
                "monitor_auto_throttle": "0"}, env)
    rows = app._monitored if account == "default" else owner._channels()
    rows.append({"target": "@bj", "peer_id": 300, "enabled": True, "types": "video",
                 "priority": rival_priority})
    if third:
        rows.append({"target": "@low", "peer_id": 400, "enabled": True, "types": "video", "priority": -5})
    if account == "default":
        app._monitor_live_throttle_settings = (False, 0)

    async def resolve(_client, target):
        peer = {"@old": 100, "@bj": 300, "@low": 400}[target]
        return Channel(peer, target, ChatPhotoEmpty(), None, megagroup=True)

    monkeypatch.setattr(gui if account == "default" else multi_runtime, "resolve_channel", resolve)
    # This case controls when members leave a turn via gates below. Do not
    # also let host scheduling jitter age the 180 ms initial-fill window.
    monkeypatch.setattr(tdln_turns, "time", SimpleNamespace(monotonic=lambda: 1000))
    old = [replace(ORDINARY_JOB, message_id=n, base=str(n)) for n in (1, 2, 3, 4)]
    bj = replace(ORDINARY_JOB, peer_id=300, target="@bj", title="bj", message_id=10)
    with closing(DownloadHistory(db)) as ledger:
        ledger.enqueue_media(old)

        async def run():
            started = asyncio.Queue()
            gates, pauses = {}, {}
            polled_after_release = asyncio.Event()
            real_candidates = TdlnChannelTurns.candidates

            def observe(turns, channels, slots, group, session, history, paused, **kw):
                result = real_candidates(turns, channels, slots, group, session, history, paused, **kw)
                if len(slots.tdln_group_keys(group)) == 1 and any(
                    item["target"] == "@bj" for item, _ in channels
                ):
                    polled_after_release.set()
                return result

            monkeypatch.setattr(TdlnChannelTurns, "candidates", observe)

            async def transfer(_client, msg, folder, _base, _stats, *, history, peer_id,
                               claim_token, on_claim_committed, monitor_flow, **_kw):
                pause = pauses[msg.id] = monitor_flow.pause
                pause.register()
                gates[msg.id] = asyncio.Event()
                started.put_nowait(msg.id)
                try:
                    await gates[msg.id].wait()
                    await pause.checkpoint()
                    target = folder / f"{msg.id}.mp4"
                    assert history.mark_claim_saved(account, peer_id, msg.id, "video", target,
                                                    token=claim_token)
                    on_claim_committed()
                    return target
                finally:
                    pause.unregister()

            monkeypatch.setattr(module, "_download_with_retry", transfer)
            worker = launch()
            if account != "default":
                owner.peer_by_target["@bj"] = 300
                if third:
                    owner.peer_by_target["@low"] = 400
            try:
                one = await asyncio.wait_for(started.get(), 4)
                two = await asyncio.wait_for(started.get(), 4)
                assert one in (1, 2, 3, 4) and two != one
                ledger.enqueue_media([bj])
                if third:
                    ledger.enqueue_media([replace(bj, message_id=n) for n in (11, 12, 13)]
                                         + [replace(bj, peer_id=400, target="@low", title="low", message_id=20)])
                    gates[one].set()
                    gates[two].set()
                    b1 = await asyncio.wait_for(started.get(), 4)
                    b2 = await asyncio.wait_for(started.get(), 4)
                    assert b1 in (10, 11, 12, 13) and b2 in (10, 11, 12, 13)
                    gates[b1].set()
                    gates[b2].set()
                    # Both high peers still have queued work. Exclude only the
                    # outgoing one and let the secondary weighted chooser run.
                    assert await asyncio.wait_for(started.get(), 4) == 20
                    return
                if rival_priority < 0:
                    # A lower-rank peer need not force a higher-rank batch to
                    # drain, but still competes on weighted occupancy when it
                    # drains naturally. Finish the whole batch in the same poll.
                    gates[one].set()
                    gates[two].set()
                    assert await asyncio.wait_for(started.get(), 4) == 10
                    return
                # In the primary worker the high priority victim logic is evaluated
                # even while all ordinary slots are full. Let it poll the contender.
                if account == "default":
                    full_seen = asyncio.Event()

                    def observe_full(*args, **kw):
                        value = observe(*args, **kw)
                        if len(args[2].tdln_group_keys(args[3])) == 2 and any(
                            item["target"] == "@bj" for item, _ in args[1]
                        ):
                            full_seen.set()
                        return value

                    monkeypatch.setattr(TdlnChannelTurns, "candidates", observe_full)
                    await asyncio.wait_for(full_seen.wait(), 4)
                    assert not pauses[one].requested and not pauses[two].requested
                gates[one].set()
                await asyncio.wait_for(polled_after_release.wait(), 4)
                assert not pauses[two].requested
                assert started.empty()
                gates[two].set()
                assert await asyncio.wait_for(started.get(), 4) == 10
            finally:
                worker.cancel()
                await asyncio.gather(worker, return_exceptions=True)

        asyncio.run(run())


def test_initial_cohort_then_handoff_rotate_three_peers_and_drop_stale_waiters(monkeypatch):
    from tgdl import tdln_turns

    slots, group = SlotCoordinator(), object()
    slots.configure(make_plan([("a", 3, [])]))
    turns = tdln_turns.TdlnChannelTurns()
    clock = SimpleNamespace(now=5.)
    monkeypatch.setattr(tdln_turns, "time", SimpleNamespace(monotonic=lambda: clock.now))
    session = ((12, 34), "a")
    history = SimpleNamespace(is_media_alternate=lambda *_: False)

    def candidates(peers):
        channels = [({"target": str(p), "priority": rank},
                     [replace(ORDINARY_JOB, peer_id=p, message_id=100)]) for p, rank in peers]
        return [job.peer_id for _, job in turns.candidates(channels, slots, group, session, history, set())]

    def admit(peer, mid):
        token = slots.acquire("a", 3, file_key=(peer, mid), scheduled_monitor=True,
                              tdln_session=session, tdln_group=group)
        assert token is not None
        turns.started(peer)
        return token

    peers = [(1, 0), (2, 0), (3, 0)]
    assert candidates(peers) == [1, 2, 3]
    first = admit(1, 1)
    assert candidates(peers) == [1]  # initial cohort can fill while rivals wait
    second = admit(1, 2)
    slots.release(first)
    assert candidates(peers) == []  # staggered finish must not open a refill
    assert candidates([(1, 5), (2, 0)]) == [1]  # lower rank doesn't force a handoff
    assert candidates([(1, 0)]) == [1]  # vanished/held rival no longer blocks
    slots.release(second)
    assert candidates(peers) == [2, 3]
    b = admit(2, 1)
    slots.release(b)
    assert candidates(peers) == [3]  # don't bounce only between two peers
    c = admit(3, 1)
    slots.release(c)
    assert candidates(peers) == [1]
    assert candidates([(1, 0), (2, 8)]) == [1, 2]  # owner 3 is gone: natural boundary


def test_native_alternate_or_native_resume_is_not_blocked_by_tdln_turn():
    from tgdl.tdln_turns import TdlnChannelTurns

    slots, group = SlotCoordinator(), object()
    slots.configure(make_plan([("a", 4, [])]))
    turns = TdlnChannelTurns()
    session = ((12, 34), "a")
    history = SimpleNamespace(is_media_alternate=lambda p, mid: mid == 3, is_realtime_media=lambda *_: True)
    st = slots.acquire("a", 4, file_key=(1, 100), scheduled_monitor=True, tdln_session=session, tdln_group=group)
    parked_native = slots.acquire("a", 4, file_key=(3, 4), scheduled_monitor=True)
    assert st and parked_native and slots.suspend_scheduled(parked_native)
    turns.started(1)
    def entry(p, mids):
        return ({"target": str(p), "priority": 0},
                [replace(ORDINARY_JOB, peer_id=p, message_id=mid) for mid in mids])
    # Peer 2 has a queued tdln job then a native fallback behind it. Peer 3's
    # parked native job must not be reclassified based on its current ledger row.
    result = turns.candidates([entry(1, [1]), entry(2, [2, 3]), entry(3, [4])],
                              slots, group, session, history, {(3, 4)})
    assert [(job.peer_id, job.message_id) for _, job in result] == [(2, 3), (3, 4)]



@pytest.mark.parametrize(("can_refill", "owner_still_ready", "next_peers"), [
    (True, True, {2}), (False, True, {2, 3}), (True, False, {2, 3}),
])
def test_pledge_is_only_for_a_blocked_refill_and_a_still_eligible_owner(
    can_refill, owner_still_ready, next_peers,
):
    from tgdl.tdln_turns import TdlnChannelTurns

    slots, group, session = SlotCoordinator(), object(), ((12, 34), "a")
    slots.configure(make_plan([("a", 2, [])]))
    turns = TdlnChannelTurns()
    history = SimpleNamespace(is_media_alternate=lambda *_: False)

    def candidates(peers, *, can_fill=True):
        rows = [({"target": str(p), "priority": rank}, [replace(ORDINARY_JOB, peer_id=p)])
                for p, rank in peers]
        return {job.peer_id for _, job in turns.candidates(
            rows, slots, group, session, history, set(), can_fill=can_fill,
        )}

    assert candidates([(1, 0)]) == {1}
    token = slots.acquire("a", 2, file_key=(1, 99), scheduled_monitor=True,
                          tdln_session=session, tdln_group=group)
    turns.started(1)
    peers = [(1, 0), (2, 5), (3, -5)]
    assert candidates(peers, can_fill=can_refill) == set()
    slots.release(token)
    assert candidates(peers if owner_still_ready else peers[1:]) == next_peers



def test_parked_owner_resumes_before_fresh_equal_rival_then_yields_instead_of_refilling():
    from tgdl.tdln_turns import TdlnChannelTurns

    slots, group, session = SlotCoordinator(), object(), ((12, 34), "a")
    slots.configure(make_plan([("a", 2, [])]))
    turns = TdlnChannelTurns()
    history = SimpleNamespace(is_media_alternate=lambda *_: False)

    def channels(peers):
        return [({"target": str(p), "priority": 0},
                 [replace(ORDINARY_JOB, peer_id=p, message_id=n) for n in mids]) for p, mids in peers]
    rows = channels([(1, [101, 102]), (2, [201])])
    turns.candidates(rows[:1], slots, group, session, history, set())
    keys = [(1, 101), (1, 102)]
    tokens = []
    for key in keys:
        tokens.append(slots.acquire("a", 2, file_key=key, scheduled_monitor=True,
                                    tdln_session=session, tdln_group=group))
        turns.started(1)
    assert all(slots.suspend_scheduled(t) for t in tokens)
    for key in keys:
        parked = set(keys[keys.index(key):])
        visible = turns.candidates(rows, slots, group, session, history, parked)
        assert any((j.peer_id, j.message_id) == key for _, j in visible)
        assert all(j.peer_id == 1 for _, j in visible)
        resumed = slots.acquire("a", 2, file_key=key, scheduled_monitor=True)
        assert resumed is not None
        turns.resumed(key, slots, group)
        tokens[keys.index(key)] = resumed
        rows[0][1].pop(0)
    slots.release(tokens[0])
    rows = channels([(1, [103]), (2, [201])])
    assert turns.candidates(rows, slots, group, session, history, set()) == []
    slots.release(tokens[1])
    assert [j.peer_id for _, j in turns.candidates(rows, slots, group, session, history, set())] == [2]
