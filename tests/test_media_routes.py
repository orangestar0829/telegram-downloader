"""Adaptive real sender policy: no dial, no user session, no extra production budget."""
import asyncio
from types import SimpleNamespace
from weakref import ref

import pytest
from telethon import errors, types
from telethon.network import MTProtoSender

from tests.test_media_membership import Pipe, client_and_wire, user
from tests.test_media_transport import eventually, request
from tests.test_media_wait_deadline import Clock
from tests.test_parallel_native_cleanup import offline
from tgdl import media_transport
from tgdl.client import DiagnosticTelegramClient
from tgdl.media_routes import SenderPoolPolicy, COLD_ROUTE, MAX_ROUTE, MAX_ROUTES
from tgdl.media_transport import MediaTransportBusy, media_transport_scope, REQUEST_BYTES as B


class Supplied:
    """Test-only provider of distinct real MTProtoSenders and in-memory replies."""
    def __init__(self, clock, client=None):
        self.client = client or offline(DiagnosticTelegramClient)
        self.client._tgdl_media_assist.enabled = False
        self.clock = clock
        clock.attach(self.client)
        self.gate = self.client._tgdl_transport
        self.gate._clock = lambda: clock.now
        self.pipes = []
        self.loops = []

    def add(self, sender=None, dc=1, *, pipe=None):
        if pipe is None:
            if sender is None:
                sender = self.client._sender if not self.pipes else MTProtoSender(None, loggers=self.client._log)
            # Explicit test-only factory ownership for our newly supplied
            # synthetic transport. The production observer never claims one.
            if sender is not self.client._sender and not hasattr(sender, "_tgdl_native_route_owner"):
                sender._tgdl_native_route_owner = ref(self.client)
            pipe = Pipe(self.client, sender, dc)
        async def disconnect_wire():
            pass
        pipe.sender._connection.disconnect = disconnect_wire
        # Each independently supplied synthetic sender has its own actual
        # transport-generation task; no socket or key acquisition occurs.
        loop = asyncio.create_task(asyncio.Event().wait())
        pipe.sender._send_loop_handle = loop
        self.loops.append(loop)
        self.pipes.append(pipe)
        return pipe

    def generation(self, pipe):
        loop = asyncio.create_task(asyncio.Event().wait())
        self.loops.append(loop)
        pipe.sender._send_loop_handle = loop
        return loop

    def policy(self, dc=1):
        pool = SenderPoolPolicy(self.gate, dc)
        self.gate.set_route_policy(pool)
        return pool

    async def close(self):
        for pipe in self.pipes:
            if pipe.sender.is_connected():
                await pipe.sender.disconnect()
        for loop in self.loops:
            loop.cancel()
        await asyncio.gather(*self.loops, return_exceptions=True)
        await asyncio.sleep(0)

    async def media(self, pool, offset, amount=B):
        sender = pool.choose(amount)
        assert sender is not None
        with pool.selection(sender, amount):
            return await self.client._call(sender, request(1, offset, amount), flood_sleep_threshold=0)


async def queues(pipes, count):
    await eventually(lambda: sum(len(p.sender._send_queue._deque) for p in pipes) >= count)


def test_eight_supplied_senders_grow_from_cold_real_packer_windows(monkeypatch):
    async def run():
        # Explicitly TEST-ONLY aggregate capacity for the generalized
        # policy. Production MediaAssist still supplies at most one extra
        # sender and the original real self-dependent 16/32 account gate.
        monkeypatch.setattr(media_transport, "MAX_REQUESTS", MAX_ROUTES * MAX_ROUTE)
        env = Supplied(Clock(monkeypatch))
        main = env.add()
        env.gate._sync_capacity()
        env.gate._window(1).limit = 128
        pool = env.policy()
        pool.register(main.sender)
        available = [MTProtoSender(None, loggers=env.client._log) for _ in range(7)]
        observed_counts = [1]
        reached_before_16 = False
        peak = 0
        offset = 0
        try:
            for wave in range(26):
                active = tuple(pool.routes.values())
                count = sum(route.limit for route in active)
                with media_transport_scope(env.client, remaining=lambda: 130 * 1024 * 1024):
                    tasks = [asyncio.create_task(env.media(pool, offset + i * B)) for i in range(count)]
                    offset += count * B
                    await eventually(lambda: env.gate._reserved == count)
                    await queues(env.pipes, count)
                    for pipe in env.pipes:
                        await pipe.pack()
                    total = sum(len(pipe.media) for pipe in env.pipes)
                    amount = sum(pipe.media_bytes for pipe in env.pipes)
                    assert total == count == env.gate._packed
                    assert amount == count * B == env.gate._packed_bytes
                    assert total <= 128 and amount <= 16 * 1024 * 1024
                    peak = max(peak, total)
                    for pipe in env.pipes:
                        route = pool.routes[pipe.sender]
                        assert len(pipe.media) == route.limit
                        assert pipe.media_bytes == route.limit * B
                        assert route.intentions == route.intended_bytes == 0
                    env.clock.now += .0625
                    for pipe in env.pipes:
                        for state, _ in tuple(pipe.media):
                            await pipe.result(state)
                    results = await asyncio.gather(*tasks)
                    assert len(results) == count and all(len(x.bytes) == B for x in results)
                    assert env.gate._reserved == env.gate._packed == env.gate._packed_bytes == 0
                if available and pool.can_expand(demand=True, blocked=False, now=env.clock.now):
                    reached_before_16 |= any(route.limit < MAX_ROUTE for route in pool.routes.values())
                    nxt = env.add(available.pop(0))
                    assert pool.register(nxt.sender).limit == COLD_ROUTE
                    observed_counts.append(len(pool.routes))
                    assert all(route.successes == 0 for route in pool.routes.values())
                if peak == 128:
                    break
            assert observed_counts == list(range(1, 9)) and reached_before_16
            assert peak == 128 and all(route.limit == MAX_ROUTE for route in pool.routes.values())
            assert len({route.generation for route in pool.routes.values()}) == 8
            assert not pool.can_expand(demand=True, blocked=False, now=env.clock.now)
            # The real provider removes only a now-quiet additional route.
            env.clock.now += 60
            retired = pool.idle(env.clock.now)
            assert retired is not None and retired.ordinal == 7 and retired.retiring
            assert pool.choose(B) is not retired.sender
            assert not pool.can_expand(demand=True, blocked=False, now=env.clock.now)
            assert not pool.remove(retired)  # No fake removal of a live sender.
            await retired.sender.disconnect()
            assert pool.remove(retired) and len(pool.routes) == 7
            assert pool.retry_after == env.clock.now + 16
        finally:
            await env.close()
    asyncio.run(run())


def test_real_route_bytes_and_cancelled_orphans_still_charge_actual_raw(monkeypatch):
    async def run():
        env = Supplied(Clock(monkeypatch))
        main, aux = env.add(), env.add()
        env.gate._sync_capacity()
        env.gate._window(1).limit = 16
        pool = env.policy()
        pool.register(main.sender)
        pool.register(aux.sender)
        try:
            with media_transport_scope(env.client, remaining=lambda: 16 * B):
                large = aux.sender.send(request(1, 0, 4 * B))
                small = aux.sender.send(request(1, 4 * B))
                await queues([aux], 2)
                await aux.pack()
                assert len(aux.media) == 1 and aux.media_bytes == 4 * B
                assert env.gate._reserved == 2 and env.gate._packed == 1
                assert pool.choose(B) is main.sender  # actual unresolved bytes, not count
                await aux.result(aux.media[0][0])
                assert len((await large).bytes) == 4 * B
                await aux.pack()
                await aux.result(aux.media[0][0])
                await small
            with media_transport_scope(env.client):
                # A wire that cannot be restarted keeps every real charge.
                aux.sender._start_reconnect = lambda error: None
                fs = [aux.sender.send(request(2, i * B)) for i in range(4)]
                await queues([aux], 4)
                await aux.pack()
                for f in fs:
                    f.cancel()
                await eventually(lambda: all(p.abandoned_at is not None for p in env.gate._accepted.values()))
                assert len(aux.media) == 4 and all(not state.future.done() for state, _ in aux.media)
                blocked = aux.sender.send(request(3))
                await queues([aux], 1)
                pack = asyncio.create_task(aux.pack())
                await eventually(lambda: any(p.capacity_deferred for p in env.gate._accepted.values()))
                assert not pack.done() and env.gate._reserved == 5
                env.clock.now += media_transport.ORPHAN_GRACE_SECONDS
                env.gate._pump()
                with pytest.raises(MediaTransportBusy):
                    await blocked
                await pack
                assert env.gate._reserved == 4 and env.gate._packed == 4
                for state, _ in tuple(aux.media):
                    await aux.result(state)
                await eventually(lambda: env.gate._reserved == 0)
        finally:
            await env.close()
    asyncio.run(run())


def test_real_timeout_shrinks_extra_and_prior_generation_late_reply_cannot_certify(monkeypatch):
    async def run():
        env = Supplied(Clock(monkeypatch))
        main, aux = env.add(), env.add()
        env.gate._sync_capacity()
        env.gate._window(1).limit = 16
        pool = env.policy()
        pool.register(main.sender, warm_primary=True)
        old = pool.register(aux.sender)
        try:
            with media_transport_scope(env.client, remaining=lambda: 128 * B):
                previous = aux.sender.send(request(1))
                await queues([aux], 1)
                await aux.pack()
                env.generation(aux)
                fresh = pool.register(aux.sender)
                assert fresh is not old and fresh.limit == 4
                assert env.gate._packed == 1
                await aux.result(aux.media[0][0]); await previous
                assert fresh.successes == 0 and fresh.limit == 4
                requests = [aux.sender.send(request(1, (i+1)*B)) for i in range(4)]
                await queues([aux], 4)
                await aux.pack()
                packed = tuple(aux.media)
                assert len(packed) == 4
                for state, _ in packed:
                    await aux.result(state, error=types.RpcError(503, "Timeout"))
                outcomes = await asyncio.gather(*requests, return_exceptions=True)
                assert all(isinstance(e, errors.TimeoutError) for e in outcomes)
                assert pool.timeout_debt == 0 and fresh.retiring and env.gate._reserved == 0
                assert pool.choose(B) is main.sender
                retired_at=env.clock.now
                assert pool.retry_after == retired_at + 16
                await aux.sender.disconnect(); assert pool.remove(fresh)
                for i in range(6):
                    reply=main.sender.send(request(4, i*B))
                    await queues([main],1);await main.pack()
                    env.clock.now+=.0625
                    await main.result(main.media[0][0]);await reply
                    if i<5:
                        assert not pool.can_expand(demand=True,blocked=False,now=retired_at+16)
                assert not pool.can_expand(demand=True, blocked=False, now=retired_at + 15.999)
                env.clock.now=retired_at+16
                assert pool.can_expand(demand=True,blocked=False,now=env.clock.now)
                replacement=env.add();new=pool.register(replacement.sender)
                assert new.ordinal==1 and new.limit==4 and new.successes==0
        finally:
            await env.close()
    asyncio.run(run())


def test_shared_wait_and_existing_premium_inflight_drain_across_real_routes(monkeypatch):
    async def run():
        client, main = client_and_wire()
        env = Supplied(Clock(monkeypatch), client)
        env.add(pipe=main)
        aux, other_dc = env.add(), env.add(dc=2)
        await main.prove(user())
        env.gate._sync_capacity()
        env.gate._window(1).limit = 32
        env.gate._window(2).limit = 4
        try:
            with media_transport_scope(client, remaining=lambda: 32 * 1024 * 1024):
                old = [main.sender.send(request(1, i*B)) for i in range(24)]
                await queues([main], 24)
                await main.pack()
                assert len(main.media) == 24
                pool = env.policy(); pool.register(main.sender, warm_primary=True);pool.register(aux.sender)
                with pytest.raises(ValueError):
                    pool.register(other_dc.sender)  # Existing different-DC sender is not this pool.
                additional = main.sender.send(request(2))
                more = [aux.sender.send(request(3, i*B)) for i in range(4)]
                across = [other_dc.sender.send(request(4, i*B)) for i in range(3)]
                await queues([main, aux, other_dc], 8)
                await aux.pack();await other_dc.pack()
                waiting = asyncio.create_task(main.pack())
                await asyncio.sleep(0)
                assert not waiting.done() and env.gate._packed == 31 and env.gate._packed_bytes == 31 * B
                for state, _ in tuple(main.media)[:9]:
                    await main.result(state)
                await waiting
                assert len(main.media) == 16 and env.gate._packed == 23
                # One real wait is shared across all physical routes/DCs.
                queued = other_dc.sender.send(request(5))
                await queues([other_dc], 1)
                original = aux.media[0][0]
                start = env.clock.now
                await aux.result(original, error=types.RpcError(420,"FLOOD_WAIT_45"))
                assert client._tgdl_media_waits.has_active_wait()
                for remaining in (44.999,):
                    env.clock.now = start + remaining
                    delayed = asyncio.create_task(other_dc.pack())
                    await asyncio.sleep(.01)
                    assert not delayed.done()
                env.clock.now = start + 45
                other_dc.sender._send_queue._ready.set()
                await delayed
                assert len(other_dc.media) == 4
                for pipe in env.pipes:
                    for state, _ in tuple(pipe.media):
                        await pipe.result(state)
                outcomes=await asyncio.gather(*old,additional,*more,*across,queued,return_exceptions=True)
                assert sum(isinstance(x,errors.FloodWaitError) for x in outcomes)==1
                assert env.gate._reserved==env.gate._packed==0
        finally:
            await env.close()
    asyncio.run(run())


@pytest.mark.parametrize("retire", [False, True], ids=["fresh-cohorts", "two-plus-two-dc-timeouts"])
def test_dc_shared_timeout_debt_only_fresh_real_lane_cohorts_repay(monkeypatch, retire):
    async def run():
        env = Supplied(Clock(monkeypatch))
        main, aux = env.add(), env.add()
        env.gate._sync_capacity();env.gate._window(1).limit = 16
        pool = env.policy();first=pool.register(main.sender);second=pool.register(aux.sender)
        offset=0
        async def response(pipe, *, bad=False, delay=.0625):
            nonlocal offset
            future=pipe.sender.send(request(1,offset));offset+=B
            await queues([pipe],1);await pipe.pack()
            state,_=pipe.media[-1]
            env.clock.now+=delay
            await pipe.result(state,error=types.RpcError(503,"Timeout") if bad else None)
            if bad:
                with pytest.raises(errors.TimeoutError):
                    await future
            else:
                assert len((await future).bytes)==B
        try:
            with media_transport_scope(env.client,remaining=lambda:128*B):
                await response(main,bad=True);await response(aux,bad=True)
                assert pool.timeout_debt==2 and not second.retiring
                await response(main);await response(aux)
                assert pool.timeout_debt==2 and first.successes==second.successes==1
                if retire:
                    # The next timeout belongs to a different actual lane;
                    # one true 8s network response contributes the fourth.
                    await response(main,bad=True)
                    assert pool.timeout_debt==3 and not second.retiring
                    await response(aux,delay=8)
                    assert pool.timeout_debt==0 and second.retiring
                    assert pool.choose(B) is main.sender and first.limit<=16
                    assert pool.retry_after==env.clock.now+16
                    return
                # One busy lane cannot pay off a debt of this shared DC.
                await response(main);await response(main)
                assert first.successes==3 and second.successes==1 and pool.timeout_debt==2
                await response(aux);assert pool.timeout_debt==2
                await response(aux)
                assert pool.timeout_debt==1 and first.successes==second.successes==0
                for _ in range(3):
                    await response(main);await response(aux)
                assert pool.timeout_debt==0 and first.successes==second.successes==0
                assert not pool.can_expand(demand=True,blocked=False,now=env.clock.now)
                for _ in range(3):
                    await response(main);await response(aux)
                assert pool.can_expand(demand=True,blocked=False,now=env.clock.now)
                assert not pool.can_expand(demand=True,blocked=True,now=env.clock.now)
                third=env.add();new=pool.register(third.sender)
                assert new.limit==4 and first.successes==second.successes==new.successes==0
        finally:
            await env.close()
    asyncio.run(run())


def test_two_accounts_route_policy_and_active_rate_are_independent(monkeypatch):
    async def run():
        a=Supplied(Clock(monkeypatch));b=Supplied(Clock(monkeypatch))
        main=a.add();extra=a.add();other=b.add()
        for env in (a,b):
            env.gate._sync_capacity();env.gate._window(1).limit=16
        routes=a.policy();r1=routes.register(main.sender);r2=routes.register(extra.sender)
        independent=b.policy();independent.register(other.sender)
        try:
            with media_transport_scope(a.client,rate=lambda:1024*1024,remaining=lambda:128*B) as limited:
                work=[extra.sender.send(request(1,i*B)) for i in range(4)]
                await queues([extra],4);await extra.pack()
                assert len(extra.media)==4 and a.gate.native_capacity()==16
                with pytest.raises(ValueError):
                    independent.register(extra.sender)  # The other live owner has actual media raws.
                # The other account may independently use its own route.
                with media_transport_scope(b.client,remaining=lambda:128*B):
                    second=[other.sender.send(request(1,i*B)) for i in range(4)]
                    await queues([other],4);await other.pack()
                    assert a.gate._packed==b.gate._packed==4
                    assert a.gate._packed_bytes==b.gate._packed_bytes==4*B
                    b.clock.now+=.0625
                    for state,_ in tuple(other.media):await other.result(state)
                    await asyncio.gather(*second)
                assert limited.active and limited.rate()==1024*1024
                a.clock.now+=.0625
                for state,_ in tuple(extra.media):await extra.result(state)
                await asyncio.gather(*work)
                assert r1.limit==r2.limit==4 and r2.successes==0
            assert a.gate._reserved==b.gate._reserved==0
        finally:
            await a.close();await b.close()
    asyncio.run(run())


def test_true_native_repack_does_not_double_route_budget_or_certify_growth(monkeypatch):
    async def run():
        env=Supplied(Clock(monkeypatch));main,aux=env.add(),env.add()
        env.gate._sync_capacity();env.gate._window(1).limit=16
        pool=env.policy();pool.register(main.sender);route=pool.register(aux.sender)
        try:
            with media_transport_scope(env.client,remaining=lambda:128*B):
                work=[aux.sender.send(request(1,i*B)) for i in range(4)]
                await queues([aux],4);await aux.pack()
                state,_=aux.media[-1]  # This exact first pack saturated its cold lane.
                old_msg=state.msg_id
                original=state.future
                await aux.sender._handle_bad_notification(SimpleNamespace(obj=types.BadMsgNotification(old_msg,0,16),msg_id=old_msg))
                assert any(item.future is original for item in aux.sender._send_queue._deque)
                aux.active.pop(old_msg)
                await aux.pack()
                assert state.msg_id!=old_msg and state.future is original
                assert env.gate._packed==4 and env.gate._packed_bytes==4*B and len(aux.media)==4
                env.clock.now+=.0625
                for state,_ in tuple(aux.media):await aux.result(state)
                await asyncio.gather(*work)
                assert route.limit==4 and route.successes==3 and env.gate._reserved==0
        finally:
            await env.close()
    asyncio.run(run())


def test_old_saturated_real_replies_cannot_increase_a_newer_larger_window(monkeypatch):
    async def run():
        env=Supplied(Clock(monkeypatch));main,aux=env.add(),env.add()
        env.gate._sync_capacity();env.gate._window(1).limit=16
        pool=env.policy();pool.register(main.sender);route=pool.register(aux.sender)
        try:
            with media_transport_scope(env.client,remaining=lambda:128*B):
                work=[aux.sender.send(request(1,i*B)) for i in range(4)]
                await queues([aux],4);await aux.pack()
                first=tuple(aux.media)
                await aux.result(first[0][0]);await work[0]
                replacement=aux.sender.send(request(1,4*B))
                await queues([aux],1);await aux.pack()
                assert len(aux.media)==4
                successor=aux.media[-1][0]
                env.clock.now+=.0625
                await aux.result(first[-1][0]);await work[-1]
                assert route.limit==5
                await aux.result(successor);await replacement
                # Both replies were true at the old 4-block threshold.
                # There has never been a real 5-block pack yet.
                assert route.limit==5 and aux.peak==4
                for state,_ in tuple(aux.media):await aux.result(state)
                await asyncio.gather(*work)
                next_work=[aux.sender.send(request(2,i*B)) for i in range(5)]
                await queues([aux],5);await aux.pack()
                assert len(aux.media)==5
                env.clock.now+=.0625
                for state,_ in tuple(aux.media):await aux.result(state)
                await asyncio.gather(*next_work)
                assert route.limit==6 and aux.peak==5
        finally:
            await env.close()
    asyncio.run(run())


def test_idle_foreign_sender_never_admitted_by_pool_and_cdn_binding_is_factory_owned(monkeypatch):
    from telethon import TelegramClient
    async def run():
        first=Supplied(Clock(monkeypatch));second=Supplied(Clock(monkeypatch));child=Supplied(Clock(monkeypatch))
        a=first.add();b=second.add();c=child.add()
        # Distinct synthetic account and authorization, not user material.
        second.client._mb_entity_cache.set_self_user(2,False,None)
        b.sender.auth_key.key=bytes(reversed(range(256)))
        first.gate._sync_capacity();first.gate._window(1).limit=16
        second.gate._sync_capacity();second.gate._window(1).limit=16
        pool=first.policy();pool.register(a.sender)
        own=second.policy();own.register(b.sender)
        try:
            assert not b.sender._tgdl_native_media_futures
            with pytest.raises(ValueError):pool.register(b.sender)
            first.client._tgdl_observe_sender(b.sender)  # Cannot rebind an already-owned idle sender.
            with pytest.raises(ValueError):pool.register(b.sender)
            assert pool.choose(B) is a.sender and own.choose(B) is b.sender
            with pytest.raises(ValueError):pool.register(c.sender)
            async def supplied_child(*args,**kwargs):return child.client
            monkeypatch.setattr(TelegramClient,"_get_cdn_client",supplied_child)
            assert await first.client._get_cdn_client(SimpleNamespace(dc_id=1)) is child.client
            assert pool.register(c.sender).limit==4  # Actual existing parent-factory binding, not idleness.
            with media_transport_scope(second.client,remaining=lambda:64*B):
                good=b.sender.send(request(1));await queues([b],1);await b.pack()
                assert first.gate._packed==0 and second.gate._packed==1
                await b.result(b.media[0][0]);await good
                assert first.gate._packed==second.gate._packed==0
        finally:
            await first.close();await second.close();await child.close()
    asyncio.run(run())


def test_retired_dc_epoch_does_not_certify_old_primary_raws(monkeypatch):
    async def run():
        env=Supplied(Clock(monkeypatch));main,aux=env.add(),env.add()
        env.gate._sync_capacity();env.gate._window(1).limit=16
        pool=env.policy();primary=pool.register(main.sender,warm_primary=True);extra=pool.register(aux.sender)
        try:
            # Primary really packs six new blocks while the extra sender
            # has been idle. All six late results must settle after removal.
            env.clock.now+=60
            with media_transport_scope(env.client,remaining=lambda:128*B):
                old=[main.sender.send(request(1,i*B)) for i in range(6)]
                await queues([main],6);await main.pack()
                assert len(main.media)==6 and env.gate._packed==6
                before=pool.retire_epoch
                assert pool.idle(env.clock.now) is extra and pool.retire_epoch is not before
                await aux.sender.disconnect();assert pool.remove(extra)
                assert primary.successes==0
                env.clock.now+=.0625
                # A genuine old-network failure remains the same consumer
                # error and old account/DC fault, not new-pool debt.
                state,_=main.media[-1]
                await main.result(state,error=types.RpcError(503,"Timeout"))
                for state,_ in tuple(main.media):await main.result(state)
                results=await asyncio.gather(*old,return_exceptions=True)
                assert isinstance(results[-1],errors.TimeoutError)
                assert env.gate._windows[1].last_failure is not None
                assert env.gate._packed==env.gate._reserved==0 and pool.timeout_debt==0
                assert primary.successes==0 and not pool.can_expand(demand=True,blocked=False,now=pool.retry_after)
                env.clock.now=pool.retry_after
                fresh=[main.sender.send(request(2,i*B)) for i in range(6)]
                await queues([main],6);await main.pack()
                env.clock.now+=.0625
                for state,_ in tuple(main.media):await main.result(state)
                await asyncio.gather(*fresh)
                assert primary.successes==6 and pool.can_expand(demand=True,blocked=False,now=env.clock.now)
                # This tests the generalized policy only. A real provider
                # must also honor the original account governor's fault.
                assert env.gate._windows[1].last_failure is not None
                assert not pool.can_expand(demand=True,blocked=True,now=env.clock.now)
        finally:
            await env.close()
    asyncio.run(run())


def test_retirement_history_is_bounded_and_unrelated_real_load_is_not_removed(monkeypatch):
    async def run():
        env=Supplied(Clock(monkeypatch));main,aux=env.add(),env.add()
        pool=env.policy();pool.register(main.sender);extra=pool.register(aux.sender)
        try:
            # Establish the bounded historic count, then apply one real
            # supplied sender retirement at its maximum supported history.
            pool.retirements[1]=64
            pool.retire(extra,env.clock.now,reason="idle")
            assert extra.retiring and pool.retirements[1]==64
            assert pool.retry_after==env.clock.now+8*65
            assert not pool.remove(extra)
            await aux.sender.disconnect()
            assert pool.remove(extra) and main.sender.is_connected()
            assert pool._cohort_target()==3*65
        finally:
            await env.close()
    asyncio.run(run())


def test_observing_an_unowned_bare_real_sender_never_creates_route_provenance(monkeypatch):
    async def run():
        env=Supplied(Clock(monkeypatch));main=env.add()
        naked=MTProtoSender(None,loggers=env.client._log)
        bare=env.add(pipe=Pipe(env.client,naked,1))  # No simulated factory claim.
        pool=env.policy();pool.register(main.sender)
        try:
            assert not hasattr(naked,"_tgdl_native_route_owner")
            env.client._tgdl_observe_sender(naked)
            with pytest.raises(ValueError):pool.register(naked)
            # A conventional low-level native call still retains the
            # established library behavior, not a route ownership grant.
            with media_transport_scope(env.client):
                raw=asyncio.create_task(env.client._call(naked,request(1)))
                await queues([bare],1);await bare.pack()
                await bare.result(bare.media[0][0]);await raw
            assert not hasattr(naked,"_tgdl_native_route_owner")
            with pytest.raises(ValueError):pool.register(naked)
            assert pool.choose(B) is main.sender
        finally:
            await env.close()
    asyncio.run(run())


def test_done_raw_not_yet_settled_cannot_certify_current_real_saturation(monkeypatch):
    async def run():
        env=Supplied(Clock(monkeypatch));main,aux=env.add(),env.add()
        env.gate._sync_capacity();env.gate._window(1).limit=16
        pool=env.policy();pool.register(main.sender);route=pool.register(aux.sender)
        try:
            with media_transport_scope(env.client,remaining=lambda:128*B):
                first=[aux.sender.send(request(1,i*B)) for i in range(3)]
                await queues([aux],3);await aux.pack()
                assert len(aux.media)==3 and env.gate._packed==3
                fourth=aux.sender.send(request(1,3*B))
                await queues([aux],1)
                original,_=aux.media[0]
                # Wake the real next packer before the true response gets
                # its settlement callback. The old Future is already done
                # and the original pending state gone on this same turn.
                packing=asyncio.create_task(aux.pack())
                await aux.result(original)
                assert original.future.done() and original.future in env.gate._accepted
                assert env.gate._packed==3 and len(aux.media)==2
                await packing
                newest,_=aux.media[-1]
                evidence=env.gate._accepted[newest.future].route_evidence
                assert evidence.count_at_pack==3 and evidence.bytes_at_pack==3*B
                assert len(aux.media)==aux.peak==3
                env.clock.now+=.0625
                for state,_ in tuple(aux.media):await aux.result(state)
                await asyncio.gather(*first,fourth)
                assert route.limit==4 and env.gate._packed==0
                # Genuine saturation of the still-current four-request
                # actual lane remains capable of increasing the window.
                full=[aux.sender.send(request(2,i*B)) for i in range(4)]
                await queues([aux],4);await aux.pack()
                assert len(aux.media)==4
                env.clock.now+=.0625
                for state,_ in tuple(aux.media):await aux.result(state)
                await asyncio.gather(*full)
                assert route.limit==5 and env.gate._packed==env.gate._reserved==0
        finally:
            await env.close()
    asyncio.run(run())
