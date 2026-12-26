"""Diagnostics are local read-only observations of the original media lifecycle."""
import asyncio
import re
from types import SimpleNamespace
from weakref import ReferenceType

from telethon.network.mtprotosender import MTProtoSender

import pytest

from tests.test_media_assist import PackedWire, config, endpoints, opened, warm
from tests.test_media_membership import client_and_wire
from tests.test_media_transport import eventually, request
from tests.test_parallel_native_cleanup import offline
from tgdl import media_observability, progress
from tgdl.client import DiagnosticTelegramClient
from tgdl.media_assist import _AuthorizedMediaSender
from tgdl.media_observability import (MediaTrace, lifecycle_suffix, lost_reply_suffix, media_counts,
                                     observe_live_terminal, permit_generation)
from tgdl.media_transport import REQUEST_BYTES as B, media_transport_scope
from tgdl.progress import NativeTailObservation, TransferProgress


def fields(text):
    return dict(pair.split("=", 1) for pair in text.split("｜media_diag ", 1)[1].split())


def test_actual_packer_counts_done_before_callback_and_never_packed():
    async def run():
        client, wire = client_and_wire()
        sender = wire.sender
        with media_transport_scope(client):
            tasks = [asyncio.create_task(client._call(sender, request(1, i * B))) for i in range(2)]
            await eventually(lambda: len(sender._tgdl_native_media_futures) == 2)
            await wire.pack()
            tasks.append(asyncio.create_task(client._call(sender, request(1, 2 * B))))
            await eventually(lambda: len(sender._tgdl_native_media_futures) == 3)
            state, _ = wire.media[0]
            await wire.result(state)
            assert state.future.done()  # Actual decoder; done callback has not run.
            assert media_counts(sender) == {
                "tracked_count": 3, "tracked_bytes": 3 * B,
                "raw_unsettled_count": 2, "raw_unsettled_bytes": 2 * B,
                "packed_tracked_count": 2, "packed_tracked_bytes": 2 * B,
                "packed_unsettled_count": 1, "packed_unsettled_bytes": B,
            }
            assert client._tgdl_transport._reserved == 3
            await wire.pack()
            for state, _ in list(wire.media):
                await wire.result(state)
            assert len(await asyncio.gather(*tasks)) == 3
            assert client._tgdl_transport._reserved == client._tgdl_transport._bytes == 0
            assert media_counts(sender) == dict.fromkeys(media_counts(sender), 0)
    asyncio.run(run())


def test_unknown_counts_and_terminal_info_do_not_retrieve_error_or_expose_address():
    async def run():
        ended = asyncio.get_running_loop().create_future()
        generation = asyncio.get_running_loop().create_future()
        sender = SimpleNamespace(_disconnected=ended, _connection=SimpleNamespace(_ip="192.0.2.9"),
                                 _user_connected=True, _send_loop_handle=generation, auth_key="private key-string")
        evidence = observe_live_terminal(sender)
        assert isinstance(evidence.future, ReferenceType) and isinstance(evidence.generation, ReferenceType)
        pool = SimpleNamespace(dc=4, trace=MediaTrace(), primary_trace=MediaTrace(), primary=sender,
                               routes=SimpleNamespace(routes={}, closed=False), diagnostic_terminal=evidence)
        owner = SimpleNamespace(members=[], _pools={4: pool})
        def terminal():
            return fields(lifecycle_suffix(owner, pool, event="pool_end", reason="observed"))["terminal"]
        try:
            assert terminal() == "unknown"  # The connected Future is still pending.
            ended.set_exception(OSError("private 192.0.2.9:443 key-string"))
            assert terminal() == "unknown"  # Even done does not prove cessation of a connected sender.
            sender._user_connected = False
            assert terminal() == "unknown"  # A close with a retained connection is not complete.
            sender._connection = None
            assert ended._log_traceback
            result = fields(lifecycle_suffix(owner, pool, event="pool_end", reason="observed"))
            assert result["terminal"] == "error" and result["terminal_class"] == "OSError"
            assert result["error_class"] == "unknown" and result["raw_unsettled_count"] == "unknown"
            assert ended._log_traceback  # No Future.exception() retrieved by our formatter.
            sender._send_loop_handle = asyncio.get_running_loop().create_future()
            assert terminal() == "unknown"  # Natural reconnect may retain exactly the same Future.
            sender._send_loop_handle = generation
            replacement = asyncio.get_running_loop().create_future()
            replacement.set_result(None)
            sender._disconnected = replacement
            assert terminal() == "unknown"  # Even a done replacement is not this generation's proof.
            sender._disconnected = ended
            result = lifecycle_suffix(owner, pool, event="close_error", reason="observed",
                                      error=RuntimeError("private key-string:192.0.2.9"))
            assert "error_class=RuntimeError" in result and "key-string" not in result and "192.0.2.9" not in result
            assert all(re.fullmatch("[0-9a-f]{32}", token) for token in (pool.trace.token, pool.primary_trace.token))
            assert pool.trace.token != pool.primary_trace.token != MediaTrace().token
            # A mismatching map cannot be given a partly invented count.
            sender._tgdl_native_media_futures = {ended: SimpleNamespace(raw=None)}
            assert all(value == "unknown" for value in media_counts(sender).values())
        finally:
            ended.exception()
    asyncio.run(run())


def test_real_native_unconnected_sender_terminal_observation_never_calls_lazy_property():
    async def run():
        client = offline(DiagnosticTelegramClient)
        sender = MTProtoSender(None, loggers=client._log)
        private = vars(sender)
        assert private["_MTProtoSender__disconnected"] is None
        pool = SimpleNamespace(dc=1, trace=MediaTrace(), primary_trace=MediaTrace(), primary=sender,
                               routes=SimpleNamespace(routes={}, closed=False))
        owner = SimpleNamespace(members=[], _pools={1: pool})
        assert observe_live_terminal(sender) is None
        assert fields(lifecycle_suffix(owner, pool, event="allocate", reason="observed"))["terminal"] == "unknown"
        assert private["_MTProtoSender__disconnected"] is None
        # An initial completed Future is not proof from a live generation.
        initial = asyncio.get_running_loop().create_future()
        initial.set_result(None)
        private["_MTProtoSender__disconnected"] = initial
        sender._user_connected = True
        sender._connection = object()
        sender._send_loop_handle = asyncio.get_running_loop().create_future()
        assert observe_live_terminal(sender) is None
        assert fields(lifecycle_suffix(owner, pool, event="connect_return", reason="observed"))["terminal"] == "unknown"
        assert private["_MTProtoSender__disconnected"] is initial
    asyncio.run(run())


def test_actual_allocation_trial_and_removal_correlate_without_adding_requests(monkeypatch, capsys):
    async def run():
        client = offline(DiagnosticTelegramClient)
        release = asyncio.Event()
        class HeldPrimary(PackedWire):
            def attach(self, sender, wire, *, aux):
                super().attach(sender, wire, aux=aux)
                # Mirror the pinned native connect's pending terminal state.
                # The same real native _disconnect will resolve this Future.
                vars(sender)["_MTProtoSender__disconnected"] = asyncio.get_running_loop().create_future()
            async def reply(self, sender, state, raw, aux):
                if not aux:
                    await release.wait()
                await super().reply(sender, state, raw, aux)
        wire = HeldPrimary(client, {1: b"x" * B}, config(endpoints()), rtt=.002)
        async def dial(sender, connection):
            return await wire.aux_connect(sender, connection)
        monkeypatch.setattr(_AuthorizedMediaSender, "connect", dial)
        await wire.config_reply()
        warm(client)
        manager = client._tgdl_media_assist
        try:
            with media_transport_scope(client, summary=True, remaining=lambda: 32 * 1024 * 1024):
                first = asyncio.create_task(client._call(client._sender, request(1)))
                await eventually(lambda: any(p.packed for p in client._sender._tgdl_native_media_futures.values()))
                permit, = client._sender._tgdl_native_media_futures.values()
                snapshot = fields(lost_reply_suffix(client._sender, [permit], blocked_orphans=False))
                assert snapshot["role"] == "original" and snapshot["dc"] == "1"
                assert snapshot["lost_count"] == "1" and snapshot["lost_scopes"] == "1"
                assert snapshot["packed_unsettled_count"] == "1" and snapshot["lost_request_bytes"] == str(B)
                assert snapshot["raw_permit_generation"] == snapshot["lost_permit_generation"] == "current"
                # A different sender (even the same loop) is not the pool's original.
                unbound = SimpleNamespace(_send_loop_handle=client._sender._send_loop_handle)
                unrelated = fields(lost_reply_suffix(unbound, [permit], blocked_orphans=False))
                assert unrelated["role"] == unrelated["pool_id"] == unrelated["sender_id"] == "unknown"
                release.set()
                assert (await first).bytes == b"x" * B
                await eventually(lambda: opened(manager))
                a, = manager.members
                assert (await client._call(client._sender, request(1))).bytes == b"x" * B
                assert a.ready and wire.aux_connects == 1
                manager._idle_retire(a)
                await eventually(lambda: not manager.members)
                assert a.sender in wire.closed_links and client._sender not in wire.closed_links
                assert wire.counts == {client._sender: 1, a.sender: 1}
                assert client._tgdl_transport._reserved == client._tgdl_transport._bytes == 0
        finally:
            release.set()
            await wire.close()
        return snapshot["pool_id"], snapshot["sender_id"]
    pool_id, original_wire = asyncio.run(run())
    lines = capsys.readouterr().out.splitlines()
    events = [fields(line) for line in lines if "｜media_diag event=" in line]
    extra = [e for e in events if e["role"] == "extra"]
    assert [e["event"] for e in extra] == [
        "allocate", "dial_begin", "connect_return", "first_reply", "ready",
        "retire", "close_begin", "close_return", "member_removed",
    ]
    assert {e["pool_id"] for e in extra} == {pool_id}
    extra_wire, = {e["sender_id"] for e in extra}
    assert extra_wire != original_wire
    assert [float(e["sender_observed_age_s"]) for e in extra] == sorted(float(e["sender_observed_age_s"]) for e in extra)
    assert extra[0]["tracked_count"] == "unknown"  # Allocation is not a physical socket.
    assert extra[4]["ready_members"] == "1" and extra[4]["active_routes"] == "2"
    assert extra[5]["reason"] == "idle" and extra[5]["active_routes"] == "1"
    assert extra[-1]["members"] == "0" and extra[-1]["routes"] == "1"
    assert extra[-1]["pool_registered"] == "yes"
    assert all(e["terminal"] == "unknown" for e in extra[:7])
    assert all(e["terminal"] == "error" and e["terminal_class"] == "ConnectionError" for e in extra[7:])
    assert not any("192.0.2." in line or "physical_closed" in line for line in lines)
    ended, = [e for e in events if e["event"] == "pool_end" and e["pool_id"] == pool_id]
    assert ended["pool_registered"] == "no" and ended["active_routes"] == "0"


def test_optional_diagnostic_failure_does_not_change_original_transport(monkeypatch, capsys):
    async def run():
        client = offline(DiagnosticTelegramClient)
        wire = PackedWire(client, {1: b"x" * B}, config(endpoints()), rtt=.002)
        async def dial(sender, connection):
            return await wire.aux_connect(sender, connection)
        monkeypatch.setattr(_AuthorizedMediaSender, "connect", dial)
        def unavailable(*args, **kwargs):
            raise ValueError("unavailable optional snapshot")
        monkeypatch.setattr(media_observability, "_fields", unavailable)
        await wire.config_reply()
        warm(client)
        manager = client._tgdl_media_assist
        try:
            with media_transport_scope(client, summary=True, remaining=lambda: 32 * 1024 * 1024):
                assert (await client._call(client._sender, request(1))).bytes == b"x" * B
                await eventually(lambda: opened(manager))
                assert (await client._call(client._sender, request(1))).bytes == b"x" * B
                a, = manager.members
                assert a.ready and wire.aux_connects == 1
                manager._idle_retire(a)
                await eventually(lambda: not manager.members)
                assert wire.counts == {client._sender: 1, a.sender: 1}
                assert client._tgdl_transport._reserved == client._tgdl_transport._bytes == 0
        finally:
            await wire.close()
    asyncio.run(run())
    assert "media_diag unknown" in capsys.readouterr().out


def test_tail_requires_real_crossing_and_resets_on_changed_progress():
    tail = NativeTailObservation(1000)
    tail.observe("准备文件", 0, 1000, 1)
    tail.observe("下载中", 970, 1000, 2)
    assert "tail97_scope_exit_s=unknown" in tail.suffix(4)  # First sample already in tail.
    tail.observe("下载中", 960, 1000, 5)
    tail.observe("下载中", 980, 1000, 6)
    assert "tail97_scope_exit_s=unknown" in tail.suffix(8)
    assert "tail97_resets=1 tail97_last_reset=progress_regressed" in tail.suffix(8)

    # A completely new file attempt can observe a genuine crossing.
    tail = NativeTailObservation(1000)
    tail.observe("下载中", 960, 1000, 1)
    tail.observe("下载中", 970, 1000, 2)
    tail.observe("下载中", 970, 1000, 5)
    assert "tail97_scope_exit_s=6.000" in tail.suffix(8)
    tail.observe("下载中", 980, 1001, 9)
    tail.observe("下载中", 960, 1000, 10)
    tail.observe("下载中", 980, 1000, 11)
    assert "tail97_scope_exit_s=unknown" in tail.suffix(12)
    assert "tail97_last_reset=invalid_or_changed_total" in tail.suffix(12)
    tail.observe("下载中", 900, 1000, 13)
    tail.observe("下载中", 970, 1000, 14)
    assert "tail97_scope_exit_s=unknown" in tail.suffix(15)
    assert "tail97_resets=2 tail97_last_reset=progress_regressed" in tail.suffix(15)


@pytest.mark.parametrize("reason", ["stream_restart", "chunk_fallback"])
def test_tail_restart_after_long_first_tail_never_restarts_estimate(reason):
    tracker = TransferProgress("id", "display", None)
    tail = tracker.native_tail = NativeTailObservation(1000)
    tail.observe("下载中", 960, 1000, 1)
    tail.observe("下载中", 980, 1000, 2)
    tracker.reset_native_tail(reason)
    tail.observe("下载中", 960, 1000, 600)
    tail.observe("下载中", 980, 1000, 601)
    output = tail.suffix(603)
    assert "tail97_scope_exit_s=unknown tail97_cross_done=unknown" in output
    assert f"tail97_resets=1 tail97_last_reset={reason}" in output


def test_tail_observes_unthrottled_samples_but_does_not_change_ui(monkeypatch):
    def run(with_tail):
        now = [10.0]
        monkeypatch.setattr(progress, "time", SimpleNamespace(monotonic=lambda: now[0]))
        events = []
        tracker = TransferProgress("id", "display", lambda *args: events.append(args))
        if with_tail:
            tracker.native_tail = NativeTailObservation(1000)
        tracker.emit("准备文件", done=0, total=1000, force=True)
        tracker.emit("下载中", done=960)
        now[0] = 10.1
        tracker.emit("下载中", done=970)  # Falls inside UI refresh throttle.
        now[0] = 10.2
        tracker.emit("下载中", done=990)
        now[0] = 11.0
        result = tracker.native_tail.suffix(now[0]) if with_tail else None
        tracker.emit("正在保存", done=1000, force=True)
        tracker.emit("完成", force=True)
        return events, result
    ordinary, _ = run(False)
    observed, result = run(True)
    assert observed == ordinary and not any(event[2] == 970 for event in observed)
    assert "tail97_scope_exit_s=0.900" in result and "tail97_cross_done=970" in result
    assert "tail97_resets=0" in result



def test_generation_labels_are_read_only_and_never_assume_old_raw_is_current():
    loop, previous = object(), object()
    sender = SimpleNamespace(_send_loop_handle=loop)
    old, new = SimpleNamespace(transport=previous), SimpleNamespace(transport=loop)
    assert permit_generation(sender, [old]) == "previous"
    assert permit_generation(sender, [old, new]) == "mixed"
    assert permit_generation(sender, [new]) == "current"
    assert permit_generation(sender, [new, SimpleNamespace(transport=None)]) == "unknown"
    assert permit_generation(sender, []) == "none"


def test_diagnostic_error_never_breaks_tail_progress_or_ui(monkeypatch):
    tracker = TransferProgress("id", "display", None)
    tail = tracker.native_tail = NativeTailObservation(1000)
    tracker.emit("下载中", done=900, total=1000)
    tracker.emit("下载中", done=970)
    assert tail.crossed_done == 970
    def fail(*args, **kwargs):
        raise RuntimeError("optional observer failed")
    monkeypatch.setattr(tail, "observe", fail)
    tracker.emit("下载中", done=980)
    assert tracker.done == 980 and "tail97_scope_exit_s=unknown" in tail.suffix(100)
    monkeypatch.setattr(tail, "reset", fail)
    tracker.reset_native_tail("stream_restart")
    assert tail.unavailable



@pytest.mark.parametrize("error,kind", [(RuntimeError("same object"), "exception"),
                                        (asyncio.CancelledError(), "cancelled")])
def test_tail_exit_label_preserves_original_exception_and_scope_exit(error, kind, capsys):
    # This is a context-manager-only test of its observational exit label.
    # Actual request accounting and normal transfer/hash use the real Packer tests.
    owner = object()
    tail = NativeTailObservation(1000)
    with pytest.raises(type(error)) as reported:
        with media_transport_scope(owner, summary=True, native_tail=tail) as scope:
            scope.requests = 1
            raise error
    assert reported.value is error and not scope.active
    output = capsys.readouterr().out
    assert f"tail97_scope_exit_kind={kind}" in output and "tail97_scope_exit_s=unknown" in output
