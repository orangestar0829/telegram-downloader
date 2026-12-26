"""Monitor download worker does not block the independent scan coroutine."""
import asyncio
import threading
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

from tgdl import downloader, gui
from tgdl.history import DownloadHistory, PendingMedia


class Message:
    def __init__(self, mid):
        self.id = mid
        self.date = datetime(2026, 11, 20, tzinfo=timezone.utc)


class Client:
    async def get_messages(self, entity, ids):
        return Message(ids)

    async def iter_messages(self, entity, **kwargs):
        ids = sorted(range(1, 5), reverse=not kwargs.get("reverse", False))
        filtered = [
            mid for mid in ids
            if mid > kwargs.get("min_id", 0)
            and mid < kwargs.get("max_id", 10**12)
        ]
        for mid in filtered[:kwargs.get("limit", len(filtered))]:
            yield Message(mid)


async def resolve(client, target):
    return SimpleNamespace(id=123 if target == "high" else 456, title=target)


def create_app(tmp_path, monkeypatch):
    db = tmp_path / "history.sqlite3"
    monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(db))
    monkeypatch.setattr(gui, "resolve_channel", resolve)
    monkeypatch.setattr(downloader, "DownloadHistory", lambda: DownloadHistory(db))
    monkeypatch.setattr(downloader, "resolve_channel", resolve)
    monkeypatch.setattr(downloader, "Message", Message)
    monkeypatch.setattr(downloader, "classify_message", lambda m: "photo")
    app = object.__new__(gui._App)
    app.client = Client()
    app.settings = SimpleNamespace(download_dir=tmp_path, temp_download_dir=tmp_path)
    app._download_future = None
    app._monitor_download_stop = threading.Event()
    app._monitor_worker_task = None
    app._monitor_active_transfers = 0
    app._monitored = [
        {"target": "high", "priority": 10, "enabled": True},
        {"target": "low", "priority": 0, "enabled": True},
    ]
    app._log_download = lambda text: None
    app._update_download_progress = lambda *args: None

    async def ensure():
        return None

    app._ensure_client = ensure
    return app, db


def test_single_slot_drains_higher_priority_before_lower_priority(tmp_path, monkeypatch):
    app, db = create_app(tmp_path, monkeypatch)
    history = DownloadHistory(db)
    history.enqueue_media([
        PendingMedia(123, mid, "high", "high", "photo", str(mid))
        for mid in range(11, 17)
    ] + [PendingMedia(456, 25, "low", "low", "photo", "25")])
    history.close()
    scheduled = []

    async def fake_download(client, message, folder, base, stats, *, history, peer_id, **kwargs):
        scheduled.append((peer_id, message.id))
        assert history.mark_claim_saved(
            kwargs["account_id"], peer_id, message.id, "photo", Path(base),
            token=kwargs["claim_token"],
        )
        kwargs["on_claim_committed"]()
        stats.saved += 1
        if len(scheduled) == 4:
            app._monitor_download_stop.set()
        return Path(base)

    monkeypatch.setattr(downloader, "_download_with_retry", fake_download)
    asyncio.run(asyncio.wait_for(app._monitor_download_worker(1, 0, 1), timeout=5))
    assert [peer for peer, _ in scheduled] == [123, 123, 123, 123]
    hist = DownloadHistory(db)
    assert hist.pending_count() == 3
    hist.close()


def test_monitor_fair_choice_prioritizes_unoccupied_channel():
    from tgdl.monitor import choose_monitor_download

    high = ({"target": "high", "priority": 10}, object())
    low = ({"target": "low", "priority": 0}, object())
    assert choose_monitor_download(
        [high, low], {"high": 1}, {"high": 400, "low": 0}
    ) is low
    assert choose_monitor_download(
        [high, low], {"high": 0, "low": 0}, {"high": 0, "low": 0}
    ) is high
    assert choose_monitor_download(
        [high, low], {"high": 1, "low": 1}, {"high": 400, "low": 2}
    ) is low


def test_monitor_fair_choice_borrows_idle_slot():
    from tgdl.monitor import choose_monitor_download

    high = ({"target": "high", "priority": 10}, object())
    assert choose_monitor_download(
        [high], {"high": 1}, {"high": 900}
    ) is high
    assert choose_monitor_download([], {}, {}) is None


def test_monitor_fair_choice_uses_elapsed_time_not_file_count():
    from tgdl.monitor import choose_monitor_download

    large = ({"target": "large", "priority": 10}, object())
    small = ({"target": "small", "priority": 0}, object())
    # With both channels free, the one that consumed less download time
    # wins even when it has lower numeric priority.
    assert choose_monitor_download(
        [large, small], {}, {"large": 3600, "small": 40}
    ) is small


def test_monitor_fair_choice_prevents_three_large_videos_from_monopolizing():
    from tgdl.monitor import choose_monitor_download

    high = ({"target": "high", "priority": 10}, object())
    low = ({"target": "low", "priority": 0}, object())
    third = ({"target": "third", "priority": -5}, object())
    pending = [high, low, third]
    slots = {}
    order = []
    for _ in range(3):
        picked = choose_monitor_download(pending, slots, {})
        order.append(picked[0]["target"])
        slots[order[-1]] = slots.get(order[-1], 0) + 1
    assert order == ["high", "low", "third"]


def test_monitor_worker_does_not_start_low_file_while_high_files_active(tmp_path, monkeypatch):
    app, db = create_app(tmp_path, monkeypatch)
    history = DownloadHistory(db)
    history.enqueue_media([
        PendingMedia(123, 101, "high", "high", "video", "101"),
        PendingMedia(123, 102, "high", "high", "video", "102"),
        PendingMedia(123, 103, "high", "high", "video", "103"),
        PendingMedia(456, 201, "low", "low", "photo", "201"),
    ])
    history.close()

    async def scenario():
        big_video_release = asyncio.Event()
        photo_finished = asyncio.Event()
        started = []
        async def fake_download(client, message, folder, base, stats, *, history, peer_id, **kwargs):
            started.append((peer_id, message.id))
            if peer_id == 123:
                await big_video_release.wait()
            else:
                photo_finished.set()
            assert history.mark_claim_saved(
                kwargs["account_id"], peer_id, message.id, "photo", Path(base),
                token=kwargs["claim_token"],
            )
            kwargs["on_claim_committed"]()
            return Path(base)

        monkeypatch.setattr(downloader, "_download_with_retry", fake_download)
        worker = asyncio.create_task(app._monitor_download_worker(3, 0, 1))
        try:
            for _ in range(40):
                if len([item for item in started if item[0] == 123]) == 3:
                    break
                await asyncio.sleep(0.025)
            assert len([item for item in started if item[0] == 123]) == 3
            await asyncio.sleep(0.5)
            assert not photo_finished.is_set()
            assert (456, 201) not in started
            big_video_release.set()
            await asyncio.wait_for(photo_finished.wait(), timeout=3)
            assert (456, 201) in started
        finally:
            app._monitor_download_stop.set()
            big_video_release.set()
            await asyncio.wait_for(worker, timeout=3)

    asyncio.run(scenario())


def test_monitor_worker_uses_live_file_concurrency_without_cancelling(tmp_path, monkeypatch):
    app, db = create_app(tmp_path, monkeypatch)
    app._monitor_live_concurrency = 2
    history = DownloadHistory(db)
    history.enqueue_media([
        PendingMedia(123, mid, "high", "high", "video", str(mid))
        for mid in range(301, 305)
    ])
    history.close()

    async def scenario():
        started = asyncio.Queue()
        gates = {mid: asyncio.Event() for mid in range(301, 305)}

        async def fake_download(client, message, folder, base, stats, *, history, peer_id, **kwargs):
            started.put_nowait(message.id)
            await gates[message.id].wait()
            assert history.mark_claim_saved(
                kwargs["account_id"], peer_id, message.id, "video", Path(base),
                token=kwargs["claim_token"],
            )
            kwargs["on_claim_committed"]()
            return Path(base)

        monkeypatch.setattr(downloader, "_download_with_retry", fake_download)
        worker = asyncio.create_task(app._monitor_download_worker(2, 0, 1))
        try:
            first = await asyncio.wait_for(started.get(), timeout=3)
            second = await asyncio.wait_for(started.get(), timeout=3)
            assert app._monitor_active_transfers == 2
            # Limit changes while existing downloads are running.
            app._monitor_live_concurrency = 1
            gates[first].set()
            await asyncio.sleep(0.55)
            assert started.empty(), "lower limit must not start another file while one is active"
            assert not gates[second].is_set(), "lowering limit must not cancel the other file"

            gates[second].set()
            third = await asyncio.wait_for(started.get(), timeout=3)
            assert app._monitor_active_transfers == 1
            # Raising from 1 to 2 should fill the newly available slot.
            app._monitor_live_concurrency = 2
            fourth = await asyncio.wait_for(started.get(), timeout=3)
            assert {first, second, third, fourth} == set(range(301, 305))
            assert app._monitor_active_transfers == 2
        finally:
            app._monitor_download_stop.set()
            for gate in gates.values():
                gate.set()
            await asyncio.wait_for(worker, timeout=3)
        completed = DownloadHistory(db)
        try:
            assert completed.pending_count() == 0
        finally:
            completed.close()

    asyncio.run(scenario())


def test_high_priority_scan_preempts_low_and_resumes_partial_transfer(tmp_path, monkeypatch, capsys):
    app, db = create_app(tmp_path, monkeypatch)
    # This test exercises preemption without an SSD staging reservation.
    app.settings.temp_download_dir = None
    app._monitor_live_concurrency = 1
    app._monitor_live_chunks = 1
    history = DownloadHistory(db)
    history.enqueue_media([PendingMedia(456, 501, "low", "low", "video", "501")])
    history.close()

    async def scenario():
        low_started = asyncio.Event()
        high_finished = asyncio.Event()
        low_finished = asyncio.Event()
        observations = []

        async def fake_download(client, message, folder, base, stats, *, history, peer_id, monitor_flow, **kwargs):
            if peer_id == 456:
                monitor_flow.pause.register()
                try:
                    observations.append("low_started")
                    low_started.set()
                    for step in range(12):
                        await monitor_flow.pause.checkpoint()
                        observations.append(f"low_part_{step}")
                        await asyncio.sleep(0.05)
                finally:
                    monitor_flow.pause.unregister()
                assert history.mark_claim_saved(
                    kwargs["account_id"], peer_id, message.id, "video", Path(base),
                    token=kwargs["claim_token"],
                )
                kwargs["on_claim_committed"]()
                low_finished.set()
            else:
                observations.append("high_started")
                assert history.mark_claim_saved(
                    kwargs["account_id"], peer_id, message.id, "photo", Path(base),
                    token=kwargs["claim_token"],
                )
                kwargs["on_claim_committed"]()
                high_finished.set()
            return Path(base)

        monkeypatch.setattr(downloader, "_download_with_retry", fake_download)
        worker = asyncio.create_task(app._monitor_download_worker(1, 0, 1))
        try:
            await asyncio.wait_for(low_started.wait(), 3)
            extra = DownloadHistory(db)
            extra.enqueue_media([PendingMedia(123, 601, "high", "high", "photo", "601")])
            extra.close()
            await asyncio.wait_for(high_finished.wait(), 4)
            assert not low_finished.is_set(), "high should finish before paused lower-priority media"
            assert "low_part_0" in observations
            await asyncio.wait_for(low_finished.wait(), 4)
            assert observations.index("high_started") < observations.index("low_part_11")
        finally:
            app._monitor_download_stop.set()
            await asyncio.wait_for(worker, 4)

    asyncio.run(scenario())
    log = capsys.readouterr().out
    assert "[调度] 高优先级任务优先｜已暂停 low 的1个下载任务" in log
    assert "[调度] low：恢复1个下载任务｜从原进度继续" in log
    assert "请求暂停低优先级" not in log


def test_media_settings_apply_atomically_and_persist(monkeypatch):
    app = object.__new__(gui._App)
    class Var:
        def __init__(self, value):
            self.value = value
        def get(self):
            return self.value

    app.media_concurrency_var = Var("2")
    app.media_retries_var = Var("2")
    app.chunk_concurrency_var = Var("1")
    app.media_speed_kib_var = Var("2048")
    app.monitor_auto_throttle_var = Var(False)
    app._monitor_active = True
    app._monitor_active_transfers = 2
    app._monitor_live_concurrency = 2
    app._monitor_live_chunks = 1
    app._monitor_live_speed_kib = 2048
    app._monitor_live_retries = 2
    app._applied_media_settings = (2, 2, 1, 2048)
    messages = []
    persisted = []
    warnings = []
    app._log = messages.append
    app.messagebox = SimpleNamespace(showwarning=lambda *args: warnings.append(args))
    monkeypatch.setattr(gui, "read_env_values", lambda: {"media_concurrency": "2", "phone": "saved", "chunk_concurrency": "1"})
    def persist(values, *, partial=False):
        assert partial
        persisted.append(dict(values))
    monkeypatch.setattr(gui, "update_env", persist)
    # Typing a multi-digit number does not affect running monitoring settings.
    for intermediate in ("", "3", "30", "309", "3096"):
        app.media_speed_kib_var.value = intermediate
        assert app._monitor_live_speed_kib == 2048
        assert app._media_options() == (2, 2, 1)
    assert persisted == []
    app.media_speed_kib_var.value = "3096"
    app.media_concurrency_var.value = "1"
    app._apply_media_settings()
    assert app._monitor_live_concurrency == 1
    assert app._monitor_live_speed_kib == 3096
    assert persisted[-1]["media_concurrency"] == "1"
    assert "phone" not in persisted[-1]  # Partial save leaves the existing phone untouched.
    assert "[下载设置] 已应用" in messages[-1]

    for invalid in ("", "0", "9", "x"):
        app.media_concurrency_var.value = invalid
        app._apply_media_settings()
    assert app._monitor_live_concurrency == 1
    assert len(persisted) == 1
    assert len(warnings) == 4
    app.media_concurrency_var.value = "3"
    app._apply_media_settings()
    assert app._monitor_live_concurrency == 3
    assert len(persisted) == 2

    app.chunk_concurrency_var.value = "3"
    app.media_speed_kib_var.value = "512"
    app.media_retries_var.value = "4"
    app._apply_media_settings()
    assert app._monitor_live_chunks == 1  # Legacy external backend value is not an editable native setting.
    assert app._monitor_live_retries == 4
    assert app._monitor_live_speed_kib == 512
    assert "chunk_concurrency" not in persisted[-1]
    assert persisted[-1]["media_speed_kib"] == "512"
    assert persisted[-1]["media_retries"] == "4"
    assert app._media_options() == (3, 4, 1)


def test_media_settings_save_failure_keeps_previous_values(monkeypatch):
    app = object.__new__(gui._App)
    class Var:
        def __init__(self, value): self.value = value
        def get(self): return self.value
    app.media_concurrency_var = Var("2")
    app.media_retries_var = Var("2")
    app.chunk_concurrency_var = Var("1")
    app.media_speed_kib_var = Var("512")
    app.monitor_auto_throttle_var = Var(True)
    app._applied_media_settings = (1, 1, 1, 0)
    app._monitor_live_concurrency = 1
    app._monitor_live_speed_kib = 0
    warnings = []
    app.messagebox = SimpleNamespace(showwarning=lambda *args: warnings.append(args))
    monkeypatch.setattr(gui, "read_env_values", lambda: {})
    def fail(_values, *, partial=False): raise OSError("disk unavailable")
    monkeypatch.setattr(gui, "update_env", fail)
    app._apply_media_settings()
    assert warnings and "保存失败" in warnings[-1][1]
    assert app._applied_media_settings == (1, 1, 1, 0)
    assert app._monitor_live_concurrency == 1
    assert app._monitor_live_speed_kib == 0
    assert not getattr(app, "_monitor_live_auto_throttle", False)


def test_high_priority_preempts_two_busy_low_downloads(tmp_path, monkeypatch, capsys):
    """Match GUI screenshot: two low videos busy when high scan queues media."""
    app, db = create_app(tmp_path, monkeypatch)
    # This test exercises preemption without an SSD staging reservation.
    app.settings.temp_download_dir = None
    app._monitor_live_concurrency = 2
    app._monitor_live_chunks = 1
    app._monitored = [
        {"target": "high", "priority": 99, "name": "priority channel", "enabled": True},
        {"target": "low", "priority": 0, "name": "stripchat", "enabled": True},
    ]
    history = DownloadHistory(db)
    history.enqueue_media([
        PendingMedia(456, mid, "low", "stripchat", "video", str(mid))
        for mid in (4092, 4093)
    ])
    history.close()

    async def scenario():
        low_starts = asyncio.Queue()
        high_done = asyncio.Event()
        low_done = asyncio.Event()
        low_released = asyncio.Event()
        observed = []

        async def fake_download(client, message, folder, base, stats, *,
                                history, peer_id, monitor_flow, **kwargs):
            if peer_id == 456:
                monitor_flow.pause.register()
                low_starts.put_nowait(message.id)
                observed.append(("low_started", message.id))
                try:
                    for i in range(60):
                        await monitor_flow.pause.checkpoint()
                        if low_released.is_set():
                            break
                        await asyncio.sleep(0.04)
                finally:
                    monitor_flow.pause.unregister()
                observed.append(("low_finished", message.id))
                low_done.set()
            else:
                observed.append(("high_started", message.id))
                high_done.set()
            assert history.mark_claim_saved(
                kwargs["account_id"], peer_id, message.id, "video", Path(base),
                token=kwargs["claim_token"],
            )
            kwargs["on_claim_committed"]()
            return Path(base)

        monkeypatch.setattr(downloader, "_download_with_retry", fake_download)
        worker = asyncio.create_task(app._monitor_download_worker(2, 0, 1))
        try:
            ids = {await asyncio.wait_for(low_starts.get(), 3) for _ in range(2)}
            assert ids == {4092, 4093}
            assert app._monitor_active_transfers == 2
            newer = DownloadHistory(db)
            newer.enqueue_media([
                PendingMedia(123, 6001, "high", "priority channel", "photo", "6001")
            ])
            newer.close()
            await asyncio.wait_for(high_done.wait(), 5)
            assert not low_done.is_set(), "high priority starts before low videos finish"
            low_released.set()
        finally:
            app._monitor_download_stop.set()
            low_released.set()
            await asyncio.wait_for(worker, 5)
        assert ("high_started", 6001) in observed

    asyncio.run(scenario())
    log = capsys.readouterr().out
    assert "[调度] priority channel：已插队开始下载" in log
    assert "[调度] 高优先级任务优先｜已暂停 stripchat" in log


def test_scan_completes_while_video_transfer_is_blocked(tmp_path, monkeypatch):
    app, db = create_app(tmp_path, monkeypatch)
    history = DownloadHistory(db)
    history.enqueue_media([PendingMedia(123, 99, "high", "high", "video", "99")])
    history.close()

    async def scenario():
        started = asyncio.Event()
        release = asyncio.Event()

        async def slow_download(client, message, folder, base, stats, *, history, peer_id, **kwargs):
            started.set()
            await release.wait()
            assert history.mark_claim_saved(
                kwargs["account_id"], peer_id, message.id, "video", Path(base),
                token=kwargs["claim_token"],
            )
            kwargs["on_claim_committed"]()
            return Path(base)

        monkeypatch.setattr(downloader, "_download_with_retry", slow_download)
        worker = asyncio.create_task(app._monitor_download_worker(1, 0, 1))
        try:
            await asyncio.wait_for(started.wait(), timeout=3)
            result = await asyncio.wait_for(
                downloader.scan_monitor_slice(
                    app.client, target="low", types={"photo"}, slice_size=2,
                ),
                timeout=2,
            )
            assert result.scanned_messages == 2
            assert result.more_pending
            assert not release.is_set()
        finally:
            app._monitor_download_stop.set()
            release.set()
            await asyncio.wait_for(worker, timeout=3)

    asyncio.run(scenario())


def test_graceful_monitor_stop_renews_active_claim_but_claims_no_new_file(tmp_path, monkeypatch):
    from tgdl import history as history_module

    app, db = create_app(tmp_path, monkeypatch)
    history = DownloadHistory(db)
    history.enqueue_media([
        PendingMedia(123, mid, "high", "high", "photo", str(mid))
        for mid in (1, 2)
    ])
    clock = SimpleNamespace(now=0)
    monkeypatch.setattr(gui, "time", SimpleNamespace(monotonic=lambda: clock.now))
    monkeypatch.setattr(history_module, "time", SimpleNamespace(time=lambda: 1000 + clock.now))
    started, renewed, finish = asyncio.Event(), asyncio.Event(), asyncio.Event()
    fetched = []

    async def fake_download(client, message, folder, base, stats, *, history, peer_id, **kwargs):
        fetched.append(message.id)
        started.set()
        await finish.wait()
        assert history.mark_claim_saved(
            kwargs["account_id"], peer_id, message.id, "photo", Path(base),
            token=kwargs["claim_token"],
        )
        kwargs["on_claim_committed"]()
        return Path(base)

    renew = DownloadHistory.renew_claim

    def record_renew(self, *args, **kwargs):
        result = renew(self, *args, **kwargs)
        renewed.set()
        return result

    monkeypatch.setattr(downloader, "_download_with_retry", fake_download)
    monkeypatch.setattr(DownloadHistory, "renew_claim", record_renew)

    async def scenario():
        worker = asyncio.create_task(app._monitor_download_worker(1, 0, 1))
        try:
            await asyncio.wait_for(started.wait(), 2)
            assert history.active_claims()[0][3] == 1600
            app._monitor_download_stop.set()
            clock.now = 31
            await asyncio.wait_for(renewed.wait(), 2)
            assert not worker.done()
            assert not history.try_claim("other", 123, 1, now=1601)
        finally:
            finish.set()
            await asyncio.wait_for(worker, 2)

    try:
        asyncio.run(scenario())
        assert fetched == [1]
        assert history.pending_count() == 1
        assert history.active_claims() == []
    finally:
        history.close()


def test_primary_old_queued_preview_is_retired_before_transfer(tmp_path, monkeypatch):
    from telethon.tl.types import MessageMediaWebPage, WebPageEmpty
    from tgdl import preview_policy
    monkeypatch.setattr(preview_policy, "_ENABLED", threading.Event())
    preview_policy.save(tmp_path, True)
    app, path = create_app(tmp_path, monkeypatch)
    h = DownloadHistory(path)
    h.enqueue_media([PendingMedia(123, 42, "high", "high", "photo", "42")])

    async def resolve_preview(entity, ids):
        msg = Message(ids)
        msg.media = MessageMediaWebPage(WebPageEmpty(77))
        return msg
    app.client.get_messages = resolve_preview

    async def forbidden(*args, **kwargs):
        raise AssertionError("filtered job must never reach native transfer or tdln")
    monkeypatch.setattr(downloader, "_download_with_retry", forbidden)
    async def run():
        task = asyncio.create_task(app._monitor_download_worker(1, 0, 1))
        try:
            async def drained():
                while h.pending_count():
                    await asyncio.sleep(.01)
            await asyncio.wait_for(drained(), timeout=4)
        finally:
            app._monitor_download_stop.set()
            await asyncio.wait_for(task, 4)
        assert not h.active_claims() and not h.contains(123, 42) and not h.monitor_file_hold(123, 42)

    try:
        asyncio.run(run())
    finally:
        h.close()
