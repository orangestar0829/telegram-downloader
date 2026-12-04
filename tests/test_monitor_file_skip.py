from tgdl.history import DownloadHistory, PendingMedia


def test_manual_file_skip_fences_both_accounts_and_survives_restart(tmp_path):
    path = tmp_path / "history.sqlite3"
    h = DownloadHistory(path)
    selected = PendingMedia(4, 469214, "4", "BJ", "video", "file")
    neighbor = PendingMedia(4, 469213, "4", "BJ", "video", "next")
    h.enqueue_media([selected, neighbor])
    key = selected.peer_id, selected.message_id
    token = h.try_claim("default", *key)
    assert token
    assert h.skip_monitor_file(*key) == "skipped"
    assert not h.owns_claim("default", *key, token=token)
    h.close()

    h = DownloadHistory(path)
    assert not h.contains(*key)
    assert h.pending_for_peer(4, account_id="default") == [neighbor]
    assert h.pending_for_target("4", account_id="other") == [neighbor]
    assert h.try_claim("other", *key) is None
    assert h.realtime_push_status(path, "other", *key) == (False, None)
    assert h.stopped_media_downloads() == [selected]
    assert h.retry_stopped_media(*key)
    assert h.try_claim("other", *key)
    h.close()


def test_exhaustion_rounds_are_account_specific_and_durable(tmp_path):
    path = tmp_path / "history.sqlite3"
    h = DownloadHistory(path)
    job = PendingMedia(4, 469214, "4", "BJ", "video", "file")
    h.enqueue_media([job])
    key = job.peer_id, job.message_id
    for now, delay in [(100, 300), (401, 1800), (2202, None)]:
        token = h.try_claim("default", *key, now=now)
        assert token
        assert h.finish_media_exhaustion("default", *key, token=token, now=now).delay_seconds == delay
        assert h.finish_media_exhaustion("default", *key, token=token, now=now) is None
        assert h.try_claim("default", *key, now=now+1) is None
        h.close()
        h = DownloadHistory(path)
    assert h.stopped_media_downloads() == [job]
    alt = h.try_claim("other", *key, now=3000)
    assert alt
    assert h.mark_claim_saved("other", *key, "video", tmp_path / "done.mp4", token=alt, now=3000)
    assert not h.stopped_media_downloads()
    assert h.contains(*key)
    h.close()


def test_cancel_skipped_file_does_not_cancel_neighbor():
    import asyncio
    from tgdl.slots import SlotCoordinator

    async def run():
        slots = SlotCoordinator()
        one = asyncio.create_task(asyncio.sleep(30))
        two = asyncio.create_task(asyncio.sleep(30))
        neighbor = asyncio.create_task(asyncio.sleep(30))
        slots.track_monitor_task((4, 469214), one)
        slots.track_monitor_task((4, 469214), two)
        slots.track_monitor_task((4, 469213), neighbor)
        await asyncio.to_thread(slots.cancel_monitor_file, (4, 469214))
        await asyncio.gather(one, two, return_exceptions=True)
        assert one.cancelled() and two.cancelled()
        assert not neighbor.done()
        neighbor.cancel()
        await asyncio.gather(neighbor, return_exceptions=True)

    asyncio.run(run())


def test_skip_respects_inflight_publication_intent(tmp_path):
    h = DownloadHistory(tmp_path / "history.sqlite3")
    job = PendingMedia(4, 469214, "4", "BJ", "video", "file")
    h.enqueue_media([job])
    key = job.peer_id, job.message_id
    token = h.try_claim("default", *key)
    dest = tmp_path / "saved.mp4"
    args = job, "default", None, "video", "pub", tmp_path / "stage.mp4", "identity"
    phase, _ = h.finish_realtime_publication_step(
        *args, (None, None), pending_path=None, candidate=dest, recovered=None,
        existing=None, publish=lambda *_: None, claim_token=token,
    )
    assert phase == "prepared"
    assert h.skip_monitor_file(*key) == "publishing"
    assert h.owns_claim("default", *key, token=token)
    assert not h.stopped_media_downloads()
    h.close()


def test_manual_retry_does_not_erase_server_wait(tmp_path):
    h = DownloadHistory(tmp_path / "history.sqlite3")
    job = PendingMedia(4, 469214, "4", "BJ", "video", "file")
    h.enqueue_media([job])
    key = job.peer_id, job.message_id
    token = h.try_claim("default", *key, now=100)
    assert h.finish_media_exhaustion("default", *key, token=token, server_wait=1200, now=101)
    assert h.skip_monitor_file(*key) == "skipped"
    assert h.retry_stopped_media(*key, now=110)
    assert h.try_claim("default", *key, now=1250) is None
    assert h.try_claim("default", *key, now=1302)
    h.close()


def test_speculative_push_exhaustion_counts_only_a_new_round(tmp_path, monkeypatch):
    from tgdl import history as module

    now = [101]
    monkeypatch.setattr(module.time, "time", lambda: now[0])
    path = tmp_path / "history.sqlite3"
    h = DownloadHistory(path)
    job = PendingMedia(4, 469214, "4", "BJ", "video", "file")
    key = job.peer_id, job.message_id
    h.start_realtime("default", 4, "epoch", 469213)
    h.commit_realtime("default", 4, "epoch", 469214, [job])
    assert h.record_push_exhaustion("default", *key, epoch="epoch", started=100).rounds == 1
    assert h.record_push_exhaustion("default", *key, epoch="epoch", started=100) is None
    assert h.realtime_push_status(path, "default", *key) == (False, None)
    assert h.realtime_push_status(path, "other", *key) == (True, None)
    now[0] = 402
    assert h.record_push_exhaustion("default", *key, epoch="epoch", started=402).rounds == 2
    assert h.skip_monitor_file(*key) == "skipped"
    assert h.record_push_exhaustion("default", *key, epoch="epoch", started=402) is None
    assert h.retry_stopped_media(*key)
    assert h.realtime_push_status(path, "default", *key) == (True, None)
    h.close()
