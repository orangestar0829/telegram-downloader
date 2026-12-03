"""When cancellation drains an active publish, report only its durable result."""
import asyncio
from contextlib import closing, contextmanager
import threading
import time
from types import SimpleNamespace

import pytest

from tgdl import downloader
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.monitor_flow import MonitorFlow, MonitorPause, SharedSpeedLimiter
from tgdl.realtime_runtime import FreshPush, transfer_push
from tgdl.slots import SlotCoordinator, make_plan
from tests.test_async_media_staging import wait
from tests.test_download_integrity import BASE, COMPLETE, PEER, Client, message
from tests.test_realtime_lifecycle import GROUP, TARGET, OfflineTelegram, payload, post
from tests.test_realtime_release_regressions import row


@pytest.mark.parametrize("lane", ["manual", "scheduled", "push"])
@pytest.mark.parametrize("write_succeeds", [True, False], ids=["committed", "collision"])
def test_cancel_during_active_publish_reports_only_durable_completion(
    tmp_path, monkeypatch, lane, write_succeeds,
):
    enter, release = threading.Event(), threading.Event()
    publish = downloader._publish_noclobber

    def slow_link(source, target):
        enter.set()
        assert release.wait(5)
        if not write_succeeds:
            raise FileExistsError(target)
        return publish(source, target)

    monkeypatch.setattr(downloader, "_publish_noclobber", slow_link)
    media = tmp_path / "media"
    media.mkdir()
    path = tmp_path / "ledger"
    successes, progress = [], []

    async def run():
        with closing(DownloadHistory(path)) as history:
            stats = downloader.DownloadStats()
            if lane != "push":
                msg = message()
                peer, mid, output, content = PEER, msg.id, f"{BASE}.mp4", COMPLETE
                extra = {}
                if lane == "scheduled":
                    job = PendingMedia(peer, mid, "@a", "a", "video", BASE)
                    history.enqueue_media([job])
                    claim = history.try_claim("a", peer, mid)
                    assert claim
                    extra = dict(account_id="a", claim_token=claim)
                task = asyncio.create_task(downloader._download_with_retry(
                    Client(), msg, media, BASE, stats, skip_existing=False, retries=0,
                    history=history, peer_id=peer, on_saved=successes.append,
                    on_progress=lambda *args: progress.append(args[-1]), **extra,
                ))
            else:
                peer, mid, output, content = GROUP.id, 99, "img.jpg", payload(99)
                channel = row(peer)
                slots = SlotCoordinator()
                slots.configure(make_plan([("a", 1, [channel])]))
                job = PendingMedia(peer, mid, TARGET, GROUP.title, "photo", "img")
                durable = asyncio.Event()
                durable.set()
                history.start_realtime("a", peer, "epoch", mid - 1)
                history.commit_realtime("a", peer, "epoch", mid, [job])
                push = FreshPush(channel, job, post(mid), GROUP, 0, time.monotonic(), durable)
                task = asyncio.create_task(transfer_push(
                    push, ready=SimpleNamespace(valid=lambda _: True), slots=slots,
                    client=OfflineTelegram({}), account="a", path=path, root=media,
                    flow=MonitorFlow(MonitorPause(), SharedSpeedLimiter(), lambda: 1),
                    on_saved=successes.append, on_progress=lambda *args: progress.append(args[-1]),
                    log=lambda _: None,
                ))
            try:
                await wait(enter)
                assert not history.contains(peer, mid)
                task.cancel()
                await asyncio.sleep(0)
                assert not task.done(), "already-issued OS write must drain"
            finally:
                release.set()
                outcome, = await asyncio.gather(task, return_exceptions=True)
            assert isinstance(outcome, asyncio.CancelledError)
            assert history.contains(peer, mid) == write_succeeds
            if lane != "push":
                assert stats.saved == int(write_succeeds)
            made = list(media.rglob(output))
            if write_succeeds:
                assert [item.read_bytes() for item in made] == [content]
                assert len(successes) == 1 and "[下载完成]" in successes[0]
                assert progress[-1] == "完成" and "已取消" not in progress
                if lane == "push":
                    assert "[实时下载]" in successes[0]
            else:
                assert made == [] and successes == [] and progress[-1] == "已取消"

    asyncio.run(run())


@pytest.mark.parametrize("adopt_existing", [False, True], ids=["publish", "adopt"])
def test_inactive_publication_marker_probe_does_not_block_other_claim(
    tmp_path, monkeypatch, adopt_existing,
):
    from tgdl.realtime_runtime import publish_staged

    enter, release = threading.Event(), threading.Event()
    observed = []
    original = DownloadHistory.publication_active
    abandoned = "a" * 32

    def stall(history, intent, **kwargs):
        if intent and intent[0] == abandoned:
            observed.append(kwargs.get("reap", True))
            enter.set()
            assert release.wait(5), "marker check blocked the download loop"
        return original(history, intent, **kwargs)

    monkeypatch.setattr(DownloadHistory, "publication_active", stall)
    path = tmp_path / "ledger"
    cache = tmp_path / "cache"
    cache.write_bytes(COMPLETE)
    msg = message()
    job = PendingMedia(PEER, msg.id, "@a", "a", "photo", "a")
    if adopt_existing:
        (tmp_path / "a.mp4").write_bytes(COMPLETE)
    other = PendingMedia(22, 2, "@b", "b", "photo", "b")

    async def run():
        with closing(DownloadHistory(path)) as history:
            history.enqueue_media([job, other])
            a = history.try_claim("a", job.peer_id, job.message_id)
            b = history.try_claim("b", other.peer_id, other.message_id)
            assert a and b
            phase, _ = history.finish_realtime_publication_step(
                job, "a", None, "photos", abandoned, cache,
                history.publication_source_identity(cache, len(COMPLETE)), (None, None),
                pending_path=None, candidate=tmp_path / "stale.jpg", recovered=None, existing=None,
                publish=downloader._publish_noclobber, claim_token=a,
            )
            assert phase == "prepared"

            async def save(j, owner, token):
                return await publish_staged(
                    history, j, owner, "photos", cache, len(COMPLETE), tmp_path, ".jpg",
                    current=lambda: True, claim_token=token,
                )

            stats, client = downloader.DownloadStats(), Client()
            first = asyncio.create_task(
                downloader._download_one(
                    client, msg, tmp_path, "a", skip_existing=True,
                    stats=stats, history=history, peer_id=PEER, account_id="a", claim_token=a,
                ) if adopt_existing else save(job, "a", a)
            )
            try:
                await wait(enter)
                result = await asyncio.wait_for(save(other, "b", b), 2)
                assert result == (tmp_path / "b.jpg", True)
                assert not first.done() and not history.contains(job.peer_id, job.message_id)
            finally:
                release.set()
                state, = await asyncio.gather(first, return_exceptions=True)
            if adopt_existing:
                assert state is None and client.calls == 0 and stats.skipped == 1
            else:
                assert state == (tmp_path / "a.jpg", True)
            assert history.contains(job.peer_id, job.message_id)
            assert observed == [False], "the loop must use the exact read-only inactive snapshot only once"

    asyncio.run(run())


@pytest.mark.parametrize("transfer", ["success", "error", "cancel"])
def test_stage_cleanup_error_does_not_change_transfer_outcome(tmp_path, monkeypatch, capsys, transfer):
    actual_owner = downloader.own_temporary

    @contextmanager
    def denied_cleanup(directory, **kwargs):
        with actual_owner(directory, **kwargs):
            yield
            raise PermissionError("cleanup error sentinel")

    monkeypatch.setattr(downloader, "own_temporary", denied_cleanup)
    log, stats = [], downloader.DownloadStats()

    async def run():
        transport_started = asyncio.Event()

        class Fake(Client):
            async def download_media(self, *args, **kwargs):
                if transfer == "success":
                    return await super().download_media(*args, **kwargs)
                if transfer == "error":
                    raise OSError("transfer error sentinel")
                transport_started.set()
                await asyncio.Event().wait()

        client = Fake()
        task = asyncio.create_task(downloader._download_with_retry(
            client, message(), tmp_path, BASE, stats, skip_existing=False,
            retries=1 if transfer == "success" else 0, on_saved=log.append,
        ))
        if transfer == "cancel":
            await asyncio.wait_for(transport_started.wait(), 2)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            result = await task
            if transfer == "success":
                assert client.calls == 1 and result == tmp_path / f"{BASE}.mp4"
            else:
                assert result is None

    asyncio.run(run())
    assert stats.failed == int(transfer == "error")
    assert stats.saved == len(log) == len(list(tmp_path.glob("*.mp4"))) == int(transfer == "success")
    output = capsys.readouterr().out
    assert "cleanup error sentinel" in output
    if transfer == "error":
        assert "transfer error sentinel" in output
