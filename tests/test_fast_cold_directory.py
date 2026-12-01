"""First-time folder setup may not keep a canceled fast-path process alive."""

import subprocess
import sys
from pathlib import Path


def test_cancel_during_first_realtime_folder_binding_exits_process(tmp_path):
    script = r"""
import asyncio
import threading
import time
import sys
from pathlib import Path
from contextlib import closing
from types import SimpleNamespace

from tgdl import downloader
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.monitor_flow import MonitorFlow, MonitorPause, SharedSpeedLimiter
from tgdl.realtime_runtime import FreshPush, transfer_push
from tgdl.slots import SlotCoordinator, make_plan
from tests.test_realtime_lifecycle import PEER, TARGET, GROUP, post, OfflineTelegram
from tests.test_realtime_release_regressions import row

root = Path(sys.argv[1])
actual_folder = downloader.peer_download_folder
entered, blocked = threading.Event(), threading.Event()


def inject(*args, **kwargs):
    if kwargs.get("create", True):
        entered.set()
        blocked.wait()
    return actual_folder(*args, **kwargs)


downloader.peer_download_folder = inject


async def main():
    channel = row()
    slots = SlotCoordinator()
    slots.configure(make_plan([("a", 1, [channel])]))
    job = PendingMedia(PEER, 99, TARGET, "test", "photo", "img")
    queued = asyncio.Event()
    queued.set()
    push = FreshPush(channel, job, post(99), GROUP, 0, time.monotonic(), queued)
    path = root / "db"
    with closing(DownloadHistory(path)) as history:
        history.start_realtime("a", PEER, "epoch", 98)
        history.commit_realtime("a", PEER, "epoch", 99, [job])
        task = asyncio.create_task(transfer_push(
            push, ready=SimpleNamespace(valid=lambda _: True), slots=slots,
            client=OfflineTelegram({}), account="a", path=path, root=root / "media",
            flow=MonitorFlow(MonitorPause(), SharedSpeedLimiter(), lambda: 1),
            on_saved=print, on_progress=lambda *_: None, log=print,
        ))
        assert await asyncio.to_thread(entered.wait, 4)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        assert not history.contains(PEER, 99)
        assert history.publication_intent(PEER, 99) is None

asyncio.run(main())
print("exited", flush=True)
"""
    result = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path)],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True,
        text=True,
        timeout=15,
        check=True,
    )
    assert "exited" in result.stdout
