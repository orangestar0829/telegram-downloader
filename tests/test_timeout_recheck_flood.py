"""A metadata flood must not erase a real media timeout (offline workers/SQLite).

Promoted from .review-pr4/test_timeout_recheck_flood.py. Unlike that audit
reproduction, these assertions require the *correct* bounded retry behavior.
"""
import asyncio
import time
from contextlib import closing
from types import SimpleNamespace

import pytest
from telethon.errors import FloodPremiumWaitError, FloodWaitError

from tests.stage_progress import Stage
from tests.test_throttle_workers import ORDINARY_JOB, setup_workers
from tgdl import downloader, history as history_module
from tgdl.history import DownloadHistory
from tgdl.media_idle import MediaIdleTimeout
from tgdl.slots import SlotCoordinator


@pytest.mark.parametrize("account_id", ["default", "secondary"])
@pytest.mark.parametrize("flood,server_wait", [
    pytest.param(FloodWaitError, 120, id="flood-short"),
    pytest.param(FloodPremiumWaitError, 120, id="premium-short"),
    pytest.param(FloodWaitError, 100000, id="flood-longer-than-backoff"),
    pytest.param(FloodPremiumWaitError, 100000, id="premium-longer-than-backoff"),
    pytest.param(None, 0, id="clean-recheck-control"),
])
def test_timeout_round_survives_recheck_and_honors_both_waits(
    tmp_path, monkeypatch, account_id, flood, server_wait,
):
    _, owner, db, _, launch, stop, _ = setup_workers(account_id, tmp_path, monkeypatch)
    clock = SimpleNamespace(now=100000.0)
    monkeypatch.setattr(history_module, "time", SimpleNamespace(time=lambda: clock.now))
    read = owner.client.get_messages
    reads = attempts = 0
    progress = None

    async def get_messages(entity, ids):
        nonlocal reads
        reads += 1
        if reads % 2 == 0:
            stop()  # Drain this generation after the actual metadata recheck.
            if flood is not None:
                error = flood(request=None, capture=server_wait)
                progress.rechecked.reached()
                raise error
            result = await read(entity, ids)
            progress.rechecked.reached()
            return result
        result = await read(entity, ids)
        progress.read.reached()
        return result

    async def timeout(*_args, **_kwargs):
        nonlocal attempts
        attempts += 1
        progress.attempted.reached()
        raise MediaIdleTimeout("offline: media fetch reached its idle deadline")

    monkeypatch.setattr(owner.client, "get_messages", get_messages)
    # Keep the real retry wrapper, recheck, worker finalizer and SQLite ledger.
    monkeypatch.setattr(downloader, "_download_one", timeout)

    try_claim = DownloadHistory.try_claim
    finish_retry = DownloadHistory.finish_media_timeout
    release_slot = SlotCoordinator.release
    loop_name = "_monitor_download_worker" if account_id == "default" else "_download_loop"
    download_loop = getattr(type(owner), loop_name)

    def tracked_claim(history, account, peer, mid, *args, **kwargs):
        token = try_claim(history, account, peer, mid, *args, **kwargs)
        if (progress is not None and history.path == db and account == account_id
                and (peer, mid) == (100, 1) and token is not None):
            assert progress.token is None
            progress.token = token
            progress.claimed.reached()
        return token

    def tracked_retry(history, account, peer, mid, *args, **kwargs):
        retry = finish_retry(history, account, peer, mid, *args, **kwargs)
        if (progress is not None and history.path == db and account == account_id and
                (peer, mid) == (100, 1) and progress.token is not None
                and kwargs.get("token") == progress.token and retry is not None):
            assert retry.rounds == progress.round_number
            progress.committed.reached()
        return retry

    def released(slots, token):
        with slots._lock:
            permit = slots._active.get(token)
        result = release_slot(slots, token)
        if (slots is owner._slots and progress is not None and permit is not None
                and permit.account == account_id and permit.key == (100, 1)):
            with slots._lock:
                assert token not in slots._active
            progress.released.reached()
        return result

    async def observed_loop(actual, *args, **kwargs):
        result = await download_loop(actual, *args, **kwargs)
        if actual is owner and progress is not None:
            progress.returned.reached()
        return result

    monkeypatch.setattr(DownloadHistory, "try_claim", tracked_claim)
    monkeypatch.setattr(DownloadHistory, "finish_media_timeout", tracked_retry)
    monkeypatch.setattr(SlotCoordinator, "release", released)
    monkeypatch.setattr(type(owner), loop_name, observed_loop)

    with closing(DownloadHistory(db)) as ledger:
        ledger.enqueue_media([ORDINARY_JOB])

        async def scenario():
            nonlocal progress
            for round_number, timeout_wait in enumerate((3600, 21600, 86400, None), 1):
                assert ledger.pending_for_peer(100, account_id=account_id) == [ORDINARY_JOB]
                progress = SimpleNamespace(
                    round_number=round_number, token=None,
                    **{name: Stage(f"round {round_number}: {name}", seconds=3)
                       for name in ("claimed", "read", "attempted", "rechecked", "committed",
                                    "released", "returned")},
                )
                launched_at = time.monotonic()
                worker = launch()
                try:
                    when = launched_at
                    # The initial lookup and the metadata recheck are distinct
                    # RPC boundaries. Neither gets more than the original
                    # three-second watchdog, nor does the actual lease/slot/DB
                    # cleanup following them.
                    for name in ("claimed", "read", "attempted", "rechecked", "committed",
                                 "released", "returned"):
                        when = await getattr(progress, name).after(when)
                    await worker
                finally:
                    if not worker.done():
                        worker.cancel()
                    await asyncio.gather(worker, return_exceptions=True)
                    progress = None
                assert owner._slots.base_in_use(account_id) == 0
                assert not ledger.active_claims()
                assert attempts == round_number and reads == round_number * 2
                rows = ledger._connection.execute(
                    "SELECT rounds,retry_after FROM media_timeout_retry"
                ).fetchall()
                assert len(rows) == 1, "the observed timeout must be recorded even if recheck floods"
                assert rows[0][0] == round_number
                assert not ledger.pending_for_peer(100, account_id=account_id)
                if timeout_wait is None:
                    assert rows[0][1] is None
                    assert ledger.stopped_media_downloads() == [ORDINARY_JOB]
                    break

                assert rows[0][1] is not None
                assert not ledger.stopped_media_downloads()
                deadline = clock.now + max(timeout_wait, server_wait)
                # Exercise both the queue selection and the actual claim gate.
                assert not ledger.pending_for_peer(
                    100, account_id=account_id, now=deadline - .01,
                ), "neither timeout backoff nor a longer server wait may be bypassed"
                assert ledger.try_claim(account_id, 100, 1, now=deadline - .01) is None
                assert ledger.pending_for_peer(
                    100, account_id=account_id, now=deadline + .01,
                ) == [ORDINARY_JOB], "retry must resume once both deadlines have elapsed"
                clock.now = deadline + 1

        asyncio.run(scenario())

    # Four rounds must stay stopped across worker/database restarts, not loop forever.
    with closing(DownloadHistory(db)) as reopened:
        assert reopened.stopped_media_downloads() == [ORDINARY_JOB]
        assert not reopened.pending_for_peer(100, account_id=account_id, now=clock.now + 30 * 86400)
        assert reopened.try_claim(account_id, 100, 1, now=clock.now + 30 * 86400) is None
        # Explicit Retry resets only the timeout stop, not an actual server wait.
        assert reopened.retry_stopped_media(100, 1)
        if server_wait:
            assert reopened.try_claim(account_id, 100, 1) is None
            assert not reopened.pending_for_peer(
                100, account_id=account_id, now=clock.now + server_wait - .01,
            )
            assert reopened.try_claim(
                account_id, 100, 1, now=clock.now + server_wait - .01,
            ) is None
        assert reopened.pending_for_peer(
            100, account_id=account_id, now=clock.now + server_wait,
        ) == [ORDINARY_JOB]
        assert reopened.try_claim(account_id, 100, 1, now=clock.now + server_wait)
