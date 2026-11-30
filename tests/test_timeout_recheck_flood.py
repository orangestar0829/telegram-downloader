"""A metadata flood must not erase a real media timeout (offline workers/SQLite).

Promoted from .review-pr4/test_timeout_recheck_flood.py. Unlike that audit
reproduction, these assertions require the *correct* bounded retry behavior.
"""
import asyncio
from contextlib import closing
from types import SimpleNamespace

import pytest
from telethon.errors import FloodPremiumWaitError, FloodWaitError

from tests.test_throttle_workers import ORDINARY_JOB, setup_workers
from tgdl import downloader, history as history_module
from tgdl.history import DownloadHistory
from tgdl.media_idle import MediaIdleTimeout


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

    async def get_messages(entity, ids):
        nonlocal reads
        reads += 1
        if reads % 2 == 0:
            stop()  # Drain this generation after the actual metadata recheck.
            if flood is not None:
                raise flood(request=None, capture=server_wait)
        return await read(entity, ids)

    async def timeout(*_args, **_kwargs):
        nonlocal attempts
        attempts += 1
        raise MediaIdleTimeout("offline: media fetch reached its idle deadline")

    monkeypatch.setattr(owner.client, "get_messages", get_messages)
    # Keep the real retry wrapper, recheck, worker finalizer and SQLite ledger.
    monkeypatch.setattr(downloader, "_download_one", timeout)

    with closing(DownloadHistory(db)) as ledger:
        ledger.enqueue_media([ORDINARY_JOB])

        async def scenario():
            for round_number, timeout_wait in enumerate((3600, 21600, 86400, None), 1):
                assert ledger.pending_for_peer(100, account_id=account_id) == [ORDINARY_JOB]
                await asyncio.wait_for(launch(), 3)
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
