"""SQLite selection is only a snapshot: another account can take a file before launch."""
import asyncio
from contextlib import closing

import pytest

from tests.test_realtime_cursor_replay import worker
from tests.test_realtime_lifecycle import ACCOUNT, PEER, OfflineTelegram, post, published_photos
from tests.test_realtime_push_dispatch import LIVE, dispatch, job
from tgdl.history import DownloadHistory
from tgdl.realtime_runtime import start_fresh
from tgdl.slots import SlotCoordinator, make_plan


@pytest.mark.parametrize("owner", [ACCOUNT, "secondary"])
@pytest.mark.parametrize(("boundary", "count", "expected"), [
    ("permit", 3, 2),
    ("claim", 3, 2),
    ("permit", 1, 1),  # Racing a sibling is still useful if nothing else can start.
])
def test_late_sibling_wins_first_key_and_worker_rechecks_choice(
    tmp_path, monkeypatch, owner, boundary, count, expected,
):
    async def run(history):
        entered = asyncio.Queue()
        release = asyncio.Event()

        class Client(OfflineTelegram):
            async def download_media(self, message, **kwargs):
                entered.put_nowait((message.id, [row[:3] for row in history.active_claims()]))
                await release.wait()
                raise asyncio.CancelledError()

        ids = list(range(1, count + 1))
        client = Client({mid: post(mid) for mid in ids})
        history.start_realtime(owner, PEER, "live", 0)
        history.commit_realtime(owner, PEER, "live", count, [job(mid) for mid in ids])
        slots = SlotCoordinator()
        accounts = (owner, "sibling")
        slots.configure(make_plan([(a, 1, [LIVE]) for a in accounts], extras=dict.fromkeys(accounts, 0)))
        acquire = slots.acquire
        claim = DownloadHistory.try_claim
        other_slot = other_token = None

        def sibling_at_permit(account, *args, **kwargs):
            nonlocal other_slot
            if account == owner and kwargs.get("file_key") == (PEER, 1) and other_slot is None:
                # The other account takes a live lane but no SQLite lease.
                _, other_slot, _ = start_fresh(dispatch(1), slots, "sibling", 1, {})
            return acquire(account, *args, **kwargs)

        def sibling_at_claim(ledger, account, peer, mid, **kwargs):
            nonlocal other_token
            if account == owner and mid == 1 and other_token is None:
                # A separate connection really wins the SQLite claim. Never fake a None result.
                assert history is not ledger
                other_token = claim(history, "sibling", peer, mid)
                assert other_token
            return claim(ledger, account, peer, mid, **kwargs)

        if boundary == "permit":
            monkeypatch.setattr(slots, "acquire", sibling_at_permit)
        else:
            monkeypatch.setattr(DownloadHistory, "try_claim", sibling_at_claim)
        try:
            async with worker(tmp_path, monkeypatch, history, client, owner, slots) as ready:
                try:
                    mid, claims = await asyncio.wait_for(entered.get(), 5)
                    assert not ready.fresh
                    assert mid == expected, (client.lookups, claims)
                    assert client.lookups == [expected] and (PEER, expected, owner) in claims
                    if count > 2:
                        assert slots.file_available((PEER, 3))
                finally:
                    release.set()
            assert not slots.base_in_use(owner)
            if boundary == "permit":
                assert other_slot is not None and not slots.file_available((PEER, 1))
            else:
                assert other_token and history.owns_claim("sibling", PEER, 1, token=other_token)
        finally:
            slots.release(other_slot)
            if other_token:
                history.release_claim("sibling", PEER, 1, token=other_token)
        assert not slots.file_tasks.running((PEER, expected)) and slots.file_available((PEER, expected))
        assert not history.active_claims() and not published_photos(tmp_path)
        assert [p.message_id for p in history.pending_for_peer(PEER, account_id=owner)] == ids

    monkeypatch.setenv("TGDL_DATA_DIR", str(tmp_path))
    with closing(DownloadHistory(tmp_path / "tgdl_download_history.sqlite3")) as history:
        asyncio.run(run(history))
