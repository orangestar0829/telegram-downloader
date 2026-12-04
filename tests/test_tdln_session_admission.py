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
def test_tdln_second_file_waits_without_claiming_the_other_slot(tmp_path, monkeypatch, account):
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
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(started.get(), 0.45)
            assert slots.base_in_use(account) == 1
            assert len(ledger.active_claims()) == 1
            finish.set()
            assert await asyncio.wait_for(started.get(), 4) == second.message_id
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
