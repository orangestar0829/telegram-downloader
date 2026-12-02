"""A shared download root is never treated as application-owned cache storage."""

import asyncio
from types import SimpleNamespace

from tgdl import cache_budget, temp_cleanup


def test_legacy_in_shared_root_does_not_block_managed_quota(tmp_path, monkeypatch):
    root = tmp_path / "shared"
    old = root / "tgdl-abc123_a"
    old.mkdir(parents=True)
    payload = old / "data.mp4"
    payload.write_bytes(b"unmanaged")
    monkeypatch.setattr(cache_budget.shutil, "disk_usage", lambda _: SimpleNamespace(free=50))
    budget = cache_budget._CacheBudget(capacity=12, reserve=4)

    async def run():
        await asyncio.wait_for(budget.acquire(root, 8), timeout=2)
        assert budget.active_bytes == 8
        await budget.release(8)

    # This path could be a channel folder. Do not widen cleanup or charge it
    # to the managed quota. Its bytes are still reflected in disk free space.
    result = temp_cleanup.inspect_cleanup(root, root)
    assert result.deleted == 0 and not result.legacy
    asyncio.run(run())
    assert payload.read_bytes() == b"unmanaged"
