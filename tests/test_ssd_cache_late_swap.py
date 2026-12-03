"""An SSD path may change while stage creation waits for its worker."""
import asyncio
import os
import subprocess

import pytest

from tgdl import cache_budget, downloader, temp_cleanup


@pytest.mark.parametrize("replace_parent", [False, True], ids=["private-cache", "configured-root"])
def test_replaced_ssd_root_is_rejected_in_stage_worker(tmp_path, monkeypatch, replace_parent):
    configured = tmp_path / "configured"
    configured.mkdir()
    replacement = tmp_path / "replacement"
    replacement.mkdir()
    if replace_parent:
        # The late check must inspect the configured root too: the resolved
        # cache leaf alone still looks like an ordinary directory.
        actual_cache = temp_cleanup.temporary_root(replacement, create=True)
    else:
        actual_cache = replacement
    sentinel = actual_cache / "keep.txt"
    sentinel.write_bytes(b"not ours")
    budget = cache_budget._CacheBudget(capacity=100, reserve=0)
    monkeypatch.setattr(cache_budget, "_budgets", {"local-volume": budget})
    monkeypatch.setattr(cache_budget, "_volume_key", lambda _path: "local-volume")

    create_stage = downloader.run_staging_write
    swaps = []

    async def swap_before_worker(write, *args, path, **kwargs):
        if not swaps:
            # Reservation and asynchronous root setup have both succeeded.
            assert path == temp_cleanup.temporary_root(configured.resolve())
            path.rmdir()
            alias = configured if replace_parent else path
            if replace_parent:
                alias.rmdir()
            if os.name == "nt":
                subprocess.run(
                    ["cmd.exe", "/d", "/c", "mklink", "/J", str(alias), str(replacement)],
                    check=True, capture_output=True, timeout=10,
                )
            else:
                alias.symlink_to(replacement, target_is_directory=True)
            swaps.append(alias)
        return await create_stage(write, *args, path=path, **kwargs)

    monkeypatch.setattr(downloader, "run_staging_write", swap_before_worker)

    async def download():
        async with cache_budget.staging_reservation(configured, 8) as reservation:
            async with downloader._owned_staging(
                configured, "tgdl-test-", cache_lease=reservation,
            ):
                pytest.fail("unsafe SSD staging was started after the root changed")

    try:
        with pytest.raises(temp_cleanup.UnsafeStagingRoot):
            asyncio.run(asyncio.wait_for(download(), 5))
        assert swaps and budget.active_bytes == 0
        assert list(actual_cache.iterdir()) == [sentinel]
        assert sentinel.read_bytes() == b"not ours"
    finally:
        for alias in swaps:
            if os.name == "nt":
                alias.rmdir()
            else:
                alias.unlink()
