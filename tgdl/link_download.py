"""A single native, account-bound, non-recurring transfer."""
from __future__ import annotations

import asyncio
from contextlib import closing

from tgdl.disk_probe import read_disk
from tgdl.downloader import (DownloadLeaseLost, DownloadStats, _download_with_retry,
                             classify_message, monitor_download_folder)
from tgdl.errors import TGDLInputError
from tgdl.history import DownloadHistory
from tgdl.message_links import resolve_link
from tgdl.temp_cleanup import is_link_or_reparse_point


def _comment_folder(channel, group, leaf):
    location = channel
    for part in ("评论", str(group), leaf):
        location = location / part
        if is_link_or_reparse_point(location):
            raise TGDLInputError("评论目录包含链接或目录联接，请更换保存位置")
    return location


async def save_link(client, request, *, account, settings, kinds, slots, on_saved, on_progress,
                    is_current=lambda: True, stopping=lambda: False, on_status=lambda text: None):
    item = await resolve_link(client, request)
    kind = classify_message(item.message)
    if kind is None:
        raise TGDLInputError("这条消息没有支持的图片、视频或 GIF")
    if kind not in kinds:
        raise TGDLInputError("这条媒体不符合所选下载类型")
    key = item.peer, item.message.id
    title = item.channel.title
    with closing(DownloadHistory()) as history:
        slot = claim = None
        waiting = False
        try:
            while True:
                if stopping() or not is_current():
                    raise asyncio.CancelledError()
                if history.contains(*key):
                    return "已下载过，按记录跳过"
                if history.monitor_file_hold(*key):
                    return "该文件已暂停或已取消，不会自动恢复"
                if history.has_live_claim(*key) or not slots.file_available(key):
                    return "同一文件已有任务，不重复下载"
                limit = slots.account_limit(account, settings.media_concurrency)
                if not slots.ordinary_capacity(account, limit):
                    return "本账号的名额已全部预留给实时任务，未开始下载"
                slot = slots.acquire(account, limit, file_key=key)
                if slot is not None:
                    if waiting:
                        slots.wait_manual(account, False)
                        waiting = False
                    break
                if not waiting:
                    slots.wait_manual(account, True)
                    on_status("正在等待本账号空闲的普通下载名额")
                    waiting = True
                await asyncio.sleep(0.1)
            # One-off access must never insert a monitor job or reset retry state.
            claim = history.try_claim(account, *key, manual_link=True)
            if claim is None:
                return "同一文件已完成、已被领取或正在等待重试，未重复下载"

            async def refresh():
                fresh = await resolve_link(client, request)
                if (fresh.peer, fresh.message.id, fresh.channel.id) != (*key, item.channel.id):
                    raise TGDLInputError("评论所属频道或讨论组已改变")
                return fresh.message

            stats = DownloadStats()
            committed = False
            def mark_committed():
                nonlocal committed
                committed = True

            async def transfer():
                folder = await monitor_download_folder(settings.download_dir, title, item.channel,
                                                       account_id=account)
                leaf = "photos" if kind == "photo" else "videos"
                dest = (await read_disk(_comment_folder, folder, item.peer, leaf, path=folder)
                        if item.comment else folder / leaf)
                if not is_current():
                    raise asyncio.CancelledError()
                path = await _download_with_retry(
                    client, item.message, dest, f"{item.message.date:%Y%m%d}_{item.message.id}",
                    stats, skip_existing=True, retries=settings.media_retries,
                    chunk_concurrency=settings.chunk_concurrency,
                    temp_download_dir=settings.temp_download_dir, history=history,
                    peer_id=item.peer, account_id=account, claim_token=claim, on_claim_committed=mark_committed,
                    on_progress=on_progress, on_saved=lambda detail: on_saved(f"[链接下载] [{title}] {detail}"),
                    refresh_message=refresh if item.comment else None,
                )
                if path is not None:
                    return f"已保存：{path}"
                if stats.skipped or history.contains(*key):
                    return "文件已存在，已跳过"
                raise TGDLInputError("未保存文件，请查看本账号的运行日志")

            async def watch():
                # Never cancel a completed publication only because it consumed its lease.
                while True:
                    await asyncio.sleep(30)
                    if not is_current():
                        raise asyncio.CancelledError()
                    if not committed and not history.renew_claim(account, *key, token=claim):
                        raise DownloadLeaseLost("此文件的下载已取消或由其他任务完成")

            job, guard = asyncio.create_task(transfer()), asyncio.create_task(watch())
            try:
                done, _ = await asyncio.wait((job, guard), return_when=asyncio.FIRST_COMPLETED)
                if job in done:
                    return job.result()
                guard.result()
            finally:
                for task in (job, guard):
                    if not task.done():
                        task.cancel()
                await asyncio.gather(job, guard, return_exceptions=True)
        finally:
            try:
                if waiting:
                    slots.wait_manual(account, False)
                if claim is not None:
                    history.release_claim(account, *key, token=claim)
            finally:
                if slot is not None:
                    slots.release(slot)
