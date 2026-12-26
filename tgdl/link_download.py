"""One-off, account-bound native transfers for explicit message-link scopes."""
from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack, aclosing, asynccontextmanager
from dataclasses import dataclass

from tgdl import preview_policy
from tgdl.download_ledger import completion_source
from tgdl.disk_probe import finish_file_write
from tgdl.downloader import (DownloadLeaseLost, DownloadStats, _download_with_retry,
                             classify_message, comment_download_folder, monitor_download_folder)
from tgdl.errors import TGDLInputError
from tgdl.history import DownloadHistory
from tgdl.message_links import LinkedItemUnavailable, LinkRequest, MessageLink, resolve_link
from tgdl.link_album import iter_album
from tgdl.link_thread import iter_thread

_CLAIM_RENEW_SECONDS = 30


@asynccontextmanager
async def _open_history():
    history = None
    def store(value):
        nonlocal history
        history = value
    try:
        # on_result runs even if cancellation landed after the open began.
        await finish_file_write(DownloadHistory, on_result=store)
        yield history
    finally:
        if history is not None:
            await finish_file_write(history.close, must_run=True)


LINK_SCOPES = {"single": "单条消息", "album": "整组相册", "thread": "原帖＋全部评论"}


def validate_link_scope(request, scope):
    if scope not in LINK_SCOPES:
        raise TGDLInputError("请选择有效的下载范围")
    if scope == "thread" and (request.original is not None or request.target.comment is not None):
        raise TGDLInputError("下载原帖和全部评论时，只需在第一栏粘贴频道原帖链接（不要指定评论编号）")


@dataclass(frozen=True)
class _Outcome:
    state: str
    detail: str


async def _single(client, request):
    yield await resolve_link(client, request)


async def save_link(client, request, *, account, settings, kinds, slots, on_saved, on_progress,
                    scope="single", is_current=lambda: True, stopping=lambda: False,
                    on_start=lambda: None, on_idle=lambda: None, on_status=lambda text: None):
    validate_link_scope(request, scope)
    single = scope == "single"
    seen = saved = skipped = failed = 0

    def totals():
        return f"已查看 {seen} 条，保存 {saved} 个，跳过 {skipped} 条，失败 {failed} 个"

    def checkpoint():
        if stopping() or not is_current():
            raise asyncio.CancelledError()

    def skip_inaccessible(_reason):
        nonlocal skipped, seen
        skipped += 1
        seen += 1

    if single:
        items = _single(client, request)
    else:
        enumerate_items = iter_thread if scope == "thread" else iter_album
        items = enumerate_items(client, request, on_skip=skip_inaccessible)

    try:
        async with aclosing(items), AsyncExitStack() as stack:
            history = None
            while True:
                checkpoint()  # Do not request another page after a graceful close.
                try:
                    item = await anext(items)
                except StopAsyncIteration:
                    break
                checkpoint()
                seen += 1
                if preview_policy.skips(item.message):
                    if single:
                        return preview_policy.SKIP_REASON
                    skipped += 1
                    continue
                kind = classify_message(item.message)
                if kind is None or kind not in kinds:
                    if single:
                        raise TGDLInputError("这条消息没有支持的图片、视频或 GIF" if kind is None
                                             else "这条媒体不符合所选下载类型")
                    skipped += 1
                    continue
                if history is None:
                    history = await stack.enter_async_context(_open_history())
                announced = False

                def record_saved(detail):
                    nonlocal announced, saved
                    if not announced:
                        saved += 1
                        announced = True
                    on_saved(detail)

                try:
                    result = await _save_item(client, request, item, kind, history,
                        account=account, settings=settings, slots=slots, on_saved=record_saved,
                        on_progress=on_progress, is_current=is_current, stopping=stopping,
                        on_start=on_start, on_status=on_status, scope=scope)
                except preview_policy.PreviewFiltered:
                    result = _Outcome("skip", preview_policy.SKIP_REASON)
                except LinkedItemUnavailable as exc:
                    if single:
                        raise
                    result = _Outcome("failed", str(exc))
                except DownloadLeaseLost:
                    if single:
                        raise
                    key = item.peer, item.message.id
                    if await finish_file_write(history.contains, *key):
                        result = _Outcome("skip", "另一任务已保存")
                    elif await finish_file_write(history.monitor_file_hold, *key):
                        result = _Outcome("skip", "该文件已暂停或取消")
                    else:
                        result = _Outcome("failed", "已失去文件下载名额，未确认保存")
                finally:
                    on_idle()

                if result.state == "failed":
                    failed += 1
                    if single:
                        raise TGDLInputError(result.detail)
                    on_status(f"消息 {item.message.id}：{result.detail}")
                elif result.state == "blocked":
                    if single:
                        return result.detail
                    raise TGDLInputError(result.detail)
                elif result.state == "skip":
                    skipped += 1
                elif not announced:
                    saved += 1

                if single:
                    return result.detail
    except (Exception, asyncio.CancelledError):
        if not single:
            on_status("本次未全部处理：" + totals())
        raise
    return f"{LINK_SCOPES[scope]}处理结束：{totals()}"


async def _refresh_item(client, request, item, scope):
    if scope == "thread" and item.comment and getattr(item, "thread_origin", None) is not None:
        from tgdl.link_thread import refresh_thread_item
        fresh = await refresh_thread_item(client, request, item)
    else:
        if scope != "single":
            # Pin the numeric source and exact media, not a reusable username or
            # the pasted sibling. Refresh comments only through their own post.
            if item.comment:
                post_id = item.original_mid or (request.original or request.target).mid
                request = LinkRequest(MessageLink(item.channel.id, post_id, item.message.id), None)
            else:
                request = LinkRequest(MessageLink(item.peer, item.message.id), None)
        fresh = await resolve_link(client, request)
    if ((fresh.peer, fresh.message.id, fresh.channel.id, fresh.comment)
            != (item.peer, item.message.id, item.channel.id, item.comment)
            or fresh.message.grouped_id != item.message.grouped_id):
        raise TGDLInputError("媒体所属频道、相册或讨论组已改变")
    return fresh.message


async def _save_item(client, request, item, kind, history, *, account, settings, slots, on_saved,
                     on_progress, is_current, stopping, on_start, on_status, scope):
    key = item.peer, item.message.id
    title = item.channel.title
    slot = claim = None
    waiting = False
    try:
        while True:
            if preview_policy.skips(item.message):
                return _Outcome("skip", preview_policy.SKIP_REASON)
            if stopping() or not is_current():
                raise asyncio.CancelledError()
            if await finish_file_write(history.contains, *key):
                return _Outcome("skip", "已下载过，按记录跳过")
            if await finish_file_write(history.monitor_file_hold, *key):
                return _Outcome("skip", "该文件已暂停或已取消，不会自动恢复")
            if await finish_file_write(history.has_live_claim, *key) or not slots.file_available(key):
                return _Outcome("skip", "同一文件已有任务，不重复下载")
            limit = slots.account_limit(account, settings.media_concurrency)
            if not slots.ordinary_capacity(account, limit):
                return _Outcome("blocked", "本账号的名额已全部预留给实时任务，未开始下载")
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
        def own(token):
            nonlocal claim
            claim = token
        await finish_file_write(history.try_claim, account, *key, manual_link=True, on_result=own)
        if claim is None:
            return _Outcome("skip", "同一文件已完成、已被领取或正在等待重试，未重复下载")

        async def refresh():
            return await _refresh_item(client, request, item, scope)

        started = False
        def permit_network():
            nonlocal started
            if not is_current() or (not started and stopping()):
                raise asyncio.CancelledError()
            if not started:
                on_start()
                started = True

        stats = DownloadStats()
        claim_finalize = asyncio.Lock()
        committed = False
        def mark_committed():
            nonlocal committed
            committed = True

        async def transfer():
            folder = await monitor_download_folder(settings.download_dir, title, item.channel,
                                                   account_id=account)
            leaf = "photos" if kind == "photo" else "videos"
            dest = (await comment_download_folder(folder, item.peer, leaf)
                    if item.comment else folder / leaf)
            if not is_current() or stopping():
                raise asyncio.CancelledError()
            path = await _download_with_retry(
                client, item.message, dest, f"{item.message.date:%Y%m%d}_{item.message.id}",
                stats, skip_existing=True, retries=settings.media_retries,
                chunk_concurrency=settings.chunk_concurrency,
                temp_download_dir=settings.temp_download_dir, history=history,
                peer_id=item.peer, account_id=account, claim_token=claim, on_claim_committed=mark_committed,
                completion_context=completion_source(account, "link_comment" if item.comment else "link", item.channel.id, title),
                on_progress=on_progress, on_saved=lambda detail: on_saved(f"[链接下载] [{title}] {detail}"),
                refresh_message=refresh if item.comment or scope != "single" else None, manual_link=permit_network,
                claim_finalize=claim_finalize,
            )
            if path is not None:
                return _Outcome("saved", f"已保存：{path}")
            if stats.skipped or await finish_file_write(history.contains, *key):
                return _Outcome("skip", "文件已存在，已跳过")
            return _Outcome("failed", "未保存文件，请查看本账号的运行日志")

        async def watch():
            # Never cancel a completed publication only because it consumed its lease.
            while True:
                await asyncio.sleep(_CLAIM_RENEW_SECONDS)
                if not is_current():
                    raise asyncio.CancelledError()
                if (not committed and not await finish_file_write(
                    history.renew_claim, account, *key, token=claim,
                )):
                    # The worker may already have consumed our lease, but its
                    # event-loop callback has not reported the commit yet.
                    async with claim_finalize:
                        if not committed:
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
                await finish_file_write(history.release_claim, account, *key, token=claim, must_run=True)
        finally:
            if slot is not None:
                slots.release(slot)
