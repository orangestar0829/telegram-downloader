import queue
import threading
from types import SimpleNamespace

import pytest

from tgdl.account_context import current_account_id
from tgdl.gui import _App, _QueueWriter
from tgdl.log_format import LogLevel, TimestampedLines, runtime_description


@pytest.mark.parametrize("raw,level,visible", [
    ("Retry message 42 (2/2) in 2s: Cannot send requests while disconnected",
     LogLevel.WARNING, "2 秒后进行本轮第 2/2 次重试"),
    ("Failed message 42: Cannot send requests while disconnected",
     LogLevel.WARNING, "本轮下载未完成"),
    ("[下载失败] target 消息 42；稍后重试", LogLevel.WARNING, "[下载待重试]"),
    ("[网络诊断] 服务端原始响应 FLOOD_PREMIUM_WAIT 4s (GetFileRequest) | 累计1次",
     LogLevel.WARNING, "Telegram 要求文件请求等待 4 秒"),
    ("[网络诊断] Telegram TCP 连接被关闭，等待恢复", LogLevel.WARNING, "等待恢复"),
    ("[网络诊断] MTProto 自动重连最终失败", LogLevel.ERROR, "自动重连最终失败"),
    ("[登录] 启动失败：OSError", LogLevel.ERROR, "启动失败"),
    ("[会话恢复] 无法读取会话文件：PermissionError", LogLevel.ERROR, "无法读取"),
    ("[会话恢复] 连接失败：TimeoutError", LogLevel.ERROR, "连接失败"),
    ("[频道列表] 加载失败：OSError", LogLevel.WARNING, "加载失败"),
    ("[实时下载] target 频道暂不可用，稍后重试: transient", LogLevel.WARNING, "稍后重试"),
    ("[分块] file 超时/失败: timeout; 自动退回普通下载", LogLevel.WARNING, "普通下载"),
    ("[监控分块] file 请求停顿：timeout；回退普通下载", LogLevel.WARNING, "普通下载"),
    ("[扫描] 名称：完成｜检查2条｜匹配0｜新增0｜跳过1", LogLevel.DEBUG, "新增0"),
    ("[扫描] 名称：完成｜检查2条｜匹配1｜新增1｜跳过0", LogLevel.INFO, "新增1"),
    ("[扫描] 名称：完成｜检查2条｜匹配0｜新增0｜跳过1｜失败1", LogLevel.WARNING, "失败1"),
    ("[扫描] [错误]fail.jpg：完成｜检查1条｜匹配1｜新增1｜跳过0", LogLevel.INFO, "fail.jpg"),
])
def test_event_meaning(raw, level, visible):
    severity, text = runtime_description(raw)
    assert severity == level and visible in text


def test_interleaved_accounts_and_live_disk_filter_do_not_lose_ledger_or_split_lines():
    disk = []
    app = object.__new__(_App)
    app.log_queue, app.download_queue = queue.Queue(), queue.Queue()
    app._log_store = SimpleNamespace(write=disk.append)
    app._timestamp_formatter = app._download_timestamp_formatter = TimestampedLines()
    app._runtime_file_level = LogLevel.WARNING
    writer = _QueueWriter(app.log_queue, app._timestamp_formatter, disk.append,
                          minimum=lambda: app._runtime_file_level)
    writer.write("Retry message 42 (2/2) in ")
    key = current_account_id.set("secondary")
    try:
        writer.write("[调度] 一条低优先级诊断\n")
    finally:
        current_account_id.reset(key)
    writer.write("2s: Cannot send requests while disconnected\n")
    app._log("[账号] 已开启监控\n")
    assert len(disk) == 1 and "Retry message 42 (2/2) in 2s" in disk[0]
    debug, warn, info = [app.log_queue.get_nowait() for _ in range(3)]
    assert debug.level == LogLevel.DEBUG and debug.owner_id == "secondary"
    assert warn.level == LogLevel.WARNING and warn.owner_id == "default" and "本轮第 2/2 次重试" in warn.text
    assert info.level == LogLevel.INFO
    app._runtime_file_level = LogLevel.ERROR
    app._log_download("[实时下载] [频道] [下载完成] file.jpg | 10 KiB")
    assert len(disk) == 2 and disk[1].startswith("[下载记录] [")
    assert disk[1].endswith("[实时下载] [频道] [下载完成] file.jpg | 10 KiB\n")
    assert app.download_queue.qsize() == 1

def test_close_collects_partial_lines_from_finished_threads_and_other_accounts():
    sink, disk = queue.Queue(), []
    writer = _QueueWriter(sink, persist=disk.append)
    def worker():
        token = current_account_id.set("worker")
        try:
            writer.write("a fragment")
        finally:
            current_account_id.reset(token)
        writer.write("another fragment")
    thread = threading.Thread(target=worker)
    thread.start()
    thread.join()
    assert sink.empty()
    writer.close()
    writer.close()
    chunks = [sink.get_nowait(), sink.get_nowait()]
    assert [(item.owner_id, item.text.split()[-2:]) for item in chunks] == [
        ("worker", ["a", "fragment"]), ("default", ["another", "fragment"])]
    assert len(disk) == 2 and sink.empty()


def test_flush_is_not_a_redaction_boundary(tmp_path):
    from tgdl.log_store import DailyLogStore
    sink = queue.Queue()
    store = DailyLogStore(tmp_path)
    try:
        writer = _QueueWriter(sink, persist=store.write)
        writer.write("password=")
        writer.flush()
        writer.write("not-for-display\n")
        writer.close()
    finally:
        store.close()
    assert "[REDACTED]" in sink.get_nowait().text
    log, = tmp_path.glob("runtime-*.log")
    assert "not-for-display" not in log.read_text(encoding="utf-8")
