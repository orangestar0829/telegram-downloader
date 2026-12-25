"""Line-aware timestamp formatter for the GUI's merged stdout/stderr."""
from __future__ import annotations

import re
import threading
from dataclasses import dataclass
from datetime import datetime
from enum import IntEnum


class LogLevel(IntEnum):
    DEBUG = 10
    INFO = 20
    WARNING = 30
    ERROR = 40


_LEVEL_LABEL = {LogLevel.DEBUG: "调试", LogLevel.INFO: "信息",
                LogLevel.WARNING: "警告", LogLevel.ERROR: "错误"}
_RETRY = re.compile(r"Retry message (\d+|\?) \((\d+)/(\d+)\) in (\d+)s: (.+)")
_FAILED = re.compile(r"Failed message (\d+|\?): (.+)")
_FLOOD = re.compile(r"\[网络诊断\] 服务端原始响应 (FLOOD(?:_PREMIUM)?_WAIT) (\d+)s \(GetFileRequest\)(.*)")
# Match producer-owned headers/phrases, never free-form filenames, channel names or exception messages.
_ERROR = ("[错误]", "[账号运行异常]", "[下载协程异常]", "[下载调度异常]", "[扫描调度异常]",
          "[监控已暂停]", "[频道无权限]", "[多次限流等待、未完成]", "[日志] 无法继续保存",
          "[实时监控] 连接恢复次数已用完", "[实时监控] 连接恢复已停止", "[实时监控] 名额配置无效",
          "[网络诊断] MTProto 自动重连最终失败", "[监控] 配置读取失败", "[监控] 下载设置错误",
          "[下载设置] 无法读取", "[监控] 旧监控配置未迁移", "[手动操作] 失败",
          "[登录] 启动失败", "[会话恢复] 无法读取会话文件", "[会话恢复] 连接失败",
          "[登录恢复] 无法连接或读取设置", "[登录恢复] 登录已失效", "[登录恢复] 会话与账号不匹配")
_WARNING = ("[账号限流]", "[下载失败]", "[扫描异常]", "[下载异常]", "[监控下载错误]",
            "[下载超时]", "[媒体传输失败]", "[实时下载·消息不可读取]", "[跨盘保存未完成]",
            "[网络诊断] GetFileRequest RPC异常", "[网络诊断] Telegram TCP 连接被关闭",
            "[网络诊断] MTProto 自动重连失败", "[实时监控] 监听暂不可用",
            "[实时监控] Telegram 要求", "[实时监控] 第", "[缓存清理] 暂存目录清理失败",
            "[频道列表] 加载失败", "[备用账号跳过]", "[下载设置] 无效", "[监控] 未保存频道信息", "[监控] 下载任务 ")
_DEBUG = ("[网络诊断] 原生媒体专线", "[网络诊断] 原生请求窗口", "[调度]", "[网络诊断] Telethon 自动等待", "[网络诊断] 已启用",
          "[实时去重]", "[监控] 下载租约已失效", "[下载跳过]")


def runtime_description(line: str, fallback=LogLevel.INFO):
    """Translate common runtime events for people without changing their on-disk protocol."""
    if match := _RETRY.fullmatch(line):
        mid, attempt, limit, seconds, why = match.groups()
        return LogLevel.WARNING, f"消息 {mid} 暂未下载，{seconds} 秒后进行本轮第 {attempt}/{limit} 次重试：{_reason(why)}"
    if match := _FAILED.fullmatch(line):
        mid, why = match.groups()
        return LogLevel.WARNING, f"消息 {mid} 本轮下载未完成：{_reason(why)}"
    if match := _FLOOD.fullmatch(line):
        kind, seconds, details = match.groups()
        return LogLevel.WARNING, f"Telegram 要求文件请求等待 {seconds} 秒（{kind}，GetFileRequest）{details}"
    if line.startswith("[下载失败]") and line.endswith("；稍后重试"):
        return LogLevel.WARNING, "[下载待重试]" + line[len("[下载失败]"):]
    if line.startswith(("[下载超时]", "[媒体传输失败]")) and "｜已停止自动重试" in line:
        return LogLevel.ERROR, line
    if line.startswith("[扫描]"):
        if re.search(r"｜失败[1-9]\d*$", line):
            return LogLevel.WARNING, line
        if (re.search(r"：开始｜间隔\d+分钟｜", line)
                or re.search(r"：完成｜检查\d+条｜匹配\d+｜新增0｜跳过\d+$", line)
                or re.search(r" 完成: 检查\d+条, 匹配\d+, 新增0, 跳过\d+$", line)):
            return LogLevel.DEBUG, line
    if ((line.startswith("[实时下载] ") and " 频道暂不可用，稍后重试: " in line)
            or (line.startswith("[监控分块] ") and line.endswith("；回退普通下载"))
            or (line.startswith("[分块] ") and line.endswith("; 自动退回普通下载"))):
        return LogLevel.WARNING, line
    if line.startswith(_ERROR):
        return LogLevel.ERROR, line
    if line.startswith(_WARNING) or line.startswith("[监控] 下载 ") and " 失败：" in line:
        return LogLevel.WARNING, line
    if line.startswith(_DEBUG):
        return LogLevel.DEBUG, line
    return fallback, line


def _reason(why):
    return ("当前 Telegram 连接未建立（Cannot send requests while disconnected）"
            if why == "Cannot send requests while disconnected" else why)


def render_runtime(level: LogLevel, display: str) -> str:
    return f"[{_LEVEL_LABEL[level]}] {display}"


@dataclass(frozen=True, slots=True)
class LogChunk:
    """GUI routing metadata; only text is rendered or written to disk."""

    owner_id: str
    text: str
    level: LogLevel = LogLevel.INFO


class TimestampedLines:
    def __init__(self, clock=None) -> None:
        self._clock = clock or datetime.now
        self._lock = threading.Lock()
        self._line_start = True

    def header(self, prefix: str) -> str:
        return f"[{self._clock():%Y-%m-%d %H:%M:%S}] {prefix}"

    def format(self, text: str, *, prefix: str = "") -> str:
        if not text:
            return ""
        with self._lock:
            result = []
            for part in text.splitlines(keepends=True):
                if self._line_start:
                    result.append(self.header(prefix))
                result.append(part)
                self._line_start = part.endswith(("\n", "\r"))
            return "".join(result)
