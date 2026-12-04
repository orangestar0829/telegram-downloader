"""Match the desktop identity to tdln, or authenticate a separate tdln session."""
from __future__ import annotations

import asyncio
import codecs
import json
import os
from pathlib import Path
from queue import Empty
from uuid import uuid4

from tgdl.config import parse_tdln_config
from tgdl.tdln_backend import TdlnError, _check_dir, _drain, _environment, _run

_QR_HEADER = "Scan this QR code with Telegram mobile app:"
_PASSWORD = "Enter 2FA password: "
_PIXELS = {" ": (255, 255), "▀": (0, 255), "▄": (255, 0), "█": (0, 0)}


class LoginCancelled(Exception):
    """The local setup window was closed before saving."""


def setup_data_dir(explicit: Path | None, session: Path) -> Path:
    if explicit is not None:
        return explicit
    # Preserve the legacy per-account location if it already contains state.
    previous = session.parent / "tdln"
    if (previous / "tdln.sqlite").is_file():
        return previous
    configured = os.environ.get("TDLN_DATA_DIR")
    if configured and (path := Path(configured).expanduser()).is_absolute():
        return path
    return Path.home() / ".tdl-next"


def _validated_accounts(result: object) -> dict[str, int]:
    if not isinstance(result, list):
        raise TdlnError("tdln 未返回有效账号列表，未启动扫码。")
    accounts = {}
    for row in result:
        if not isinstance(row, dict) or not isinstance(row.get("namespace"), str):
            raise TdlnError("tdln 返回了无法识别的账号记录，未启动扫码。")
        namespace, user = row["namespace"], row.get("user_id")
        try:
            valid = parse_tdln_config("", "", namespace)[2] == namespace
        except ValueError:
            valid = False
        if not valid or type(user) is not int or user <= 0 or namespace in accounts:
            raise TdlnError("tdln 返回了无效账号记录，不能安全匹配。")
        accounts[namespace] = user
    return accounts


class QrOutput:
    """Accept only complete plain tdln QR frames and the exact 2FA prompt."""

    def __init__(self):
        self._decoder = codecs.getincrementaldecoder("utf-8")("replace")
        self._line = ""
        self._frame = None

    def feed(self, chunk: bytes):
        lines = (self._line + self._decoder.decode(chunk)).split("\n")
        self._line = lines.pop()
        if len(self._line) > 2048:
            self._line, self._frame = "", None
        for line in lines:
            line = line.removesuffix("\r")
            if line == _QR_HEADER:
                self._frame = []
                continue
            if self._frame is None:
                continue
            width = len(line)
            if (not 29 <= width <= 185 or width % 4 != 1 or set(line) - _PIXELS.keys()
                    or (self._frame and len(self._frame[0]) != width)):
                self._frame = None
                continue
            self._frame.append(line)
            if len(self._frame) == (width + 1) // 2:
                rows, self._frame = self._frame, None
                if (not any(row.strip() for row in rows[:2] + rows[-2:])
                        and any(row.strip() for row in rows)):
                    yield "qr", rows
        if self._line == _PASSWORD:
            self._line, self._frame = "", None
            yield "password", None


def render_qr(rows):
    from PIL import Image

    width = len(rows[0])
    data = bytearray()
    for row in rows:
        cells = [_PIXELS[glyph] for glyph in row]
        data.extend(a for a, _ in cells)
        data.extend(b for _, b in cells)
    image = Image.frombytes("L", (width, len(rows) * 2), bytes(data))
    size = max(1, 300 // width)
    return image.resize((image.width * size, image.height * size), Image.Resampling.NEAREST)


async def _ask_choice(answers, cancelled):
    while not cancelled.is_set():
        try:
            return answers.get_nowait()
        except Empty:
            await asyncio.sleep(0.1)
    raise LoginCancelled


async def qr_login(exe, state, settings, namespace, events, answers, cancelled, timeout=180):
    if cancelled.is_set():
        raise LoginCancelled
    spawn = asyncio.create_task(asyncio.create_subprocess_exec(
        str(exe), "--json", "--no-color", "-n", namespace, "login", "-T", "qr",
        env=_environment(settings, state), stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        **({"creationflags": 0x08000000} if os.name == "nt" else {}),
    ))
    try:
        proc = await asyncio.shield(spawn)
    except asyncio.CancelledError:
        await _drain(spawn)
        if not spawn.cancelled() and spawn.exception() is None:
            await _stop_process(spawn.result())
        raise
    except OSError:
        raise TdlnError("无法启动 tdln 扫码登录。") from None

    async def read_receipt():
        output = bytearray()
        while chunk := await proc.stdout.read(4096):
            output.extend(chunk)
            if len(output) > 64 * 1024:
                raise TdlnError("tdln 登录结果超过限制。")
        return output

    receipt = asyncio.create_task(read_receipt())

    async def exchange():
        parser = QrOutput()
        while not cancelled.is_set():
            if receipt.done() and receipt.exception() is not None:
                receipt.result()
            try:
                chunk = await asyncio.wait_for(proc.stderr.read(4096), timeout=0.2)
            except asyncio.TimeoutError:
                continue
            if not chunk:
                break
            for kind, data in parser.feed(chunk):
                events.put((kind, data))
                if kind == "password":
                    while True:
                        if proc.returncode is not None:
                            raise TdlnError("tdln 登录已结束，请重试。")
                        try:
                            password = await asyncio.wait_for(_ask_choice(answers, cancelled), 0.2)
                            break
                        except asyncio.TimeoutError:
                            continue
                    try:
                        proc.stdin.write(password.encode("utf-8") + b"\n")
                        await proc.stdin.drain()
                    except (OSError, UnicodeError):
                        raise TdlnError("无法把两步验证密码交给 tdln，请重试。") from None
                    events.put(("verifying", None))
        if cancelled.is_set():
            raise LoginCancelled
        code = await proc.wait()
        return code, await receipt

    try:
        code, raw = await asyncio.wait_for(exchange(), timeout)
        if code != 0:
            reason = {2: "配置不兼容", 3: "认证失败", 4: "连接失败"}.get(code, f"退出码 {code}")
            raise TdlnError(f"tdln 扫码登录未完成：{reason}。")
        try:
            result = json.loads(raw)
        except (ValueError, RecursionError):
            raise TdlnError("tdln 未返回可核对的登录结果。") from None
        if (not isinstance(result, dict) or result.get("namespace") != namespace
                or result.get("method") != "qr"
                or type(result.get("user_id")) is not int or result["user_id"] <= 0):
            raise TdlnError("tdln 返回的登录结果无效，未绑定。")
        return result["user_id"]
    except asyncio.TimeoutError:
        raise TdlnError("tdln 扫码登录超时，请重试。") from None
    finally:
        async def cleanup():
            receipt.cancel()
            await asyncio.gather(receipt, return_exceptions=True)
            await _stop_process(proc)

        task = asyncio.create_task(cleanup())
        interrupted = await _drain(task)
        task.result()
        if interrupted:
            raise asyncio.CancelledError


async def _stop_process(proc):
    if proc.returncode is None:
        try:
            proc.kill()
        except ProcessLookupError:
            pass
    # Drain/discard all pipes before returning, including cancellation.
    cleanup = asyncio.create_task(proc.communicate())
    interrupted = await _drain(cleanup)
    cleanup.result()
    if interrupted:
        raise asyncio.CancelledError


async def match_or_login(*, client, settings, exe, data, session, events, answers, cancelled):
    if client is None:
        raise TdlnError("桌面版当前账号未连接；先恢复该账号，再来匹配 tdln。")
    try:
        user = await asyncio.wait_for(client.get_me(), 12)
    except Exception:
        raise TdlnError("无法核对桌面版当前账号，请检查它的登录和网络。") from None
    user_id = getattr(user, "id", None)
    if type(user_id) is not int or user_id <= 0:
        raise TdlnError("无法核对桌面版当前账号，请先恢复该账号。")
    if cancelled.is_set():
        raise LoginCancelled
    state = await asyncio.to_thread(setup_data_dir, data, session)

    def ensure_state():
        state.mkdir(mode=0o700, exist_ok=True)
        _check_dir(state.parent)
        _check_dir(state)

    try:
        await asyncio.to_thread(ensure_state)
    except OSError:
        raise TdlnError("无法使用 tdln 数据目录，请选择有效的本机目录。") from None

    async def accounts():
        done, result = await _run(
            exe, ("--json", "account", "ls"), _environment(settings, state),
            timeout=20, stop=cancelled.is_set,
        )
        if not done:
            raise LoginCancelled
        return _validated_accounts(result)

    entries = await accounts()
    if cancelled.is_set():
        raise LoginCancelled
    matches = tuple(sorted(namespace for namespace, uid in entries.items() if uid == user_id))
    if len(matches) > 1:
        events.put(("choose", matches))
        selection = await _ask_choice(answers, cancelled)
        if selection not in matches:
            raise TdlnError("请选择列表中匹配当前 Telegram 账号的会话。")
    elif matches:
        selection = matches[0]
    else:
        while (selection := f"tgdl-{uuid4().hex[:16]}") in entries:
            pass
        events.put(("starting", None))
        signed_in_user = await qr_login(exe, state, settings, selection, events, answers, cancelled)
        if signed_in_user != user_id:
            raise TdlnError("扫了另一个 Telegram 账号，桌面设置未保存。"
                            "本次新登录只保留在 tdln，可在 Telegram「设备」中退出。")
    if cancelled.is_set():
        raise LoginCancelled
    if (await accounts()).get(selection) != user_id:
        raise TdlnError("tdln 会话与当前 Telegram 账号不一致，未绑定。已有会话不会被覆盖。")
    if cancelled.is_set():
        raise LoginCancelled
    return state, selection
