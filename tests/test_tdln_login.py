"""Offline account matching, QR transport and subprocess lifecycle coverage."""
import asyncio
from pathlib import Path
from queue import SimpleQueue
import sys
import threading
from types import SimpleNamespace

import pytest

from tgdl import tdln_login as login
from tgdl.config import Settings
from tgdl.tdln_backend import TdlnError


async def me():
    return SimpleNamespace(id=505)


@pytest.fixture
def request_args(tmp_path):
    return dict(client=SimpleNamespace(get_me=me), settings=Settings(1, "fake", None, tmp_path),
                exe=Path(sys.executable), data=tmp_path,
                session=tmp_path / "desktop-only" / "tgdl_session",
                events=SimpleQueue(), answers=SimpleQueue(), cancelled=threading.Event())


def row(namespace, user=505):
    return {"namespace": namespace, "user_id": user}


def test_exact_existing_session_reused_without_qr(monkeypatch, request_args):
    calls = []

    async def existing(exe, args, env, **kwargs):
        calls.append(args)
        assert env["TDLN_DATA_DIR"] == str(request_args["data"])
        assert env["TDLN_PROXY"] == "direct"
        return True, [row("default", 606), row("signed-in")]

    async def no_qr(*args):
        pytest.fail("existing matching tdln login must be reused")

    monkeypatch.setattr(login, "_run", existing)
    monkeypatch.setattr(login, "qr_login", no_qr)
    assert asyncio.run(login.match_or_login(**request_args)) == (request_args["data"], "signed-in")
    assert calls == [("--json", "account", "ls")] * 2
    assert request_args["events"].empty()


def test_multiple_matches_only_list_matching_namespaces(monkeypatch, request_args):
    async def existing(*args, **kwargs):
        return True, [row("b"), row("other-user", 606), row("a")]

    monkeypatch.setattr(login, "_run", existing)
    request_args["answers"].put("b")
    assert asyncio.run(login.match_or_login(**request_args))[1] == "b"
    assert request_args["events"].get_nowait() == ("choose", ("a", "b"))


@pytest.mark.parametrize("bad", [None, {}, [row("same"), row("same")], [row("bad/namespace")],
                                 [row("default", "505")]])
def test_malformed_account_inventory_never_opens_login(monkeypatch, request_args, bad):
    async def inventory(*args, **kwargs):
        return True, bad

    async def no_qr(*args):
        pytest.fail("bad account listing must not cause a new login")

    monkeypatch.setattr(login, "_run", inventory)
    monkeypatch.setattr(login, "qr_login", no_qr)
    with pytest.raises(TdlnError):
        asyncio.run(login.match_or_login(**request_args))
    assert request_args["events"].empty()


@pytest.mark.parametrize("scanned,registered", [(505, 505), (606, 606), (505, 606)])
def test_new_qr_requires_both_receipt_and_inventory_to_match(monkeypatch, request_args, scanned, registered):
    entries = [row("web-login", 209)]
    scans = []

    async def inventory(*args, **kwargs):
        return True, entries.copy()

    async def qr(exe, state, settings, namespace, *_):
        assert namespace != "web-login"
        assert state == request_args["data"]
        scans.append(namespace)
        entries.append(row(namespace, registered))
        return scanned

    monkeypatch.setattr(login, "_run", inventory)
    monkeypatch.setattr(login, "qr_login", qr)
    if scanned == registered == 505:
        assert asyncio.run(login.match_or_login(**request_args))[1] == scans[0]
    else:
        with pytest.raises(TdlnError, match="未绑定|未保存"):
            asyncio.run(login.match_or_login(**request_args))
    assert entries == [row("web-login", 209), row(scans[0], registered)]
    assert len(scans) == 1 and scans[0].startswith("tgdl-")


def test_cancel_while_waiting_for_multiple_match_choice(monkeypatch, request_args):
    async def inventory(*args, **kwargs):
        return True, [row("a"), row("b")]

    async def scenario():
        task = asyncio.create_task(login.match_or_login(**request_args))
        while request_args["events"].empty():
            await asyncio.sleep(.01)
        request_args["cancelled"].set()
        with pytest.raises(login.LoginCancelled):
            await task

    monkeypatch.setattr(login, "_run", inventory)
    asyncio.run(asyncio.wait_for(scenario(), 5))


def test_disconnected_desktop_does_not_start_tdln_or_create_state(request_args, tmp_path):
    request_args.update(client=None, data=tmp_path / "not-created")
    with pytest.raises(TdlnError, match="桌面版当前账号未连接"):
        asyncio.run(login.match_or_login(**request_args))
    assert not request_args["data"].exists() and request_args["events"].empty()


def qr_fixture():
    import qrcode

    # Use a synthetic, non-authentic payload. Verify each pixel against the
    # original modules, including half blocks and the quiet zone.
    qr = qrcode.QRCode(border=4)
    qr.add_data("test QR transport; not a Telegram session")
    qr.make()
    matrix = qr.get_matrix()
    bits = {(False, False): " ", (True, False): "▀", (False, True): "▄", (True, True): "█"}
    blank = [False] * len(matrix)
    rows = ["".join(bits[a, b] for a, b in zip(matrix[n], matrix[n + 1] if n + 1 < len(matrix) else blank))
            for n in range(0, len(matrix), 2)]
    return matrix, rows


def test_qr_parser_chunk_boundaries_utf8_crlf_and_password_prompt():
    matrix, rows = qr_fixture()
    stream = (login._QR_HEADER + "\r\n" + "\r\n".join(rows) + "\r\n"
              + "untrusted output, no display\r\n" + login._PASSWORD).encode()
    parser = login.QrOutput()
    events = [event for byte in stream for event in parser.feed(bytes([byte]))]
    assert events == [("qr", rows), ("password", None)]
    image = login.render_qr(events[0][1])
    size = image.width // len(matrix)
    for y, row_bits in enumerate(matrix):
        for x, bit in enumerate(row_bits):
            assert image.getpixel((x * size, y * size)) == (0 if bit else 255)


@pytest.mark.parametrize("stop", [False, True])
def test_tdln_qr_real_child_cancel_or_password_pipe(monkeypatch, tmp_path, request_args, stop):
    _, rows = qr_fixture()
    wire = (login._QR_HEADER + "\n" + "\n".join(rows) + "\n" + login._PASSWORD).encode()
    shim = tmp_path / "qr subprocess.py"
    shim.write_text(f"""
import json, os, sys
os.write(2, bytes.fromhex({wire.hex()!r}))
if sys.stdin.buffer.readline() != {("sample-pass密码" + chr(10)).encode()!r}:
    raise SystemExit(3)
print(json.dumps({{'namespace':'new-tdln','user_id':505,'method':'qr'}}))
""", encoding="utf8")
    spawn = asyncio.create_subprocess_exec
    processes = []

    async def child(exe, *args, **options):
        assert args == ("--json", "--no-color", "-n", "new-tdln", "login", "-T", "qr")
        process = await spawn(exe, str(shim), **options)
        processes.append(process)
        return process

    async def scenario():
        task = asyncio.create_task(login.qr_login(
            request_args["exe"], request_args["data"], request_args["settings"], "new-tdln",
            request_args["events"], request_args["answers"], request_args["cancelled"], timeout=8,
        ))
        try:
            while request_args["events"].empty():
                await asyncio.sleep(.01)
            assert request_args["events"].get_nowait() == ("qr", rows)
            while request_args["events"].empty():
                await asyncio.sleep(.01)
            assert request_args["events"].get_nowait() == ("password", None)
            if stop:
                request_args["cancelled"].set()
                with pytest.raises(login.LoginCancelled):
                    await task
            else:
                request_args["answers"].put("sample-pass密码")
                assert await task == 505
            assert len(processes) == 1 and processes[0].returncode is not None
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    monkeypatch.setattr(login.asyncio, "create_subprocess_exec", child)
    asyncio.run(asyncio.wait_for(scenario(), 10))


def test_unset_directory_prefers_legacy_existing_state_then_tdln_default(monkeypatch, tmp_path):
    home = tmp_path / "home"
    monkeypatch.setattr(login.Path, "home", lambda: home)
    monkeypatch.delenv("TDLN_DATA_DIR", raising=False)
    session = tmp_path / "desktop" / "tgdl_session"
    assert login.setup_data_dir(None, session) == home / ".tdl-next"
    configured = tmp_path / "from-env"
    monkeypatch.setenv("TDLN_DATA_DIR", str(configured))
    assert login.setup_data_dir(None, session) == configured
    previous = session.parent / "tdln"
    previous.mkdir(parents=True)
    (previous / "tdln.sqlite").touch()
    assert login.setup_data_dir(None, session) == previous
    assert login.setup_data_dir(configured, session) == configured


def test_tk_never_saves_a_failed_or_cancelled_match():
    from concurrent.futures import Future
    from tgdl.tdln_login_dialog import TdlnSetupDialog

    for cancelled in (False, True):
        dialog = object.__new__(TdlnSetupDialog)
        dialog.app = SimpleNamespace(_closing=False)
        dialog.future = Future()
        dialog.future.set_exception(TdlnError("模拟账号不匹配"))
        dialog.events = SimpleQueue()
        dialog.cancelled = threading.Event()
        if cancelled:
            dialog.cancelled.set()
        dialog._hide_qr = lambda: None
        dialog.auth = SimpleNamespace(grid_remove=lambda: None)
        dialog.answer = SimpleNamespace(set=lambda _: None)
        dialog.switch = SimpleNamespace(configure=lambda **_: None)
        dialog._sync = lambda: None
        dialog._save = lambda _: pytest.fail("failed or cancelled login cannot save settings")
        messages = []
        dialog.hint = SimpleNamespace(configure=lambda **kw: messages.append(kw["text"]))
        dialog._destroy = lambda: messages.append("closed")
        dialog._poll()
        assert messages == (["closed"] if cancelled else ["模拟账号不匹配"])


def test_account_list_process_error_does_not_fall_back_to_qr(monkeypatch, request_args):
    async def failed(*args, **kwargs):
        raise TdlnError("cannot open state")

    monkeypatch.setattr(login, "_run", failed)
    with pytest.raises(TdlnError, match="cannot open state"):
        asyncio.run(login.match_or_login(**request_args))
    assert request_args["events"].empty()
