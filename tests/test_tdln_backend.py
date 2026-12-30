"""Offline subprocess fixtures: no tdln install, session keys, or Telegram traffic."""
import asyncio
import os
from contextlib import closing
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest
from telethon.tl.types import Document, DocumentAttributeFilename, MessageMediaDocument, PeerChannel

from tgdl import downloader, tdln_backend as tdln
from tgdl.config import Settings, load_settings
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.monitor_flow import MonitorFlow, MonitorPause, SharedSpeedLimiter

PEER, MID, USER = 123, 7, 505
DATA = b"known complete Telegram media bytes"
DATE = datetime(2026, 12, 3, tzinfo=timezone.utc)


def message(doc_id=41):
    return SimpleNamespace(id=MID, peer_id=PeerChannel(PEER), media=MessageMediaDocument(
        document=Document(doc_id, 1, b"ref", DATE, "video/mp4", len(DATA), 4,
                          [DocumentAttributeFilename("clip.mp4")]),
    ))


def fixture(tmp_path):
    dest = tmp_path / "channel" / "videos"
    dest.mkdir(parents=True)
    (tmp_path / "account" / "tdln").mkdir(parents=True)
    settings = Settings(1, "unused", None, tmp_path, session_path=tmp_path / "account" / "tgdl_session",
                        tdln_executable=Path(sys.executable))
    flow = MonitorFlow(MonitorPause(), SharedSpeedLimiter(), lambda: 2)
    msg = message()
    selected = tdln.select_tdln_media(settings, msg, PEER, "default", dest, flow)
    assert selected is not None
    return settings, flow, msg, selected


class Client:
    def __init__(self, latest=None):
        self.latest = latest or message()

    async def get_me(self):
        return SimpleNamespace(id=USER)

    async def get_messages(self, peer, *, ids):
        assert peer.channel_id == PEER and ids == MID
        return self.latest


def bind_child(monkeypatch, tmp_path, *, wrong_account=False, wrong_receipt=False, resumed_bytes=3):
    """Use Python as a stand-in executable while exercising actual pipe/reap code."""
    real_run = tdln._run
    calls = []
    parents = []
    if wrong_account:
        uid = USER + 1
    else:
        uid = USER
    program = tmp_path / "fake tdln.py"
    program.write_text("""
import json, os, pathlib, sys
mode = sys.argv[1]
if mode == "accounts":
    print(json.dumps([{"namespace":"default","user_id":int(sys.argv[2])}]))
else:
    payload = pathlib.Path(sys.argv[2])
    payload.write_bytes(bytes.fromhex(sys.argv[3]))
    result = sys.argv[4] or str(payload.resolve())
    if os.name == "nt" and not sys.argv[4]:
        result = chr(92) * 2 + "?" + chr(92) + result
    print(json.dumps({"completed":[{"destination":result,"total_bytes":payload.stat().st_size,
                                    "resumed_bytes":int(sys.argv[5])}],"failed":[]}))
""", encoding="utf8")

    async def fake(exe, args, env, **kwargs):
        calls.append((args, env))
        if "account" in args:
            child = (str(program), "accounts", str(uid))
        else:
            dest = Path(args[args.index("-d") + 1]) / args[args.index("--template") + 1]
            parents.append(dest.parent)
            assert "--continue" in args and "--skip-same" not in args
            assert f"https://t.me/c/{PEER}/{MID}" in args
            child = (str(program), "download", str(dest), DATA.hex(),
                     str(tmp_path / "not private.mp4") if wrong_receipt else "", str(resumed_bytes))
        return await real_run(exe, child, env, **kwargs)

    monkeypatch.setattr(tdln, "_run", fake)
    return calls, parents


def run_download(history, client, msg, target, settings, flow, account="default", retries=0,
                 *, peer=PEER, kind="video"):
    history.enqueue_media([PendingMedia(peer, MID, "source", kind, "channel", "file")])
    token = history.try_claim(account, peer, MID)
    assert token is not None
    stats = downloader.DownloadStats()
    try:
        path = asyncio.run(downloader._download_with_retry(
            client, msg, target, "file", stats, skip_existing=True, retries=retries,
            history=history, peer_id=peer, account_id=account, claim_token=token,
            monitor_flow=flow, scheduled_tdln_settings=settings,
        ))
        return path, stats
    finally:
        history.release_claim(account, peer, MID, token=token)


def test_scheduled_tdln_publishes_once_into_app_history(monkeypatch, tmp_path):
    settings, flow, msg, job = fixture(tmp_path)
    flow = replace(flow, chunks=lambda: 16, tdln_chunks=lambda: 2)
    calls, parents = bind_child(monkeypatch, tmp_path)
    with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
        path, stats = run_download(history, Client(), msg, job.dest, settings, flow)
        assert path == job.dest / "file.mp4" and path.read_bytes() == DATA
        assert stats.saved == 1 and history.contains(PEER, MID)
        assert history.try_claim("secondary", PEER, MID) is None
    assert parents == [job.directory] and not job.directory.exists()
    assert len(calls) == 2
    args, _ = calls[-1]
    assert args[args.index("-t")+1] == args[args.index("--pool")+1] == "2"


@pytest.mark.parametrize("reused", [0, 3, len(DATA)])
def test_tdln_completion_reports_new_bytes_and_full_task_average(monkeypatch, tmp_path, capsys, reused):
    settings, flow, msg, job = fixture(tmp_path)
    bind_child(monkeypatch, tmp_path, resumed_bytes=reused)
    with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
        path, _ = run_download(history, Client(), msg, job.dest, settings, flow)
        assert path is not None
    line, = (line for line in capsys.readouterr().out.splitlines() if "[下载完成]" in line)
    assert f"已复用 {reused} B" in line
    assert f"本次新增 {len(DATA) - reused} B" in line
    speed = line.split("全程均速 ", 1)[1].split(" | ", 1)[0]
    assert (float(speed.split()[0]) > 0) == (reused < len(DATA))
    assert speed.endswith("/s")


@pytest.mark.parametrize("defect", ["account", "receipt", "edited"])
def test_refuses_wrong_account_output_or_new_media(monkeypatch, tmp_path, defect):
    settings, flow, msg, job = fixture(tmp_path)
    calls, _ = bind_child(monkeypatch, tmp_path, wrong_account=defect == "account",
                          wrong_receipt=defect == "receipt")
    with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
        path, stats = run_download(
            history, Client(message(42) if defect == "edited" else None), msg, job.dest, settings, flow,
        )
        assert path is None and stats.failed == 1 and not history.contains(PEER, MID)
    assert len(calls) == (1 if defect == "account" else 2)
    assert not job.receipt.exists() and not (job.dest / "file.mp4").exists()


def test_verified_stage_survives_interruption_before_publication(monkeypatch, tmp_path):
    settings, flow, msg, job = fixture(tmp_path)
    calls, _ = bind_child(monkeypatch, tmp_path)
    publish = downloader._publish_on_destination

    async def simulated_interrupt(*args, **kwargs):
        raise asyncio.CancelledError

    with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
        monkeypatch.setattr(downloader, "_publish_on_destination", simulated_interrupt)
        with pytest.raises(asyncio.CancelledError):
            run_download(history, Client(), msg, job.dest, settings, flow)
        assert not history.contains(PEER, MID) and job.receipt.is_file()
        assert job.payload.read_bytes() == DATA
        monkeypatch.setattr(downloader, "_publish_on_destination", publish)
        path, stats = run_download(history, Client(), msg, job.dest, settings, flow)
        assert path.read_bytes() == DATA and stats.saved == 1 and history.contains(PEER, MID)
    assert len(calls) == 3  # Second invocation verifies account but doesn't fetch again.
    assert not job.directory.exists()


def test_pause_stops_process_and_reuses_exact_staging_path(monkeypatch, tmp_path):
    settings, flow, msg, job = fixture(tmp_path)
    started = tmp_path / "started"
    partial = tmp_path / "calls"
    program = tmp_path / "pausable child.py"
    program.write_text("""
import json, pathlib, sys, time
started, partial, dest = map(pathlib.Path, sys.argv[1:4])
if not partial.exists():
    partial.write_text(str(dest))
    started.touch()
    time.sleep(99)
else:
    assert partial.read_text() == str(dest)
    dest.write_bytes(bytes.fromhex(sys.argv[4]))
    print(json.dumps({"completed":[{"destination":str(dest),"total_bytes":dest.stat().st_size,
                                    "resumed_bytes":3}],"failed":[]}))
""", encoding="utf8")
    real_run = tdln._run

    async def fake(exe, args, env, **kwargs):
        if "account" in args:
            return True, [{"namespace": "default", "user_id": USER}]
        return await real_run(exe, (str(program), str(started), str(partial), str(job.payload),
                                    DATA.hex()), env, **kwargs)

    async def scenario():
        async with job.staging(lambda: False):
            task = asyncio.create_task(job.download(Client(), msg, flow, lambda: None, lambda *_: None))
            try:
                async def wait_child():
                    while not started.exists():
                        await asyncio.sleep(0.01)
                await asyncio.wait_for(wait_child(), 10)
                flow.pause.pause()
                await asyncio.wait_for(flow.pause.wait_suspended(), 10)
                assert flow.pause.safely_suspended and not job.payload.exists()
                flow.pause.resume()
                assert await asyncio.wait_for(task, 10) == (job.payload, 3)
            finally:
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    monkeypatch.setattr(tdln, "_run", fake)
    asyncio.run(scenario())
    assert job.payload.read_bytes() == DATA


def test_controls_and_account_specific_state(monkeypatch, tmp_path):
    settings, flow, msg, job = fixture(tmp_path)
    monkeypatch.setenv("TDLN_NS", "evil")
    monkeypatch.setenv("TDLN_PROXY", "http://wrong")
    monkeypatch.setenv("HTTP_PROXY", "http://wrong")
    proxy = replace(settings, proxy_host="::1", proxy_port=1080, proxy_username="me+",
                    proxy_password="x@y", session_path=tmp_path / "second" / "tgdl_session")
    secondary = tdln.select_tdln_media(proxy, msg, PEER, "other", job.dest, flow)
    assert secondary.state != job.state and secondary.directory != job.directory
    env = tdln._environment(proxy, secondary.state)
    assert env["TDLN_PROXY"] == "socks5://me%2B:x%40y@[::1]:1080"
    assert "HTTP_PROXY" not in env and "TDLN_NS" not in env
    flow.limiter.bytes_per_second = 100
    with pytest.raises(tdln.TdlnControlsChanged):
        tdln.select_tdln_media(settings, msg, PEER, "default", job.dest, flow)
    flow.limiter.bytes_per_second = 0
    with pytest.raises(tdln.TdlnControlsChanged):
        tdln.select_tdln_media(replace(settings, temp_download_dir=tmp_path), msg, PEER,
                               "default", job.dest, flow)


def test_opt_in_requires_absolute_executable_and_is_per_account(tmp_path):
    env = tmp_path / ".env"
    env.write_text("TELEGRAM_API_ID=1\nTELEGRAM_API_HASH=fake\n", encoding="utf8")
    assert load_settings(env_path=env).tdln_executable is None
    env.write_text(env.read_text() + "TGDL_TDLN_EXE=tdln.exe\n", encoding="utf8")
    with pytest.raises(ValueError, match="绝对路径"):
        load_settings(env_path=env)


def test_child_timeout_and_cancel_reap_the_actual_process(tmp_path):
    script = tmp_path / "slow.py"
    started = tmp_path / "started"
    escaped = tmp_path / "escaped"
    script.write_text(
        "from pathlib import Path\nimport sys, time\nPath(sys.argv[1]).touch()\n"
        "time.sleep(1.5)\nPath(sys.argv[2]).touch()\n", encoding="utf8",
    )

    async def scenario():
        run = (str(script), str(started), str(escaped))
        task = asyncio.create_task(tdln._run(Path(sys.executable), run, None, timeout=10))
        async def wait_until_started():
            while not started.exists():
                await asyncio.sleep(0.01)
        try:
            await asyncio.wait_for(wait_until_started(), 5)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        with pytest.raises(tdln.TdlnError, match="超时"):
            await tdln._run(Path(sys.executable), run, None, timeout=0.1)
        await asyncio.sleep(1.5)
        assert not escaped.exists()

    asyncio.run(scenario())


@pytest.mark.skipif(os.name != "nt", reason="Windows extended-length paths")
def test_tdln_extended_path_alias_for_expected_file(tmp_path):
    path = (tmp_path / "clip.mp4").resolve()
    path.write_bytes(DATA)
    # Rust's std::fs::canonicalize emits the Win32 extended-length form.
    absolute = chr(92) * 2 + "?" + chr(92) + str(path)
    reply = {"completed": [{"destination": absolute, "total_bytes": len(DATA), "resumed_bytes": 0}]}
    assert tdln._result_path(reply, path, len(DATA)) == 0


def test_result_rejects_different_file_with_same_name_and_size(tmp_path):
    expected = tmp_path / "payload.mp4"
    other_dir = tmp_path / "other"
    other_dir.mkdir()
    other = other_dir / expected.name
    expected.write_bytes(DATA)
    other.write_bytes(DATA)
    output = {"completed": [{"destination": str(other), "total_bytes": len(DATA), "resumed_bytes": 0}]}
    with pytest.raises(tdln.TdlnError, match="完成记录"):
        tdln._result_path(output, expected, len(DATA))


def test_reuse_existing_tdln_namespace_without_copying_session(monkeypatch, tmp_path):
    settings, flow, msg, _ = fixture(tmp_path)
    state = tmp_path / "既有 tdln 数据"
    state.mkdir()
    job = tdln.select_tdln_media(
        replace(settings, tdln_data_dir=state, tdln_namespace="saved-account"),
        msg, PEER, "secondary", tmp_path / "channel" / "videos", flow,
    )
    invocations = []

    async def child(exe, args, env, **kwargs):
        assert env["TDLN_DATA_DIR"] == str(state)
        invocations.append(args)
        if "account" in args:
            return True, [{"namespace": "default", "user_id": USER + 1},
                          {"namespace": "saved-account", "user_id": USER}]
        assert args[args.index("-n") + 1] == "saved-account"
        job.payload.write_bytes(DATA)
        return True, {"completed": [{"destination": str(job.payload), "total_bytes": len(DATA),
                                     "resumed_bytes": 0}]}

    monkeypatch.setattr(tdln, "_run", child)
    with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
        path, stats = run_download(history, Client(), msg, job.dest, job.settings, flow, "secondary")
        assert path.read_bytes() == DATA and stats.saved == 1
    assert len(invocations) == 2
    assert not list(state.iterdir())  # The wrapper never imports or copies a session.


def test_default_namespace_match_does_not_authorize_selected_wrong_namespace(monkeypatch, tmp_path):
    settings, flow, msg, job = fixture(tmp_path)

    checks = []

    async def child(exe, args, env, **kwargs):
        assert "account" in args
        checks.append(args)
        return True, [{"namespace": "default", "user_id": USER},
                      {"namespace": "other", "user_id": USER + 1}]

    monkeypatch.setattr(tdln, "_run", child)
    with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
        path, stats = run_download(
            history, Client(), msg, job.dest, replace(settings, tdln_namespace="other"), flow, retries=2,
        )
        assert path is None and stats.failed == 1 and not history.contains(PEER, MID)
        assert stats.backend_setup_error and len(checks) == 1


def test_gui_tdln_config_is_partial_and_scoped_to_selected_account(tmp_path):
    from tgdl.config import read_env_values
    from tgdl.gui import _App

    secondary = tmp_path / "secondary.env"
    secondary.write_text("# keep\nTELEGRAM_API_ID=1\nTELEGRAM_API_HASH=fake\n", encoding="utf8")
    exe = Path(sys.executable)
    warnings = []
    app = SimpleNamespace(
        messagebox=SimpleNamespace(showwarning=lambda *args, **kwargs: warnings.append(args)),
        _refresh_tdln_controls=lambda values: None,
    )
    values = {"tdln_executable": str(exe), "tdln_data_dir": str(tmp_path),
              "tdln_namespace": " account-2 "}
    assert _App._save_tdln_settings(app, secondary, values, None)
    assert not warnings
    loaded = load_settings(env_path=secondary)
    assert loaded.tdln_executable == exe and loaded.tdln_data_dir == tmp_path
    assert loaded.tdln_namespace == "account-2"
    assert secondary.read_text(encoding="utf8").startswith("# keep\n")
    assert read_env_values(secondary)["tdln_namespace"] == "account-2"
    old = secondary.read_bytes()
    assert not _App._save_tdln_settings(app, secondary, {**values, "tdln_namespace": "../other"}, None)
    assert warnings and secondary.read_bytes() == old


@pytest.mark.parametrize(("key", "value", "label"), [
    ("media_speed_kib", "4096", "监控总限速"),
    ("monitor_auto_throttle", "yes", "自动降速降流"),
    ("temp_download_dir", "other-ssd", "SSD 分块临时目录"),
])
def test_enable_gui_refuses_conflicts_without_modifying_account(tmp_path, key, value, label):
    from tgdl.config import update_env
    from tgdl.gui import _App

    env = tmp_path / "account.env"
    update_env({"api_id": "1", "api_hash": "fake", key: value}, env, partial=True)
    saved = env.read_bytes()
    warnings = []
    app = SimpleNamespace(
        messagebox=SimpleNamespace(showwarning=lambda title, msg, **kwargs: warnings.append(msg)),
        _refresh_tdln_controls=lambda _: pytest.fail("blocked settings must not be applied"),
    )
    draft = {"tdln_enabled": "1", "tdln_executable": sys.executable,
             "tdln_data_dir": str(tmp_path), "tdln_namespace": "default"}
    assert not _App._save_tdln_settings(app, env, draft, None)
    assert env.read_bytes() == saved and label in warnings[0]


def test_disable_tdln_keeps_login_and_exe_for_next_enable(tmp_path):
    from tgdl.config import read_env_values, tdln_controls_locked, update_env
    from tgdl.gui import _App

    env = tmp_path / "account.env"
    draft = {"tdln_executable": sys.executable, "tdln_data_dir": str(tmp_path),
             "tdln_namespace": "existing", "api_id": "1", "api_hash": "fake"}
    update_env(draft, env, partial=True)
    assert load_settings(env_path=env).tdln_executable == Path(sys.executable)  # Legacy opt-in.
    assert tdln_controls_locked(read_env_values(env))
    states = []
    app = SimpleNamespace(
        messagebox=SimpleNamespace(showwarning=lambda *args, **kw: pytest.fail(str(args))),
        _refresh_tdln_controls=lambda values: states.append(tdln_controls_locked(values)),
    )
    assert _App._save_tdln_settings(app, env, {"tdln_enabled": "0", "tdln_executable": sys.executable,
                                             "tdln_data_dir": str(tmp_path), "tdln_namespace": "existing"}, None)
    assert states == [False]
    assert load_settings(env_path=env).tdln_executable is None
    saved = read_env_values(env)
    assert saved["tdln_executable"] == sys.executable
    assert saved["tdln_data_dir"] == str(tmp_path) and saved["tdln_namespace"] == "existing"


def test_view_account_refresh_only_locks_incompatible_widgets():
    from tgdl.gui import _App

    def widget():
        options = {}
        return SimpleNamespace(configure=lambda **kw: options.update(kw), options=options)

    speed, throttle, chunks, status = widget(), widget(), widget(), widget()
    app = SimpleNamespace(_tdln_incompatible_widgets=[speed, throttle], _tdln_status=status)
    enabled = {"tdln_enabled": "1", "tdln_executable": sys.executable}
    for account, state in ((enabled, "disabled"), ({"tdln_enabled": "0"}, "normal"),
                           ({**enabled, "media_speed_kib": "4096"}, "normal"),
                           (enabled, "disabled")):
        _App._refresh_tdln_controls(app, account)
        assert speed.options["state"] == throttle.options["state"] == state
    assert "仅定时下载" in status.options["text"]
    assert chunks.options == {}


def test_confirmed_tdln_enable_suspends_and_then_restores_exact_account_values(tmp_path):
    from tgdl.config import read_env_values, tdln_controls_locked, update_env
    from tgdl.gui import _App

    env = tmp_path / "selected.env"
    other = tmp_path / "other.env"
    cache = str(tmp_path / "SSD 临时缓存")
    original = {"media_speed_kib": "4096", "monitor_auto_throttle": "yes", "temp_download_dir": cache}
    update_env({"api_id": "1", "api_hash": "fake", **original}, env, partial=True)
    update_env({"media_speed_kib": "2048"}, other, partial=True)
    states, widget = [], {}
    def var(key):
        return SimpleNamespace(set=lambda value: widget.update({key: value}))
    app = SimpleNamespace(
        _selected_view_account=lambda: "selected",
        messagebox=SimpleNamespace(showwarning=lambda *args, **kwargs: pytest.fail(str(args))),
        _refresh_tdln_controls=lambda values: states.append(tdln_controls_locked(values)),
        media_speed_kib_var=var("speed"), monitor_auto_throttle_var=var("auto"),
        temp_download_dir_var=var("cache"),
    )
    draft = {"tdln_enabled": "1", "tdln_executable": sys.executable,
             "tdln_data_dir": str(tmp_path), "tdln_namespace": "matching"}
    assert _App._save_tdln_settings(app, env, draft, None, confirmed_controls=True)
    active = load_settings(env_path=env)
    assert active.tdln_executable == Path(sys.executable)
    assert not active.monitor_auto_throttle and active.media_speed_kib == 0 and active.temp_download_dir is None
    assert widget == {"speed": "0", "auto": False, "cache": ""}
    assert states == [True] and app._tdln_restart_pending == {"selected"}

    # Editing the engine path/namespace again must not overwrite the original preset with zero.
    assert _App._save_tdln_settings(app, env, draft, None)
    enabled = read_env_values(env)
    assert enabled["tdln_previous_speed"] == "4096" and enabled["tdln_previous_cache"] == cache

    assert _App._save_tdln_settings(app, env, {**draft, "tdln_enabled": "0"}, None)
    restored = read_env_values(env)
    assert {key: restored[key] for key in original} == original
    assert restored["tdln_controls_saved"] == "0" and not restored["tdln_previous_cache"]
    assert load_settings(env_path=env).tdln_executable is None
    assert states == [True, True, False]
    assert widget == {"speed": "4096", "auto": True, "cache": cache}
    assert read_env_values(other)["media_speed_kib"] == "2048"
    assert restored["tdln_namespace"] == "matching"


def test_pending_tdln_settings_prevent_starting_monitor_until_restart():
    from tgdl.gui import _App

    notices = []
    app = SimpleNamespace(_closing=False, _selected_view_account=lambda: "selected",
                          _tdln_restart_pending={"selected"},
                          messagebox=SimpleNamespace(showinfo=lambda title, message: notices.append(title)))
    _App._monitor_start_stop(app)
    assert notices == ["请先重启下载器"]


def photo_message(sizes, *, chat=None, photo_id=44):
    from telethon.tl.types import MessageMediaPhoto, Photo

    return SimpleNamespace(id=MID, peer_id=chat or PeerChannel(PEER),
                           media=MessageMediaPhoto(photo=Photo(photo_id, 1, b"ref", DATE, sizes, 4)))


@pytest.mark.parametrize("media_kind", ["photo", "progressive", "unknown-photo-size", "image-document", "animation"])
def test_all_direct_media_uses_tdln_and_expected_history(monkeypatch, tmp_path, media_kind):
    from telethon.tl.types import PhotoSize, PhotoSizeProgressive, PhotoStrippedSize

    settings, flow, msg, _ = fixture(tmp_path)
    kind, suffix, mime = "photo", ".jpg", "image/jpeg"
    if media_kind == "photo":
        # Telethon would choose by sorted dimensions; tdln loads its last
        # supported Telegram variant, which must control validation.
        msg = photo_message([PhotoSize("a", 200, 200, 3), PhotoSize("b", 10, 10, len(DATA))])
    elif media_kind == "progressive":
        msg = photo_message([PhotoSizeProgressive("x", 10, 10, [3, len(DATA)])])
    elif media_kind == "unknown-photo-size":
        msg = photo_message([PhotoStrippedSize("i", b"abc")])
    elif media_kind == "image-document":
        suffix, mime = ".png", "image/png"
        msg.media.document.mime_type = mime
        msg.media.document.attributes = [DocumentAttributeFilename("image.png")]
    else:
        kind, suffix, mime = "animation", ".gif", "image/gif"
        msg.media.document.mime_type = mime
        msg.media.document.attributes = [DocumentAttributeFilename("anim.gif")]
    dest = tmp_path / "channel" / ("photos" if kind == "photo" else "videos")
    dest.mkdir(exist_ok=True)
    calls, parents = bind_child(monkeypatch, tmp_path)

    class Selected(Client):
        async def download_media(self, *_args, **kwargs):
            pytest.fail("scheduled tdln must not download using Telethon")

    with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
        path, stats = run_download(history, Selected(msg), msg, dest, settings, flow, kind=kind)
        assert path == dest / ("file" + suffix) and path.read_bytes() == DATA
        assert stats.saved == 1 and history.contains(PEER, MID)
        assert history.try_claim("another", PEER, MID) is None
    assert len(calls) == 2 and not parents[0].exists()
    args = calls[1][0]
    assert args[args.index("--mime") + 1] == mime
    if media_kind == "unknown-photo-size":
        assert "--min-size" not in args
    else:
        assert args[args.index("--min-size") + 1] == str(len(DATA))


def test_basic_group_gets_one_signed_manifest(monkeypatch, tmp_path):
    import json
    from telethon.tl.types import PeerChat, PhotoSize

    settings, flow, _, job = fixture(tmp_path)
    msg = photo_message([PhotoSize("x", 10, 10, len(DATA))], chat=PeerChat(PEER))
    dest = job.dest.parent / "photos"
    dest.mkdir()
    stage = tdln.select_tdln_media(settings, msg, -PEER, "default", dest, flow)
    calls = []

    async def child(exe, args, env, **kwargs):
        calls.append(args)
        if "account" in args:
            return True, [{"namespace": "default", "user_id": USER}]
        assert "-u" not in args
        assert json.loads(Path(args[args.index("-f") + 1]).read_text()) == {
            "id": -PEER, "messages": [{"id": MID, "type": "message", "file": "payload.jpg"}],
        }
        stage.payload.write_bytes(DATA)
        return True, {"completed": [{"destination": str(stage.payload), "total_bytes": len(DATA),
                                     "resumed_bytes": 0}]}

    class BasicChat(Client):
        async def get_messages(self, peer, *, ids):
            assert peer == msg.peer_id and ids == MID
            return msg

    monkeypatch.setattr(tdln, "_run", child)
    with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
        path, _ = run_download(history, BasicChat(), msg, dest, settings, flow, peer=-PEER, kind="photo")
        assert path.read_bytes() == DATA and history.contains(-PEER, MID)
        assert not history.contains(PEER, MID)
    assert len(calls) == 2 and not stage.directory.exists()


def test_unsupported_link_preview_is_not_downloaded_or_marked_complete(monkeypatch, tmp_path, capsys):
    from telethon.tl.types import MessageMediaWebPage, WebPageEmpty

    settings, flow, msg, job = fixture(tmp_path)
    msg.media = MessageMediaWebPage(WebPageEmpty(1))

    async def unexpected(*args, **kwargs):
        pytest.fail("unsupported media must not invoke either download engine")

    monkeypatch.setattr(tdln, "_run", unexpected)
    client = Client(msg)
    client.download_media = unexpected
    with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
        path, stats = run_download(history, client, msg, job.dest, settings, flow, retries=2)
        assert path is None and stats.failed == 1 and not history.contains(PEER, MID)
    assert "不支持读取网页预览" in capsys.readouterr().out


@pytest.mark.parametrize("secondary", [False, True])
@pytest.mark.parametrize("retrying", [False, True])
def test_scheduled_dispatcher_passes_photos_to_tdln_for_either_account(monkeypatch, tmp_path, secondary, retrying):
    from tgdl import gui, multi_runtime, realtime
    from tgdl.accounts import Account, AccountRegistry
    from tests.test_realtime_lifecycle import GROUP, PEER as CHANNEL, TARGET, OfflineTelegram, make_app, post
    from tests.test_tdln_batch import batch_paths, task_row
    from tgdl.tdln_batch import TdlnBatches

    async def scenario():
        row = {"target": TARGET, "enabled": True, "peer_id": CHANNEL, "mode": "scheduled", "types": "photo"}
        path = tmp_path / "tgdl_download_history.sqlite3"
        ledger = DownloadHistory(path)
        (tmp_path / "account" / "tdln").mkdir(parents=True)
        ids = [2] if retrying else [2, 3]
        cap = len(ids)
        settings = Settings(1, "fake", None, tmp_path / "files", media_concurrency=cap, media_retries=0,
                            session_path=tmp_path / "account" / "tgdl_session",
                            tdln_executable=Path(sys.executable))
        client = OfflineTelegram({mid: post(mid) for mid in ids})

        async def get_me():
            return SimpleNamespace(id=USER)

        async def resolve(*args, **kwargs):
            return GROUP

        async def get_messages(peer, *, ids):
            assert peer is GROUP or peer == PeerChannel(CHANNEL)
            client.lookups.append(ids)
            return client.server.get(ids)

        client.get_me = get_me
        client.get_messages = get_messages
        calls = []
        account_done, child_done, published = (asyncio.Event() for _ in range(3))
        pending = set(ids)
        loop = asyncio.get_running_loop()
        commit = DownloadHistory.commit_published

        def observe_published(mid):
            pending.discard(mid)
            if not pending:
                published.set()

        def observe_commit(db, job, *args, **kwargs):
            result = commit(db, job, *args, **kwargs)
            if job.peer_id == CHANNEL and job.message_id in ids and result[1] is not None:
                loop.call_soon_threadsafe(observe_published, job.message_id)
            return result

        monkeypatch.setattr(DownloadHistory, "commit_published", observe_commit)

        async def child(exe, args, env, **kwargs):
            calls.append(args)
            if "account" in args:
                account_done.set()
                return True, [{"namespace": "default", "user_id": USER}]
            peer, paths = batch_paths(args)
            assert peer == CHANNEL and set(paths) == set(ids)
            assert args[args.index("-l") + 1] == str(cap)
            completed = []
            for mid, path in paths.items():
                data = f"test-media-{mid}".encode()
                path.write_bytes(data)
                task_row(Path(env["TDLN_DATA_DIR"]), path, peer=peer, mid=mid,
                         identity=client.server[mid].media.photo.id, size=len(data), thumb="x")
                completed.append({"destination": str(path), "total_bytes": len(data), "resumed_bytes": 0})
            child_done.set()
            return True, {"completed": completed}

        monkeypatch.setattr(tdln, "_run", child)
        monkeypatch.setattr(gui, "TdlnBatches", lambda: TdlnBatches(window=.55))
        monkeypatch.setattr(multi_runtime, "TdlnBatches", lambda: TdlnBatches(window=.55))
        monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(path))
        monkeypatch.setattr(gui, "resolve_channel", resolve)
        monkeypatch.setattr(multi_runtime, "resolve_channel", resolve)
        monkeypatch.setattr(realtime, "resolve_realtime_peer", resolve)
        ledger.enqueue_media([PendingMedia(CHANNEL, mid, TARGET, GROUP.title, "photo", f"post{mid}")
                              for mid in ids])
        if retrying:
            token = ledger.try_claim("prior", CHANNEL, 2)
            assert token and ledger.finish_media_timeout("prior", CHANNEL, 2, token=token)
            assert ledger.is_media_alternate(CHANNEL, 2) and not ledger.is_realtime_media(CHANNEL, 2)
        if secondary:
            runtime = multi_runtime.AccountMonitorRuntime(
                Account("secondary", "Secondary"), AccountRegistry(tmp_path), ask=None,
                on_log=lambda *_: None, on_saved=lambda *_: None, on_progress=lambda *_: None,
            )
            runtime.client = client
            assert runtime.start_monitoring()
            runtime.peer_by_target[TARGET] = CHANNEL
            monkeypatch.setattr(runtime, "_channels", lambda: [row])
            worker = asyncio.create_task(runtime._download_loop(settings))
            stop = runtime.stop
        else:
            app = make_app(tmp_path, client, [row])
            app.settings = settings
            app._slots.configure(gui.make_plan([("default", cap, [row])]))
            worker = asyncio.create_task(app._monitor_download_worker(cap, 0, 1))
            def stop():
                app._monitor_active = False
                app._monitor_scan_stop.set()
                app._monitor_download_stop.set()
        try:
            # Bound each intended phase independently instead of charging
            # startup, fake subprocess I/O and the real ledger one budget.
            await asyncio.wait_for(account_done.wait(), 5)
            await asyncio.wait_for(child_done.wait(), 5)
            await asyncio.wait_for(published.wait(), 5)
            assert all(ledger.contains(CHANNEL, mid) for mid in ids)
            events = ledger._connection.execute("""SELECT account_id, source_kind, source_id, message_id,
                engine, saved_bytes, resumed_payload_bytes FROM download_completion_events ORDER BY message_id""").fetchall()
            assert events == [("secondary" if secondary else "default", "scheduled", CHANNEL, mid, "tdln",
                               len(f"test-media-{mid}".encode()), 0) for mid in sorted(ids)]
            assert len(calls) == 2 and not client.downloads
            for mid in ids:
                assert next(settings.download_dir.rglob(f"post{mid}.jpg")).read_bytes() == f"test-media-{mid}".encode()
        finally:
            stop()
            await asyncio.wait_for(worker, 5)
            ledger.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("case", ["login-exit", "dl-exit", "dl-failed", "dl-wait", "dl-storage"])
def test_single_file_exit_distinguishes_account_media_and_wait(tmp_path, monkeypatch, case):
    import time
    from telethon.errors import FloodWaitError
    from tests.test_tdln_batch import task_row

    settings, flow, msg, media = fixture(tmp_path)
    started = []
    real_run = tdln._run

    async def run(exe, args, env, **kw):
        if "account" in args and case != "login-exit":
            return True, [{"namespace": "default", "user_id": USER}]
        if "dl" in args:
            started.append(True)
            if case in ("dl-failed", "dl-storage"):
                task_row(media.state, media.payload, peer=PEER, mid=MID, identity=41,
                         size=len(DATA), state="failed", error="checksum or integrity verification failed: size")
            if case == "dl-storage":
                return await real_run(exe, ("-c", "import sys; sys.exit(5)"), env, timeout=5)
            if case == "dl-wait":
                task_row(media.state, media.payload, peer=PEER, mid=MID, identity=41,
                         size=len(DATA), state="waiting_rate_limit",
                         deadline=time.time_ns() // 1_000_000 + 120_000)
        raise tdln.TdlnCommandError("退出码 4")
    monkeypatch.setattr(tdln, "_run", run)
    with closing(DownloadHistory(tmp_path / "history.db")) as history:
        if case == "dl-wait":
            for _ in range(2):
                with pytest.raises(FloodWaitError) as wait:
                    run_download(history, Client(), msg, media.dest, settings, flow)
                assert 115 <= wait.value.seconds <= 120
            assert started == [True]
        else:
            path, stats = run_download(history, Client(), msg, media.dest, settings, flow)
            assert path is None and stats.failed == (0 if case == "dl-exit" else 1)
            assert bool(stats.media_retry_reason) == (case == "dl-failed")
