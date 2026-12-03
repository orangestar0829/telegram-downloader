"""Directory edits during Telegram authorization apply to the next transfer."""
import asyncio
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest

from tests.test_gui_gallery_cancel import FakeButton
from tests.test_main_account_switch import Var
from tests.test_realtime_lifecycle import GROUP, payload, post, published_photos
from tests.test_saved_session_restore import make_app, write_stub_session
from tgdl import config, gui
from tgdl.account_identity import AccountIdentity
from tgdl.browser import MediaItem


@pytest.mark.parametrize("interactive", [False, True], ids=["restore", "login"])
def test_edit_paths_during_login_saves_photo_in_displayed_directory(tmp_path, monkeypatch, interactive):
    monkeypatch.setenv("TGDL_DATA_DIR", str(tmp_path))
    monkeypatch.setattr(gui, "account_identity", AccountIdentity())
    app, extra = make_app(tmp_path)
    app._view_account_id = "default"
    app.settings = None
    app._client_lock = asyncio.Lock()
    app._refresh_log_accounts = app._set_status = app._log = lambda *_: None
    app.loop = SimpleNamespace(submit=asyncio.create_task)
    app._download_future = None
    app._stop_download = threading.Event()
    app._gallery_entity, app._gallery_title = GROUP, GROUP.title
    app._media_options = lambda: (1, 0, 1)
    app.save_sel_btn = FakeButton()
    old, first, second = (tmp_path / name for name in ("old", "first", "second"))
    path = app._account_registry.env_path("default")
    write_stub_session(app, "default")
    monkeypatch.setattr(config, "ENV_PATH", path)
    config.update_env({
        "api_id": "12", "api_hash": "offline", "download_dir": str(old),
        "temp_download_dir": str(tmp_path / "old-cache"),
    }, path)

    async def run():
        authenticating, authorized = asyncio.Event(), asyncio.Event()
        downloading, finish = asyncio.Event(), asyncio.Event()

        class Client:
            session = SimpleNamespace(auth_key=object())

            def is_connected(self):
                return True

            async def get_me(self):
                authenticating.set()
                await authorized.wait()
                return SimpleNamespace(id=1, first_name="A")

            async def download_media(self, message, *, file, progress_callback):
                if message.id == 1:
                    downloading.set()
                    await finish.wait()
                Path(file).write_bytes(payload(message.id))
                return file

        client = Client()

        def build(settings):
            assert settings.download_dir == old
            return client

        monkeypatch.setattr(gui, "build_client", build)
        auth = (lambda client, phone: client.get_me()) if interactive else None
        login = asyncio.create_task(app._ensure_client(authenticate=auth))
        await asyncio.wait_for(authenticating.wait(), 2)

        def save_directory(directory):
            app.download_dir_var = Var(str(directory))
            app._save_dir_only()
            assert app._current_download_dir() == directory

        def save_photo(mid):
            message = post(mid)
            app.gallery_cells = [(Var(True), MediaItem(message, mid, "photo", message.date))]
            app.on_save_selected()
            return app._download_future

        # Directory picker and Settings can both save before the network replies.
        save_directory(tmp_path / "superseded")
        config.update_env({"temp_download_dir": ""}, path, partial=True)
        save_directory(first)
        # A save in the B account must not redirect A's pending authorization.
        app._view_account_id = extra
        save_directory(tmp_path / "B")
        app._view_account_id = "default"
        authorized.set()
        assert await asyncio.wait_for(login, 2) is client
        assert app.settings.temp_download_dir is None
        saving = save_photo(1)
        try:
            await asyncio.wait_for(downloading.wait(), 3)
            save_directory(second)
        finally:
            finish.set()
            await asyncio.wait_for(saving, 3)
        await asyncio.wait_for(save_photo(2), 3)
        assert [p.read_bytes() for p in published_photos(first)] == [payload(1)]
        assert [p.read_bytes() for p in published_photos(second)] == [payload(2)]
        assert not old.exists()
        assert not (tmp_path / "superseded").exists()
        assert not (tmp_path / "B").exists()

    asyncio.run(run())
