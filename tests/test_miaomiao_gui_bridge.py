import asyncio
from concurrent.futures import Future
from types import SimpleNamespace
import threading
from unittest.mock import AsyncMock, Mock

import pytest

from tgdl.gui import _App


def options(**overrides):
    parts = dict(bot="@test_bot", folders=("one",), keywords=("赞助",),
                 expected_bot_id=70, status=Mock(), cancel=threading.Event())
    parts.update(overrides)
    return parts


def app_for_trial():
    app = _App.__new__(_App)
    app._selected_view_account = Mock(return_value="alpha")
    app._pin_manual_action = Mock(return_value=SimpleNamespace(client=object()))
    app._submit_manual = Mock(return_value=Future())
    app._miaomiao_button = object()
    return app


@pytest.mark.parametrize(("action", "changes"), [
    ("download", {}), ("preview", {"folders": ("one", "two")}),
    ("preview", {"expected_bot_id": None}), ("folders", {}),
])
def test_trials_reject_download_and_more_than_one_folder(action, changes):
    app = app_for_trial()
    with pytest.raises(ValueError, match="试跑只支持"):
        app._submit_miaomiao_trial("alpha", action, **options(**changes)).result()
    app._submit_manual.assert_not_called()


def test_trials_do_not_cross_accounts():
    app = app_for_trial()
    with pytest.raises(ValueError, match="账号已切换"):
        app._submit_miaomiao_trial("beta", "preview", **options()).result()
    app._pin_manual_action.assert_not_called()


def test_approved_single_folder_uses_manual_action_without_transfer(monkeypatch):
    from tgdl import miaomiao_bot

    app = app_for_trial()
    scan = AsyncMock(return_value="manifest")
    monkeypatch.setattr(miaomiao_bot, "scan_folders", scan)
    opts = options()
    assert app._submit_miaomiao_trial("alpha", "preview", **opts) is app._submit_manual.return_value
    (job, button, work), kwargs = app._submit_manual.call_args
    assert button is app._miaomiao_button and kwargs == {"return_result": True}
    assert asyncio.run(work(job.client, None)) == "manifest"
    scan.assert_awaited_once_with(
        job.client, "@test_bot", ("one",), ("赞助",), expected_bot_id=70,
        progress=opts["status"], cancelled=opts["cancel"].is_set,
    )
