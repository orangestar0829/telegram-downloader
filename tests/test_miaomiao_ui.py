"""Exercise the account-bound dialog offline; never open a real Telegram session."""
from concurrent.futures import Future
from threading import Event, Thread
from unittest.mock import Mock

import pytest

from tests.test_gui_smoke import _descendants, _tk_root
from tgdl.miaomiao_bot import Catalog, Folder, Item, Manifest
from tgdl.miaomiao_ui import MiaomiaoDialog


FOLDERS = (Folder(1, "植物", 8, 1), Folder(12, "风景", 35, 2))
CATALOG = Catalog(70, FOLDERS)
MEDIA = (Item(FOLDERS[1], 301, None, 2048, "video", "lake.mp4", 9901),
         Item(FOLDERS[1], 302, None, None, "photo", "tree.jpg", 9902))
MANIFEST = Manifest(70, MEDIA, 4, (FOLDERS[1],), received=35, filtered_groups=2)


def _done(value):
    future = Future()
    future.set_result(value)
    return future


@pytest.fixture
def dialog():
    """Mock just the widget boundary so state/selection checks run on headless CI."""
    d = object.__new__(MiaomiaoDialog)
    for attr in ("window", "_bot", "_folder", "_words", "_tree", "_status", "_summary",
                 "_identity", "_bot_entry", "_word_entry", "_load", "_trial", "_stop"):
        setattr(d, attr, Mock())
    d._catalog = None
    d.busy = d._closing = False
    d._cancel = Event()
    d._interrupt = Mock()
    d._bot.get.return_value = " @example_bot "
    d._words.get.return_value = "赞助， 广告,赞助"
    d._folder.current.return_value = -1
    d._tree.get_children.return_value = ()
    d._submit = Mock(return_value=_done(CATALOG))
    return d


def test_single_selection_preview_never_submits_for_download(dialog):
    dialog._start("folders")
    action, = dialog._submit.call_args.args
    options = dialog._submit.call_args.kwargs
    assert action == "folders" and options["folders"] == ()
    assert options["expected_bot_id"] is None and options["bot"] == "@example_bot"
    dialog._trial.configure.assert_called_with(state="disabled")
    dialog._start("preview")
    dialog._start("download")
    assert dialog._submit.call_count == 1
    dialog._folder.current.return_value = 1
    dialog._submit.return_value = _done(MANIFEST)
    dialog._start("preview")
    action, = dialog._submit.call_args.args
    options = dialog._submit.call_args.kwargs
    assert action == "preview" and options["folders"] == (FOLDERS[1],)
    assert options["expected_bot_id"] == 70 and options["keywords"] == ("赞助", "广告")
    assert dialog._submit.call_count == 2
    assert dialog._tree.insert.call_count == 2
    assert dialog._tree.insert.call_args.kwargs["values"] == (302, "图片", "tree.jpg", "未知")
    summary = dialog._summary.configure.call_args.kwargs["text"]
    for part in ("35 条消息", "过滤 2 组", "保留 2 个附件", "2.0 KiB", "1 个大小未知"):
        assert part in summary


def test_catalog_numbers_all_44_rows_but_submits_original_page_local_folder(dialog):
    # Even folders with identical names and counts must remain distinguishable.
    folders = tuple(Folder(i % 10 + 1, "同名", 8, i // 10 + 1) for i in range(44))
    dialog._submit.return_value = _done(Catalog(70, folders))
    dialog._start("folders")
    labels = next(call.kwargs["values"] for call in dialog._folder.configure.call_args_list
                  if call.kwargs.get("values"))
    assert labels == tuple(f"{n} · 同名（8 条）" for n in range(1, 45))

    for ordinal in (1, 10, 11, 12, 20, 21, 40, 41, 44):
        index = ordinal - 1
        dialog._folder.current.return_value = index
        dialog._submit.return_value = _done(Manifest(70, (), 0, (folders[index],)))
        dialog._start("preview")
        selected, = dialog._submit.call_args.kwargs["folders"]
        assert selected is folders[index]
        assert (selected.page, selected.number) == (index // 10 + 1, index % 10 + 1)


def test_bad_handle_blank_keywords_and_mismatched_manifest_fail_closed(dialog):
    dialog._bot.get.return_value = "https://example.invalid/?start=abc"
    dialog._start("folders")
    dialog._submit.assert_not_called()
    assert not dialog.busy
    dialog._bot.get.return_value = "@example_bot"
    dialog._start("folders")
    dialog._folder.current.return_value = 1
    dialog._words.get.return_value = "，, "
    dialog._start("preview")
    assert dialog._submit.call_count == 1
    dialog._words.get.return_value = "赞助"
    dialog._submit.return_value = _done(Manifest(71, MEDIA, 0, (FOLDERS[1],)))
    dialog._start("preview")
    dialog._tree.insert.assert_not_called()
    assert "不符" in dialog._status.configure.call_args.kwargs["text"]


@pytest.mark.parametrize("close", [True, False])
def test_worker_progress_and_cancellation_do_not_touch_tk_or_reopen_results(dialog, close):
    future = dialog._submit.return_value = Future()
    dialog._start("folders")
    dialog._start("folders")
    dialog._submit.assert_called_once()
    options = dialog._submit.call_args.kwargs
    before = dialog._status.configure.call_count
    worker = Thread(target=options["status"], args=("目录 2/5",))
    worker.start()
    worker.join()
    assert dialog._status.configure.call_count == before
    _, poll, *args = dialog.window.after.call_args.args
    poll(*args)
    dialog._status.configure.assert_called_with(text="目录 2/5")
    dialog.close() if close else dialog.cancel()
    assert options["cancel"].is_set()
    dialog.cancel()
    dialog._interrupt.assert_called_once_with(options["cancel"])
    future.set_result(CATALOG)
    poll(*args)
    assert not dialog.busy and dialog._catalog is None
    assert dialog.window.destroy.called == close


def test_themed_trial_tk_150_percent_narrow_layout_and_reset():
    _, root = _tk_root()
    try:
        root.tk.call("tk", "scaling", 2.0)  # 144 dpi = Windows 150%.
        submit = Mock(side_effect=[_done(CATALOG), _done(MANIFEST)])
        d = MiaomiaoDialog(root, "测试账号", submit)
        root.update()
        submit.assert_not_called()
        assert d._words.get() == "赞助" and d._trial.instate(("disabled",))
        assert d._trial.cget("style") == "Accent.TButton"
        d._bot.set("@example_bot")
        d._load.invoke()
        assert d._folder.current() == -1 and d._trial.instate(("disabled",))
        d._folder.current(1)
        d._folder.event_generate("<<ComboboxSelected>>")
        root.update()
        d._trial.invoke()
        assert len(d._tree.get_children()) == 2
        width, height = d.window.minsize()
        d.window.geometry(f"{width}x{height}")
        root.update()
        for button in (d._load, d._trial, d._stop):
            assert button.winfo_viewable()
            assert button.winfo_width() >= button.winfo_reqwidth()
            assert button.winfo_rootx() + button.winfo_width() <= d.window.winfo_rootx() + width
            assert button.winfo_rooty() + button.winfo_height() <= d.window.winfo_rooty() + height
        assert all("下载" not in child.cget("text") for child in _descendants(d.window)
                   if child.winfo_class() == "TButton")
        d._words.set("推广")
        assert not d._tree.get_children()
        d._bot.set("@different_bot")
        assert d._catalog is None and not d._folder.get() and d._trial.instate(("disabled",))
        d.close()
    finally:
        root.destroy()
