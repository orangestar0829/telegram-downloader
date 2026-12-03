"""Transient Windows file sharing must not turn a released marker into a leak."""
import os
import threading
from contextlib import nullcontext
from pathlib import Path

import pytest

from tgdl import publication_marker as markers


def sharing_error(code=32):
    err = PermissionError("simulated Win32 sharing violation")
    err.winerror = code
    return err


@pytest.mark.parametrize("native", [False, pytest.param(True, marks=pytest.mark.skipif(
    os.name != "nt", reason="requires a Windows handle opened without delete sharing",
))], ids=["injected", "windows-handle"])
def test_transient_reader_does_not_strand_marker_or_block_other_cleanup(tmp_path, monkeypatch, native):
    blocked, other = tmp_path / "released", tmp_path / "independent"
    for path in (blocked, other):
        path.touch()
    first_denial, other_deleted, blocked_deleted = (threading.Event() for _ in range(3))
    reader_open = threading.Event()
    reader_open.set()
    unlink = Path.unlink

    def remove(path, *args, **kwargs):
        if path not in (blocked, other):
            return unlink(path, *args, **kwargs)
        try:
            if not native and path == blocked and reader_open.is_set():
                raise sharing_error()
            result = unlink(path, *args, **kwargs)
        except OSError as exc:
            if path == blocked and getattr(exc, "winerror", None) == 32:
                first_denial.set()
            raise
        (other_deleted if path == other else blocked_deleted).set()
        return result

    monkeypatch.setattr(Path, "unlink", remove)
    cleanup = markers._MarkerCleanup(workers=1)
    with (blocked.open("rb") if native else nullcontext()):
        try:
            cleanup.submit(blocked, markers.marker_identity(blocked.stat()))
            assert first_denial.wait(2)
            cleanup.submit(other, markers.marker_identity(other.stat()))
            assert other_deleted.wait(1), "a delayed retry monopolized the only worker"
            assert blocked.exists()
        finally:
            reader_open.clear()
    assert blocked_deleted.wait(2), "marker was never retried after its reader released the handle"


def test_deferred_retry_rechecks_identity_after_sharing_violation(tmp_path, monkeypatch):
    path = tmp_path / "released"
    path.write_bytes(b"old")
    identity = markers.marker_identity(path.stat())
    orig_unlink = Path.unlink
    attempted, allow_return, finished_retry = (threading.Event() for _ in range(3))
    tries = 0
    original_remove = markers._remove_released_marker

    def unlink(p, *a, **kw):
        if p == path and not attempted.is_set():
            attempted.set()
            assert allow_return.wait(3)
            raise sharing_error()
        return orig_unlink(p, *a, **kw)

    def remove(*args):
        nonlocal tries
        tries += 1
        try:
            return original_remove(*args)
        finally:
            if tries == 2:
                finished_retry.set()

    monkeypatch.setattr(markers, "_remove_released_marker", remove)
    monkeypatch.setattr(Path, "unlink", unlink)
    cleanup = markers._MarkerCleanup(workers=1)
    cleanup.submit(path, identity)
    try:
        assert attempted.wait(2)
        path.rename(path.with_name("kept-old-inode"))
        path.write_bytes(b"replacement")
    finally:
        allow_return.set()
    assert finished_retry.wait(2)
    assert path.read_bytes() == b"replacement"


@pytest.mark.parametrize(("code", "expected_attempts"), [(32, 3), (33, 3), (5, 1)])
def test_marker_retries_are_bounded_and_only_for_windows_sharing_denials(
        tmp_path, monkeypatch, code, expected_attempts):
    path = tmp_path / "released"
    path.touch()
    attempts = []
    gave_up = threading.Event()
    original = Path.unlink

    def deny(p, *a, **kw):
        if p == path:
            attempts.append(1)
            raise sharing_error(code)
        return original(p, *a, **kw)

    def log_failure(message, **kwargs):
        if message == "Could not clean up the publication owner marker":
            gave_up.set()

    monkeypatch.setattr(Path, "unlink", deny)
    monkeypatch.setattr(markers, "_RETRY_DELAYS", (0.001, 0.002))
    monkeypatch.setattr(markers._LOG, "warning", log_failure)
    cleanup = markers._MarkerCleanup(workers=1)
    cleanup.submit(path, markers.marker_identity(path.stat()))
    assert gave_up.wait(2)
    assert len(attempts) == expected_attempts and path.exists()
