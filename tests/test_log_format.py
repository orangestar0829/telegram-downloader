from datetime import datetime
from queue import Queue

from tgdl.gui import _QueueWriter
from tgdl.log_format import LogLevel, TimestampedLines


def test_timestamp_each_line_even_when_print_splits_writes():
    formatter = TimestampedLines(lambda: datetime(2026, 11, 19, 15, 4, 9))
    assert formatter.format("Download") == "[2026-11-19 15:04:09] Download"
    assert formatter.format(" started\nNext\n") == " started\n[2026-11-19 15:04:09] Next\n"
    assert formatter.format("Done\n") == "[2026-11-19 15:04:09] Done\n"


def test_stdout_and_stderr_keep_independent_lines_and_severity():
    sink = Queue()
    formatter = TimestampedLines(lambda: datetime(2026, 11, 19, 15, 4, 9))
    stdout = _QueueWriter(sink, formatter)
    stderr = _QueueWriter(sink, formatter, fallback=LogLevel.ERROR)
    stdout.write("partial")
    stderr.write("Traceback (most recent call last):\n")
    stdout.write(" finish\n")
    err, out = sink.get_nowait(), sink.get_nowait()
    assert err.level == LogLevel.ERROR and err.text.endswith("Traceback (most recent call last):\n")
    assert out.level == LogLevel.INFO and out.text.endswith("partial finish\n")
    assert err.text.startswith("[2026-11-19 15:04:09] [账号:")
