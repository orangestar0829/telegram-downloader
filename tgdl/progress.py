"""Small callback-only progress tracker, safe for background asyncio producers."""
from __future__ import annotations

import time
from collections.abc import Callable

# The optional sixth value is a measured bytes/second from an external engine.
ProgressCallback = Callable[..., None]
TDLN_DOWNLOADING = "tdln 下载中"
TDLN_WAITING = "tdln 限流等待"
REFRESH_SECONDS = 0.25


def format_transfer_size(byte_count: int) -> str:
    if byte_count >= 1024 ** 2:
        return f"{byte_count / 1024 ** 2:.1f} MiB"
    if byte_count >= 1024:
        return f"{byte_count / 1024:.1f} KiB"
    return f"{byte_count} B"


def format_transfer_rate(bytes_per_second: float) -> str:
    if bytes_per_second >= 1024 ** 2:
        return f"{bytes_per_second / 1024 ** 2:.2f} MiB/s"
    if bytes_per_second >= 1024:
        return f"{bytes_per_second / 1024:.2f} KiB/s"
    return f"{bytes_per_second:.2f} B/s"


# This observation is only attached to native transfers with known large
# payloads. It does not measure network bytes, a packet RTT, or publication.
NATIVE_TAIL_MIN_BYTES = 16 * 1024 * 1024


class NativeTailObservation:
    def __init__(self, expected_size: int):
        self.expected_size = expected_size
        self.previous = None
        self.below_seen = False
        self.crossed_at = None
        self.crossed_done = None
        self.reset_count = 0
        self.last_reset = "none"
        self.unavailable = False

    def reset(self, reason="explicit") -> None:
        self.previous = None
        self.below_seen = False
        self.crossed_at = None
        self.crossed_done = None
        self.reset_count += 1
        self.last_reset = reason

    def observe(self, status: str, done: int, total: int, now: float, *, sample=True,
                invalid=False) -> None:
        if self.unavailable:
            return
        if invalid or total != self.expected_size or not 0 <= done <= total:
            self.reset("invalid_or_changed_total")
            return
        if self.previous is not None and done < self.previous:
            self.reset("progress_regressed")
        # Preparation, fallback, or waiting UI samples (including initial
        # zeros) are not evidence of real media progress below the threshold.
        if status != "下载中" or not sample:
            return
        self.previous = done
        # Once this file scope has unreliable or restarted progress, a
        # later crossing would hide time spent in the previous tail. Keep
        # counting reset reasons, but never re-establish the estimate here.
        if self.reset_count:
            return
        if done * 100 < total * 97:
            self.below_seen = True
        elif self.below_seen and self.crossed_at is None:
            self.crossed_at = now
            self.crossed_done = done

    def suffix(self, now: float) -> str:
        observed = self.crossed_at
        known = not self.unavailable and not self.reset_count and observed is not None and now >= observed
        seconds = f"{now - observed:.3f}" if known else "unknown"
        done = self.crossed_done if known else "unknown"
        return (f"｜tail97_scope_exit_s={seconds} tail97_cross_done={done}"
                f" tail97_total={self.expected_size} tail97_resets={self.reset_count}"
                f" tail97_last_reset={self.last_reset}")


class TransferProgress:
    def __init__(self, key: str, label: str, callback: ProgressCallback | None):
        self.key = key
        self.label = label
        self.callback = callback
        self.total = 0
        self.done = 0
        self.status = ""
        self.last_emit = 0.0
        self.native_tail: NativeTailObservation | None = None

    def emit(self, status: str, done: int | None = None, total: int | None = None,
             *, force: bool = False, rate: float | None = None):
        if done is not None:
            self.done = max(0, int(done))
        if total is not None and total > 0:
            self.total = int(total)
        status_changed = status != self.status
        self.status = status
        now = time.monotonic()
        if self.native_tail is not None:
            # Keep the display's original conversion/clamp separate from
            # proof of a valid integer progress sample.
            try:
                self.native_tail.observe(
                    status, self.done, self.total, now, sample=done is not None,
                    invalid=((done is not None and (type(done) is not int or done < 0))
                             or (total is not None and (type(total) is not int
                                                         or total != self.native_tail.expected_size))),
                )
            except Exception:
                self.native_tail.unavailable = True
        if self.callback and (force or status_changed or now - self.last_emit >= REFRESH_SECONDS
                              or self.total > 0 and self.done >= self.total):
            self.last_emit = now
            args = (self.key, self.label, self.done, self.total, status)
            if rate is None:
                self.callback(*args)
            else:
                self.callback(*args, rate)

    def reset_native_tail(self, reason: str) -> None:
        if self.native_tail is not None:
            try:
                self.native_tail.reset(reason)
            except Exception:
                self.native_tail.unavailable = True

    def advance(self, amount: int):
        self.emit("下载中", done=self.done + amount)
