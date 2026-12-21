import time


def now_ms() -> int:
    """Milliseconds from a monotonic clock: it never jumps, so use it for durations and deadlines."""
    return int(time.monotonic() * 1000)