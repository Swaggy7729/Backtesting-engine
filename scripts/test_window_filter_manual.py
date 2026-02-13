# scripts/test_window_filter_manual.py
"""
Manual smoke tests for data/transforms/window_filter.py

Run (from repo root):
  python scripts/test_window_filter_manual.py
"""

from __future__ import annotations

import sys
from datetime import datetime, time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from data.config import ET_TIMEZONE  # noqa: E402
from data.timeframe import parse_timeframe  # noqa: E402
from data.transforms.window_filter import filter_bars, is_in_window, should_emit_bar  # noqa: E402
from data.types import Bar, WindowSpec  # noqa: E402


def _assert_raises(exc_type, fn, *args, **kwargs) -> None:
    try:
        fn(*args, **kwargs)
    except exc_type:
        return
    except Exception as e:
        raise AssertionError(f"Expected {exc_type.__name__}, got {type(e).__name__}: {e}") from e
    raise AssertionError(f"Expected {exc_type.__name__} to be raised, but nothing was raised.")


def test_same_day_window() -> None:
    print("== same-day window ==")
    w = WindowSpec(start_time=time(9, 45), end_time=time(15, 30), timezone=ET_TIMEZONE)

    assert is_in_window(datetime(2024, 1, 1, 9, 44), w) is False
    assert is_in_window(datetime(2024, 1, 1, 9, 45), w) is True
    assert is_in_window(datetime(2024, 1, 1, 12, 0), w) is True
    assert is_in_window(datetime(2024, 1, 1, 15, 29), w) is True
    assert is_in_window(datetime(2024, 1, 1, 15, 30), w) is False  # exclusive end

    print("same-day window OK")


def test_overnight_window() -> None:
    print("\n== overnight window ==")
    w = WindowSpec(start_time=time(18, 0), end_time=time(17, 0), timezone=ET_TIMEZONE)

    # Before end (morning) => in-window
    assert is_in_window(datetime(2024, 1, 2, 0, 0), w) is True
    assert is_in_window(datetime(2024, 1, 2, 16, 59), w) is True
    assert is_in_window(datetime(2024, 1, 2, 17, 0), w) is False  # end exclusive

    # Between end and start => out-of-window
    assert is_in_window(datetime(2024, 1, 1, 17, 30), w) is False

    # After start (evening) => in-window
    assert is_in_window(datetime(2024, 1, 1, 18, 0), w) is True
    assert is_in_window(datetime(2024, 1, 1, 23, 59), w) is True

    print("overnight window OK")


def test_full_day_window() -> None:
    print("\n== full-day window (start==end) ==")
    w = WindowSpec(start_time=time(0, 0), end_time=time(0, 0), timezone=ET_TIMEZONE)

    assert is_in_window(datetime(2024, 1, 1, 0, 0), w) is True
    assert is_in_window(datetime(2024, 1, 1, 12, 34), w) is True
    assert is_in_window(datetime(2024, 1, 1, 23, 59), w) is True

    print("full-day window OK")


def test_timezone_validation() -> None:
    print("\n== timezone validation ==")
    w_bad = WindowSpec(start_time=time(9, 45), end_time=time(15, 30), timezone="UTC")
    _assert_raises(ValueError, is_in_window, datetime(2024, 1, 1, 10, 0), w_bad)
    _assert_raises(ValueError, filter_bars, [], w_bad)
    print("timezone validation OK")


def test_filter_bars_and_should_emit_bar() -> None:
    print("\n== filter_bars + should_emit_bar ==")
    tf = parse_timeframe("1min")
    w = WindowSpec(start_time=time(9, 45), end_time=time(9, 47), timezone=ET_TIMEZONE)

    bars = [
        Bar(symbol="ESH6", timeframe=tf, ts_event=datetime(2024, 1, 1, 9, 44), open=1, high=1, low=1, close=1, volume=1),
        Bar(symbol="ESH6", timeframe=tf, ts_event=datetime(2024, 1, 1, 9, 45), open=2, high=2, low=2, close=2, volume=2),
        Bar(symbol="ESH6", timeframe=tf, ts_event=datetime(2024, 1, 1, 9, 46), open=3, high=3, low=3, close=3, volume=3),
        Bar(symbol="ESH6", timeframe=tf, ts_event=datetime(2024, 1, 1, 9, 47), open=4, high=4, low=4, close=4, volume=4),
    ]

    kept = filter_bars(bars, w)
    assert [b.ts_event for b in kept] == [datetime(2024, 1, 1, 9, 45), datetime(2024, 1, 1, 9, 46)]

    assert should_emit_bar(bars[0], w) is False
    assert should_emit_bar(bars[1], w) is True
    assert should_emit_bar(bars[2], w) is True
    assert should_emit_bar(bars[3], w) is False

    print("filter_bars + should_emit_bar OK")


def main() -> None:
    test_same_day_window()
    test_overnight_window()
    test_full_day_window()
    test_timezone_validation()
    test_filter_bars_and_should_emit_bar()
    print("\nAll manual tests passed ✅")


if __name__ == "__main__":
    main()
