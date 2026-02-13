# scripts/test_types_manual.py
"""
Manual smoke tests for data/types.py

Run (from repo root):
  python scripts/test_types_manual.py
"""

from __future__ import annotations

import sys
from datetime import datetime, time as dtime
from pathlib import Path

# Ensure repo root is on sys.path (works even if run from elsewhere)
REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from data.timeframe import parse_timeframe  # noqa: E402
from data.types import Bar, DateRange, EndOfData, HistoryRequest, WindowSpec  # noqa: E402


def _assert_raises(exc_type, fn, *args, **kwargs) -> None:
    try:
        fn(*args, **kwargs)
    except exc_type:
        return
    except Exception as e:
        raise AssertionError(f"Expected {exc_type.__name__}, got {type(e).__name__}: {e}") from e
    raise AssertionError(f"Expected {exc_type.__name__} to be raised, but nothing was raised.")


def test_window_spec() -> None:
    print("== WindowSpec ==")
    w1 = WindowSpec(start_time=dtime(9, 45), end_time=dtime(15, 30))
    assert not w1.is_overnight()
    assert w1.contains(dtime(9, 45))
    assert w1.contains(dtime(12, 0))
    assert w1.contains(dtime(15, 30))
    assert not w1.contains(dtime(9, 44))
    assert not w1.contains(dtime(15, 31))
    print("Non-overnight window OK")

    w2 = WindowSpec(start_time=dtime(18, 0), end_time=dtime(17, 0))
    assert w2.is_overnight()
    assert w2.contains(dtime(18, 0))
    assert w2.contains(dtime(23, 59))
    assert w2.contains(dtime(0, 0))
    assert w2.contains(dtime(16, 59))
    assert w2.contains(dtime(17, 0))
    assert not w2.contains(dtime(17, 1))
    print("Overnight window OK")


def test_date_range() -> None:
    print("\n== DateRange ==")
    dr = DateRange(
        start=datetime(2024, 1, 1, 0, 0),
        end=datetime(2024, 1, 2, 0, 0),
    )
    assert dr.start < dr.end
    _assert_raises(ValueError, DateRange, datetime(2024, 1, 2), datetime(2024, 1, 1))
    print("DateRange OK")


def test_bar() -> None:
    print("\n== Bar ==")
    tf = parse_timeframe("1min")
    b = Bar(
        symbol="ESH6",
        ts_event=datetime(2024, 1, 2, 9, 30),
        open=100.0,
        high=101.0,
        low=99.5,
        close=100.5,
        volume=1234.0,
        timeframe=tf,
    )
    assert b.symbol == "ESH6"
    assert str(b.timeframe) == "1m"
    print("Valid Bar OK")

    print("Bar validation checks (should raise ValueError):")
    _assert_raises(ValueError, Bar, "", datetime(2024, 1, 2, 9, 30), 1, 1, 1, 1, 1, tf)
    _assert_raises(ValueError, Bar, "ESH6", datetime(2024, 1, 2, 9, 30), 1, 0.5, 2, 1, 1, tf)  # high < low
    _assert_raises(ValueError, Bar, "ESH6", datetime(2024, 1, 2, 9, 30), 10, 9, 8, 8.5, 1, tf)  # open > high
    _assert_raises(ValueError, Bar, "ESH6", datetime(2024, 1, 2, 9, 30), 8.5, 9, 8, 10, 1, tf)  # close > high
    _assert_raises(ValueError, Bar, "ESH6", datetime(2024, 1, 2, 9, 30), 8.5, 9, 8, 8.5, -1, tf)  # negative vol
    print("Bar invalid cases OK")


def test_history_request() -> None:
    print("\n== HistoryRequest ==")
    tf = parse_timeframe("1min")

    # Range mode
    hr_range = HistoryRequest(
        symbol="ESH6",
        timeframe=tf,
        start_ts=datetime(2024, 1, 2, 9, 30),
        end_ts=datetime(2024, 1, 2, 10, 0),
    )
    assert hr_range.start_ts is not None and hr_range.end_ts is not None
    assert hr_range.last_n is None
    print("HistoryRequest range mode OK")

    # Tail mode
    hr_tail = HistoryRequest(
        symbol="ESH6",
        timeframe=tf,
        last_n=200,
        asof_ts=datetime(2024, 1, 2, 12, 0),
    )
    assert hr_tail.last_n == 200
    assert hr_tail.asof_ts is not None
    print("HistoryRequest tail mode OK")

    print("HistoryRequest invalid cases (should raise ValueError):")
    # neither mode
    _assert_raises(ValueError, HistoryRequest, "ESH6", tf)
    # both modes
    _assert_raises(
        ValueError,
        HistoryRequest,
        "ESH6",
        tf,
        start_ts=datetime(2024, 1, 2, 9, 30),
        end_ts=datetime(2024, 1, 2, 10, 0),
        last_n=10,
    )
    # incomplete range
    _assert_raises(ValueError, HistoryRequest, "ESH6", tf, start_ts=datetime(2024, 1, 2, 9, 30))
    # bad range ordering
    _assert_raises(
        ValueError,
        HistoryRequest,
        "ESH6",
        tf,
        start_ts=datetime(2024, 1, 2, 10, 0),
        end_ts=datetime(2024, 1, 2, 9, 30),
    )
    # bad last_n
    _assert_raises(ValueError, HistoryRequest, "ESH6", tf, last_n=0)
    _assert_raises(ValueError, HistoryRequest, "ESH6", tf, last_n=-5)
    print("HistoryRequest invalid cases OK")


def test_end_of_data() -> None:
    print("\n== EndOfData ==")
    _assert_raises(EndOfData, (_raise_end_of_data))
    print("EndOfData OK")


def _raise_end_of_data() -> None:
    raise EndOfData("No more bars")


def main() -> None:
    test_window_spec()
    test_date_range()
    test_bar()
    test_history_request()
    test_end_of_data()
    print("\nAll manual tests passed ✅")


if __name__ == "__main__":
    main()
