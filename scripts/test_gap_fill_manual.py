# scripts/test_gap_fill_manual.py
"""
Manual tests for data/transforms/gap_fill.py

Run (from repo root):
  python scripts/test_gap_fill_manual.py

Covers:
- basic no-gap streaming
- small gap fill (<= threshold) with correct synthetic bars
- large gap (> threshold) => no fill + session_start tagging on next real bar
- gap not multiple of timeframe step => raises ValueError
- multi-symbol stream => raises ValueError
- mixed timeframe stream => raises ValueError
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

# Ensure repo root is on sys.path
REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from data.transforms.gap_fill import gap_fill_bars, gap_fill_iter  # noqa: E402
from data.types import Bar  # noqa: E402
from data.timeframe import TF_1M, TF_5M  # noqa: E402


def _assert(cond: bool, msg: str) -> None:
    if not cond:
        raise AssertionError(msg)


def _assert_raises(exc_type, fn, *args, **kwargs) -> None:
    try:
        fn(*args, **kwargs)
    except exc_type:
        return
    except Exception as e:
        raise AssertionError(f"Expected {exc_type.__name__}, got {type(e).__name__}: {e}") from e
    raise AssertionError(f"Expected {exc_type.__name__} to be raised, but nothing was raised.")


def _bar(sym: str, ts: datetime, px: float, vol: int = 1, *, session_start: bool = False, tf=TF_1M) -> Bar:
    return Bar(
        symbol=sym,
        ts_event=ts,
        open=px,
        high=px,
        low=px,
        close=px,
        volume=vol,
        timeframe=tf,
        session_start=session_start,
    )


def test_no_gap() -> None:
    print("== no gap ==")
    t0 = datetime(2024, 1, 1, 9, 30)
    bars = [
        _bar("ESH4", t0, 100, 10),
        _bar("ESH4", t0 + timedelta(minutes=1), 101, 11),
        _bar("ESH4", t0 + timedelta(minutes=2), 102, 12),
    ]
    
    out = gap_fill_bars(bars, gap_threshold_minutes=30)
    _assert(len(out) == 3, "Expected no synthetic bars when no gaps.")
    _assert([b.ts_event for b in out] == [b.ts_event for b in bars], "Timestamps should match input.")
    _assert(all(b.volume > 0 for b in out), "No-trade bars should not appear here.")
    print("OK")


def test_small_gap_fill() -> None:
    print("== small gap fill (<= threshold) ==")
    t0 = datetime(2024, 1, 1, 9, 30)
    # gap from 09:30 to 09:35 => fill 09:31..09:34 (4 bars)
    bars = [
        _bar("ESH4", t0, 100, 10),
        _bar("ESH4", t0 + timedelta(minutes=5), 105, 15),
    ]
    print("DEBUG prev.close:", bars[0].close, type(bars[0].close))
    print("DEBUG prev.low/high/open/close:", bars[0].low, bars[0].high, bars[0].open, bars[0].close)

    out = gap_fill_bars(bars, gap_threshold_minutes=30)
    _assert(len(out) == 2 + 4, f"Expected 6 bars total, got {len(out)}")

    # Check fill timestamps
    expected_ts = [t0 + timedelta(minutes=i) for i in range(0, 6)]
    _assert([b.ts_event for b in out] == expected_ts, "Filled timestamps incorrect.")

    # Check synthetic bars OHLC=prev.close and vol=0
    prev_close = 100.0
    for i in range(1, 5):
        b = out[i]
        _assert(b.volume == 0, "Synthetic no-trade bar must have volume=0.")
        _assert(float(b.open) == prev_close, "Synthetic open must equal prev.close.")
        _assert(float(b.high) == prev_close, "Synthetic high must equal prev.close.")
        _assert(float(b.low) == prev_close, "Synthetic low must equal prev.close.")
        _assert(float(b.close) == prev_close, "Synthetic close must equal prev.close.")
        _assert(b.session_start is False, "Synthetic bars should not be session_start.")
    print("OK")


def test_large_gap_boundary() -> None:
    print("== large gap (> threshold) boundary tagging ==")
    t0 = datetime(2024, 1, 1, 9, 30)
    # gap 40 minutes > threshold=30 => no fills, cur should be session_start True
    bars = [
        _bar("ESH4", t0, 100, 10),
        _bar("ESH4", t0 + timedelta(minutes=40), 140, 20, session_start=False),
    ]
    out = gap_fill_bars(bars, gap_threshold_minutes=30)
    _assert(len(out) == 2, "Expected no fill across large gaps.")
    _assert(out[1].session_start is True, "Next real bar after boundary must be tagged session_start=True.")
    print("OK")


def test_gap_not_multiple_of_step_raises() -> None:
    print("== gap not multiple of step raises ==")
    t0 = datetime(2024, 1, 1, 9, 30)
    # 90 seconds gap is not multiple of 60s? It is (90%60 !=0) -> raises
    bars = [
        _bar("ESH4", t0, 100, 10),
        _bar("ESH4", t0 + timedelta(seconds=90), 101, 10),
    ]
    _assert_raises(ValueError, gap_fill_bars, bars, gap_threshold_minutes=30)
    print("OK")


def test_multi_symbol_stream_raises() -> None:
    print("== multi-symbol stream raises ==")
    t0 = datetime(2024, 1, 1, 9, 30)
    bars = [
        _bar("ESH4", t0, 100, 10),
        _bar("CLH4", t0 + timedelta(minutes=1), 80, 5),
    ]
    _assert_raises(ValueError, gap_fill_bars, bars, gap_threshold_minutes=30)
    print("OK")


def test_mixed_timeframe_stream_raises() -> None:
    print("== mixed timeframe stream raises ==")
    t0 = datetime(2024, 1, 1, 9, 30)
    bars = [
        _bar("ESH4", t0, 100, 10, tf=TF_1M),
        _bar("ESH4", t0 + timedelta(minutes=5), 105, 10, tf=TF_5M),
    ]
    _assert_raises(ValueError, gap_fill_bars, bars, gap_threshold_minutes=30)
    print("OK")


def test_iter_interface_matches_list() -> None:
    print("== iter interface ==")
    t0 = datetime(2024, 1, 1, 9, 30)
    bars = [
        _bar("ESH4", t0, 100, 10),
        _bar("ESH4", t0 + timedelta(minutes=3), 103, 10),
    ]
    out_list = gap_fill_bars(bars, gap_threshold_minutes=30)
    out_iter = list(gap_fill_iter(bars, gap_threshold_minutes=30))
    _assert([b.ts_event for b in out_list] == [b.ts_event for b in out_iter], "iter and list outputs differ.")
    print("OK")


def main() -> None:
    test_no_gap()
    test_small_gap_fill()
    test_large_gap_boundary()
    test_gap_not_multiple_of_step_raises()
    test_multi_symbol_stream_raises()
    test_mixed_timeframe_stream_raises()
    test_iter_interface_matches_list()

    print("\nAll gap_fill manual tests passed ✅")


if __name__ == "__main__":
    main()
