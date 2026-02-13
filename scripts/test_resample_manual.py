# scripts/test_resample_manual.py
"""
Manual tests for data/transforms/resample.py

Run (from repo root):
  python scripts/test_resample_manual.py

Covers:
- Basic 1m -> 5m resample
- No-trade bars included in same bucket (volume=0)
- Leftover partial bucket is emitted WITHOUT padding
- Session boundary (session_start=True) flushes bucket and prevents spanning
- Single-symbol and constant-timeframe enforcement
- Invalid timeframe ratio enforcement
"""

from __future__ import annotations

import sys
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import List

# Ensure repo root is on sys.path
REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from data.transforms.resample import resample_bars, resample_iter  # noqa: E402
from data.types import Bar  # noqa: E402
from data.timeframe import TF_1M, TF_5M, TF_15M, TF_1H  # noqa: E402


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


def _bar(symbol: str, ts: datetime, px: float, vol: int, *, tf=TF_1M, session_start: bool = False) -> Bar:
    # Keep OHLC consistent and simple.
    return Bar(
        symbol=symbol,
        ts_event=ts,
        open=px,
        high=px,
        low=px,
        close=px,
        volume=vol,
        timeframe=tf,
        session_start=session_start,
    )


def test_basic_1m_to_5m() -> None:
    print("== basic 1m -> 5m ==")
    t0 = datetime(2024, 1, 1, 9, 30)
    bars = [_bar("ES", t0 + timedelta(minutes=i), 100 + i, 1) for i in range(10)]  # 10 mins => 2 buckets

    out = resample_bars(bars, target_timeframe=TF_5M)
    _assert(len(out) == 2, f"Expected 2 bars, got {len(out)}")

    # First bucket: mins 0..4
    b0 = out[0]
    _assert(b0.ts_event == t0, "5m bar ts_event must equal first bar in bucket")
    _assert(b0.open == 100, "open should be first open")
    _assert(b0.close == 104, "close should be last close")
    _assert(b0.high == 104, "high should be max")
    _assert(b0.low == 100, "low should be min")
    _assert(b0.volume == 5, "volume should be summed")

    # Second bucket: mins 5..9
    b1 = out[1]
    _assert(b1.ts_event == t0 + timedelta(minutes=5), "bucket 2 ts_event mismatch")
    _assert(b1.open == 105, "bucket 2 open mismatch")
    _assert(b1.close == 109, "bucket 2 close mismatch")
    _assert(b1.high == 109 and b1.low == 105, "bucket 2 high/low mismatch")
    _assert(b1.volume == 5, "bucket 2 volume mismatch")
    _assert(str(b1.timeframe) == str(TF_5M), "output timeframe must be target_timeframe")
    print("OK")


def test_no_trade_in_bucket() -> None:
    print("== no-trade bar inside bucket ==")
    t0 = datetime(2024, 1, 1, 9, 30)
    bars = [
        _bar("ES", t0 + timedelta(minutes=0), 100, 10),
        _bar("ES", t0 + timedelta(minutes=1), 101, 10),
        _bar("ES", t0 + timedelta(minutes=2), 102, 10),
        _bar("ES", t0 + timedelta(minutes=3), 102, 0),   # no-trade bar
        _bar("ES", t0 + timedelta(minutes=4), 103, 10),
    ]
    out = resample_bars(bars, target_timeframe=TF_5M)
    _assert(len(out) == 1, f"Expected 1 bar, got {len(out)}")

    r = out[0]
    _assert(r.open == 100, "open mismatch")
    _assert(r.close == 103, "close mismatch")
    _assert(r.high == 103 and r.low == 100, "high/low mismatch")
    _assert(r.volume == 40, "volume should sum (no-trade contributes 0)")
    print("OK")


def test_leftover_partial_bucket_no_padding() -> None:
    print("== leftover partial bucket (no padding) ==")
    t0 = datetime(2024, 1, 1, 9, 30)
    # 12 minutes => 5m buckets => 2 full (10) + 1 partial (2)
    bars = [_bar("ES", t0 + timedelta(minutes=i), 200 + i, 1) for i in range(12)]
    out = resample_bars(bars, target_timeframe=TF_5M)
    _assert(len(out) == 3, f"Expected 3 bars (2 full + 1 partial), got {len(out)}")

    # Partial bucket should be based only on last 2 bars (mins 10,11)
    p = out[2]
    _assert(p.ts_event == t0 + timedelta(minutes=10), "partial ts_event should be first leftover bar")
    _assert(p.open == 210, "partial open mismatch")
    _assert(p.close == 211, "partial close mismatch")
    _assert(p.high == 211 and p.low == 210, "partial high/low mismatch")
    _assert(p.volume == 2, "partial volume should sum only leftover bars (no padding)")
    print("OK")


def test_session_boundary_flushes_bucket() -> None:
    print("== session boundary flush ==")
    t0 = datetime(2024, 1, 1, 9, 30)
    # Build 7 bars. Mark the 4th as session_start, so:
    # - bucket collects bars 0..2 (3 bars) then sees boundary at 3 => flush partial
    # - new bucket starts at 3, then collects 3..6 (4 bars) => end => flush partial
    bars: List[Bar] = []
    for i in range(7):
        bars.append(_bar("ES", t0 + timedelta(minutes=i), 300 + i, 1, session_start=(i == 3)))

    out = resample_bars(bars, target_timeframe=TF_5M)
    _assert(len(out) == 2, f"Expected 2 output bars due to boundary flush, got {len(out)}")

    a, b = out[0], out[1]
    _assert(a.ts_event == t0, "first output ts mismatch")
    _assert(a.open == 300 and a.close == 302, "first output OHLC mismatch (partial of 3 bars)")
    _assert(a.volume == 3, "first output volume mismatch")

    _assert(b.ts_event == t0 + timedelta(minutes=3), "second output ts mismatch")
    _assert(b.open == 303 and b.close == 306, "second output OHLC mismatch")
    _assert(b.volume == 4, "second output volume mismatch")
    _assert(b.session_start is True, "second output should carry session_start from first bar in its bucket")
    print("OK")


def test_mixed_symbol_rejected() -> None:
    print("== mixed symbol rejected ==")
    t0 = datetime(2024, 1, 1, 9, 30)
    bars = [
        _bar("ES", t0, 1, 1),
        _bar("CL", t0 + timedelta(minutes=1), 2, 2),
    ]
    _assert_raises(ValueError, resample_bars, bars, target_timeframe=TF_5M)
    print("OK")


def test_mixed_timeframe_rejected() -> None:
    print("== mixed timeframe rejected ==")
    t0 = datetime(2024, 1, 1, 9, 30)
    bars = [
        _bar("ES", t0, 1, 1, tf=TF_1M),
        _bar("ES", t0 + timedelta(minutes=1), 2, 2, tf=TF_5M),  # wrong base
    ]
    _assert_raises(ValueError, resample_bars, bars, target_timeframe=TF_5M)
    print("OK")


def test_invalid_ratio_rejected() -> None:
    print("== invalid ratio rejected ==")
    t0 = datetime(2024, 1, 1, 9, 30)

    # Create 5m bars (base)
    bars = [_bar("ES", t0 + timedelta(minutes=5*i), 1 + i, 1, tf=TF_5M) for i in range(3)]

    # Target 7m is NOT a multiple of 5m => should raise
    from data.timeframe import Timeframe
    TF_7M = Timeframe(7, "m")

    _assert_raises(ValueError, resample_bars, bars, target_timeframe=TF_7M)
    print("OK")



def main() -> None:
    test_basic_1m_to_5m()
    test_no_trade_in_bucket()
    test_leftover_partial_bucket_no_padding()
    test_session_boundary_flushes_bucket()
    test_mixed_symbol_rejected()
    test_mixed_timeframe_rejected()
    test_invalid_ratio_rejected()
    print("\nAll resample manual tests passed ✅")


if __name__ == "__main__":
    main()
