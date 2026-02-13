# data/transforms/gap_fill.py
from __future__ import annotations

from dataclasses import replace
from datetime import timedelta
from typing import Iterable, Iterator, List, Optional

from data.types import Bar
from data.timeframe import Timeframe


DEFAULT_GAP_THRESHOLD_MINUTES = 30


def _tf_seconds(tf: Timeframe) -> int:
    """
    Only supports fixed-size intraday timeframes for gap fill.
    For your current system, we expect base_timeframe == 1m.
    """
    s = tf.approx_seconds()
    if s is None:
        raise ValueError("gap_fill does not support month-based timeframes.")
    return s


def _make_no_trade_bar(prev: Bar, ts_event) -> Bar:
    """
    Create a synthetic bar representing a no-trade minute.
    OHLC = prev.close, volume=0.
    """
    px = float(prev.close)
    if px != px or px == float("inf") or px == float("-inf"):
        raise ValueError(
            f"Cannot gap-fill because prev.close is non-finite: {prev.close} "
            f"(symbol={prev.symbol}, ts_event={prev.ts_event})"
        )
    return Bar(
        symbol=prev.symbol,
        ts_event=ts_event,
        open=px,
        high=px,
        low=px,
        close=px,
        volume=0,
        timeframe=prev.timeframe,
        session_start=False,  # filled bars are not session starts
    )


def gap_fill_iter(
    bars: Iterable[Bar],
    *,
    gap_threshold_minutes: int = DEFAULT_GAP_THRESHOLD_MINUTES,
) -> Iterator[Bar]:
    """
    Yield bars with missing intraday bars filled using NO_TRADE_BAR logic.

    Rules:
    - Works for fixed-size intraday bars (expected 1m base bars).
    - For consecutive bars prev -> cur:
        expected_step = timeframe seconds (e.g., 60 for 1m)
        gap = cur.ts_event - prev.ts_event

      If gap <= expected_step: emit cur normally.
      If gap is multiple steps and (gap_minutes <= threshold): fill missing bars.
      If gap_minutes > threshold: treat as session boundary:
          - do NOT fill anything
          - tag cur as session_start=True

    Notes:
    - Assumes incoming bars are sorted by ts_event ascending.
    - Does not attempt to reorder or deduplicate.
    """
    if not isinstance(gap_threshold_minutes, int) or gap_threshold_minutes <= 0:
        raise ValueError("gap_threshold_minutes must be a positive integer.")

    prev: Optional[Bar] = None
    threshold = timedelta(minutes=gap_threshold_minutes)

    for cur in bars:
        if prev is None:
            # first bar in stream
            # keep whatever session_start currently is (usually False)
            yield cur
            prev = cur
            continue

        if str(cur.timeframe) != str(prev.timeframe):
            raise ValueError(
                f"gap_fill requires consistent timeframe. Got prev={prev.timeframe}, cur={cur.timeframe}."
            )
        if cur.symbol != prev.symbol:
            # gap fill is per symbol stream. If you pass multi-symbol mixed bars,
            # that should be handled per-symbol above this transform.
            raise ValueError(
                f"gap_fill expects a single symbol stream. Got prev={prev.symbol}, cur={cur.symbol}."
            )

        step_seconds = _tf_seconds(cur.timeframe)
        step = timedelta(seconds=step_seconds)

        if cur.ts_event < prev.ts_event:
            raise ValueError("Bars must be in non-decreasing ts_event order.")

        gap = cur.ts_event - prev.ts_event

        # Same timestamp or next expected bar: emit as-is
        if gap <= step:
            yield cur
            prev = cur
            continue

        

        # If huge gap -> session boundary: do not fill; tag next real bar
        if gap > threshold:
            if not cur.session_start:
                cur = replace(cur, session_start=True)
            yield cur
            prev = cur
            continue

        # Otherwise fill missing bars if the gap aligns to steps.
        # Example: prev at 10:00, cur at 10:05, step=1m -> fill 10:01..10:04
        # If it doesn't align (weird timestamps), we still fill floor steps and then emit cur,
        # but we enforce that gaps are step-multiples to avoid silent mistakes.
        if gap.total_seconds() % step_seconds != 0:
            raise ValueError(
                f"Gap {gap} is not an integer multiple of timeframe step {step_seconds}s "
                f"between {prev.ts_event} and {cur.ts_event}."
            )

        missing_steps = int(gap.total_seconds() // step_seconds) - 1
        for i in range(1, missing_steps + 1):
            ts_fill = prev.ts_event + step * i
            yield _make_no_trade_bar(prev, ts_fill)

        yield cur
        prev = cur


def gap_fill_bars(
    bars: List[Bar],
    *,
    gap_threshold_minutes: int = DEFAULT_GAP_THRESHOLD_MINUTES,
) -> List[Bar]:
    """
    Convenience wrapper for batch usage.
    """
    return list(gap_fill_iter(bars, gap_threshold_minutes=gap_threshold_minutes))



