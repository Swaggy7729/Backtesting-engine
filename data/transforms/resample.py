# data/transforms/resample.py
from __future__ import annotations

from dataclasses import replace
from datetime import datetime
from typing import Iterable, Iterator, List, Optional

from data.types import Bar
from data.timeframe import Timeframe


def _tf_seconds(tf: Timeframe) -> int:
    s = tf.approx_seconds()
    if s is None:
        raise ValueError("resample does not support month-based timeframes.")
    return s


def _validate_timeframes(base_tf: Timeframe, target_tf: Timeframe) -> int:
    base_s = _tf_seconds(base_tf)
    tgt_s = _tf_seconds(target_tf)

    if tgt_s < base_s:
        raise ValueError(f"target_timeframe {target_tf} must be >= base_timeframe {base_tf}.")
    if tgt_s % base_s != 0:
        raise ValueError(f"target_timeframe {target_tf} must be an integer multiple of base_timeframe {base_tf}.")
    return tgt_s // base_s  # bars per bucket


def _aggregate_bucket(bucket: List[Bar], target_tf: Timeframe) -> Bar:
    if not bucket:
        raise ValueError("Internal error: empty bucket cannot be aggregated.")

    first = bucket[0]
    last = bucket[-1]

    o = float(first.open)
    h = max(float(b.high) for b in bucket)
    l = min(float(b.low) for b in bucket)
    c = float(last.close)
    v = int(sum(int(b.volume) for b in bucket))

    # session_start: carry from the first bar of the bucket
    return Bar(
        symbol=first.symbol,
        ts_event=first.ts_event,
        open=o,
        high=h,
        low=l,
        close=c,
        volume=v,
        timeframe=target_tf,
        session_start=bool(first.session_start),
    )


def resample_iter(
    bars: Iterable[Bar],
    *,
    target_timeframe: Timeframe,
) -> Iterator[Bar]:
    """
    Resample a *single-symbol*, *single-base-timeframe* stream into target_timeframe.

    Key rules (as you requested):
    - Group by consecutive bars: bucket_size = target/base.
    - If leftover bars remain at the end (e.g., 102 mins into 5-min):
        emit one final partial bar from the remaining minutes (NO padding / NO no-trade bars).
    - Do NOT aggregate across session boundaries:
        if an incoming bar has session_start=True, flush current bucket (if any),
        and start a new bucket at that bar.
    - Output ts_event = first bar's ts_event in the bucket.
    - OHLCV aggregation:
        open = first.open
        high = max(high)
        low  = min(low)
        close = last.close
        volume = sum(volume)
    """
    base_tf: Optional[Timeframe] = None
    symbol: Optional[str] = None

    bucket: List[Bar] = []
    bucket_size: Optional[int] = None

    for b in bars:
        if base_tf is None:
            base_tf = b.timeframe
            symbol = b.symbol
            bucket_size = _validate_timeframes(base_tf, target_timeframe)

        # Enforce single-stream assumptions
        if b.symbol != symbol:
            raise ValueError(f"resample_iter expects a single symbol stream. Got {symbol} then {b.symbol}.")
        if str(b.timeframe) != str(base_tf):
            raise ValueError(
                f"resample_iter expects constant base timeframe. Got {base_tf} then {b.timeframe}."
            )

        assert bucket_size is not None

        # Session boundary handling: do not span across
        if b.session_start and bucket:
            yield _aggregate_bucket(bucket, target_timeframe)
            bucket = []

        bucket.append(b)

        if len(bucket) == bucket_size:
            yield _aggregate_bucket(bucket, target_timeframe)
            bucket = []

    # Leftover partial bucket: emit WITHOUT padding
    if bucket:
        yield _aggregate_bucket(bucket, target_timeframe)


def resample_bars(
    bars: List[Bar],
    *,
    target_timeframe: Timeframe,
) -> List[Bar]:
    """Batch convenience wrapper."""
    return list(resample_iter(bars, target_timeframe=target_timeframe))
