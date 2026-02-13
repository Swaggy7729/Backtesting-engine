# scripts/test_handler_manual.py
"""
Manual smoke tests for data/handler.py

Run (from repo root):
  python scripts/test_handler_manual.py

What this tests (OFFLINE, no DB needed):
- Streaming pipeline: window_filter -> gap_fill -> resample
- get_latest_bar behavior
- session_start tagging on large gaps (> threshold)
- bucket flush on session boundary
- get_history pipeline:
    - pulls from datasource (fake)
    - optional window filtering
    - optional gap fill
    - resample to requested timeframe

We use a Fake IDataSource (in-memory) so this test doesn't require MySQL.

NOTE:
- This script assumes your Timeframe module exposes TF_1M, TF_5M.
  If not, replace TF_1M/TF_5M with parse_timeframe("1min") / parse_timeframe("5min").
"""

from __future__ import annotations

import sys
from dataclasses import replace
from datetime import datetime, time, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Sequence

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from data.handler import DataHandler  # noqa: E402
from data.config import (  # noqa: E402
    DataHandlerConfig,
    MissingBarPolicy,
    SourcePreference,
    SymbolMode,
    ET_TIMEZONE,
)
from data.timeframe import TF_1M, TF_5M, parse_timeframe  # noqa: E402
from data.types import Bar, DateRange, HistoryRequest, WindowSpec  # noqa: E402
from data.sources.base import IDataSource, EndOfData  # noqa: E402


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


def _bar(sym: str, ts: datetime, px: float, vol: int = 1, *, tf=TF_1M, session_start: bool = False) -> Bar:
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


class FakeSource(IDataSource):
    """
    A deterministic in-memory IDataSource that supports:
    - get_next_bar streaming per symbol
    - get_latest_bar
    - get_history by last_n or by start_ts/end_ts
    """

    def __init__(self, bars_by_symbol: Dict[str, List[Bar]]) -> None:
        self._bars = {k: list(v) for k, v in bars_by_symbol.items()}
        self._idx: Dict[str, int] = {}
        self._latest: Dict[str, Bar] = {}
        self._initialized = False

    def initialize(self, *, symbols: Sequence[str], base_timeframe, date_range: DateRange) -> None:
        for s in symbols:
            if s not in self._bars:
                raise ValueError(f"Unknown symbol {s} for FakeSource.")
            # Ensure deterministic ordering
            self._bars[s] = sorted(self._bars[s], key=lambda b: b.ts_event)
            self._idx[s] = 0
        self._initialized = True

    def get_next_bar(self, symbol: str) -> Bar:
        if not self._initialized:
            raise RuntimeError("FakeSource not initialized.")
        i = self._idx[symbol]
        if i >= len(self._bars[symbol]):
            raise EndOfData()
        b = self._bars[symbol][i]
        self._idx[symbol] = i + 1
        self._latest[symbol] = b
        return b

    def get_latest_bar(self, symbol: str) -> Optional[Bar]:
        if not self._initialized:
            raise RuntimeError("FakeSource not initialized.")
        return self._latest.get(symbol)

    def get_history(self, req: HistoryRequest) -> List[Bar]:
        if not self._initialized:
            raise RuntimeError("FakeSource not initialized.")
        data = self._bars[req.symbol]
        if req.last_n is not None:
            return data[-req.last_n :]
        # range mode
        if req.start_ts is None or req.end_ts is None:
            raise ValueError("Range-based HistoryRequest requires start_ts and end_ts.")
        return [b for b in data if req.start_ts <= b.ts_event < req.end_ts]

    def close(self) -> None:
        self._initialized = False


def _make_cfg(
    *,
    symbol: str,
    base_tf,
    req_tf,
    start: datetime,
    end: datetime,
    window_start: time,
    window_end: time,
    gap_fill: bool = True,
) -> DataHandlerConfig:
    return DataHandlerConfig(
        symbol=symbol,
        base_timeframe=base_tf,
        requested_timeframe=req_tf,
        date_range=DateRange(start=start, end=end),
        window=WindowSpec(start_time=window_start, end_time=window_end, timezone=ET_TIMEZONE),
        symbol_mode=SymbolMode.CONTRACT,
        timezone=ET_TIMEZONE,
        missing_bar_policy=MissingBarPolicy.NO_TRADE_BAR if gap_fill else MissingBarPolicy.NO_TRADE_BAR,
        source_preference=SourcePreference.FULL_HISTORY,
        max_history_cache_bars=5000,
    )


def test_stream_1m_no_resample_window_and_gap_fill() -> None:
    print("== streaming: 1m window filter + gap fill (no resample) ==")
    sym = "ESH4"
    t0 = datetime(2024, 1, 1, 9, 30)

    # bars at 09:29 (out), 09:30 (in), 09:35 (in) => should gap fill 09:31..09:34
    bars = [
        _bar(sym, t0 - timedelta(minutes=1), 99, 1),   # out of window
        _bar(sym, t0, 100, 10),
        _bar(sym, t0 + timedelta(minutes=5), 105, 15),
    ]
    fake = FakeSource({sym: bars})

    cfg = _make_cfg(
        symbol=sym,
        base_tf=TF_1M,
        req_tf=TF_1M,
        start=t0 - timedelta(hours=1),
        end=t0 + timedelta(hours=1),
        window_start=time(9, 30),
        window_end=time(10, 0),
    )

    h = DataHandler(config=cfg, registry=None, connection_provider=None, gap_threshold_minutes=30)
    # Inject fake source and init handler state
    h._source = fake  # type: ignore[attr-defined]
    h._states = {sym: h._states.get(sym) or None for sym in []}  # no-op to satisfy linters

    fake.initialize(symbols=[sym], base_timeframe=cfg.base_timeframe, date_range=cfg.date_range)
    h._states = {sym: __import__("data.handler", fromlist=["_StreamState"])._StreamState()}  # type: ignore
    h._initialized = True  # type: ignore

    out = [h.get_next_bar(sym) for _ in range(6)]
    exp_ts = [t0 + timedelta(minutes=i) for i in range(0, 6)]
    _assert([b.ts_event for b in out] == exp_ts, "stream output timestamps mismatch")

    # filled bars have volume 0
    _assert(out[1].volume == 0 and out[2].volume == 0 and out[3].volume == 0 and out[4].volume == 0, "gap fill vol")
    _assert(h.get_latest_bar(sym) == out[-1], "latest bar mismatch")
    print("OK")


def test_stream_resample_1m_to_5m_with_leftover_partial() -> None:
    print("== streaming: resample 1m -> 5m + leftover partial ==")
    sym = "ESH4"
    t0 = datetime(2024, 1, 1, 9, 30)

    # 12 consecutive minutes => 5m buckets => 2 full + 1 partial
    bars = [_bar(sym, t0 + timedelta(minutes=i), 200 + i, 1) for i in range(12)]
    fake = FakeSource({sym: bars})

    cfg = _make_cfg(
        symbol=sym,
        base_tf=TF_1M,
        req_tf=TF_5M,
        start=t0,
        end=t0 + timedelta(hours=1),
        window_start=time(9, 0),
        window_end=time(23, 59),
    )

    h = DataHandler(config=cfg, registry=None, connection_provider=None, gap_threshold_minutes=30)
    fake.initialize(symbols=[sym], base_timeframe=cfg.base_timeframe, date_range=cfg.date_range)
    h._source = fake  # type: ignore[attr-defined]
    h._states = {sym: __import__("data.handler", fromlist=["_StreamState"])._StreamState()}  # type: ignore
    h._initialized = True  # type: ignore

    # Pull until EndOfData
    out: List[Bar] = []
    while True:
        try:
            out.append(h.get_next_bar(sym))
        except EndOfData:
            break

    _assert(len(out) == 3, f"Expected 3 resampled bars, got {len(out)}")
    _assert(out[0].ts_event == t0 and out[0].open == 200 and out[0].close == 204 and out[0].volume == 5, "bucket1")
    _assert(out[1].ts_event == t0 + timedelta(minutes=5) and out[1].open == 205 and out[1].close == 209 and out[1].volume == 5, "bucket2")
    _assert(out[2].ts_event == t0 + timedelta(minutes=10) and out[2].open == 210 and out[2].close == 211 and out[2].volume == 2, "partial bucket")
    print("OK")


def test_stream_large_gap_tags_session_start_and_flushes_bucket() -> None:
    print("== streaming: large gap tags session_start + flushes bucket on boundary ==")
    sym = "ESH4"
    t0 = datetime(2024, 1, 1, 9, 30)

    # 1m -> 5m resample, but a >30m gap in the middle should:
    # - tag the first real bar after the gap as session_start=True
    # - flush any in-progress bucket before starting new bucket at boundary
    bars = [
        _bar(sym, t0 + timedelta(minutes=0), 100, 1),
        _bar(sym, t0 + timedelta(minutes=1), 101, 1),
        _bar(sym, t0 + timedelta(minutes=2), 102, 1),
        # big gap
        _bar(sym, t0 + timedelta(minutes=40), 140, 1, session_start=False),
        _bar(sym, t0 + timedelta(minutes=41), 141, 1),
    ]
    fake = FakeSource({sym: bars})

    cfg = _make_cfg(
        symbol=sym,
        base_tf=TF_1M,
        req_tf=TF_5M,
        start=t0,
        end=t0 + timedelta(hours=2),
        window_start=time(0, 0),
        window_end=time(23, 59),
    )

    h = DataHandler(config=cfg, registry=None, connection_provider=None, gap_threshold_minutes=30)
    fake.initialize(symbols=[sym], base_timeframe=cfg.base_timeframe, date_range=cfg.date_range)
    h._source = fake  # type: ignore[attr-defined]
    h._states = {sym: __import__("data.handler", fromlist=["_StreamState"])._StreamState()}  # type: ignore
    h._initialized = True  # type: ignore

    # Pull all
    out: List[Bar] = []
    while True:
        try:
            out.append(h.get_next_bar(sym))
        except EndOfData:
            break

    # Expect:
    # - first output: partial bucket from 3 bars (mins 0..2) => open=100 close=102 vol=3
    # - second output: partial bucket from mins 40..41 (2 bars) => open=140 close=141 vol=2 session_start=True
    _assert(len(out) == 2, f"Expected 2 output bars, got {len(out)}")
    _assert(out[0].open == 100 and out[0].close == 102 and out[0].volume == 3, "first partial bucket wrong")
    _assert(out[1].open == 140 and out[1].close == 141 and out[1].volume == 2, "second partial bucket wrong")
    _assert(out[1].session_start is True, "expected session_start carried into second bucket")
    print("OK")


def test_history_pipeline_matches_batch_transforms() -> None:
    print("== history: window + gap_fill + resample ==")
    sym = "ESH4"
    t0 = datetime(2024, 1, 1, 9, 30)

    # history bars: include an out-of-window bar + a small gap
    bars = [
        _bar(sym, t0 - timedelta(minutes=1), 99, 1),    # out
        _bar(sym, t0, 100, 10),
        _bar(sym, t0 + timedelta(minutes=5), 105, 15),
    ]
    fake = FakeSource({sym: bars})

    cfg = _make_cfg(
        symbol=sym,
        base_tf=TF_1M,
        req_tf=TF_1M,  # handler uses req.timeframe for history anyway
        start=t0 - timedelta(hours=1),
        end=t0 + timedelta(hours=1),
        window_start=time(9, 30),
        window_end=time(10, 0),
    )

    h = DataHandler(config=cfg, registry=None, connection_provider=None, gap_threshold_minutes=30)
    fake.initialize(symbols=[sym], base_timeframe=cfg.base_timeframe, date_range=cfg.date_range)
    h._source = fake  # type: ignore[attr-defined]
    h._states = {sym: __import__("data.handler", fromlist=["_StreamState"])._StreamState()}  # type: ignore
    h._initialized = True  # type: ignore

    req = HistoryRequest(
        symbol=sym,
        timeframe=TF_5M,  # ask for 5m bars
        start_ts=t0 - timedelta(minutes=10),
        end_ts=t0 + timedelta(minutes=10),
        apply_window_filtering=True,
        apply_gap_fill=True,
    )

    out = h.get_history(req)

    # After window filter: keep 09:30 and 09:35
    # After gap_fill: fill 09:31..09:34 => 6 minutes total
    # After resample to 5m: bucket1 (09:30..09:34) + bucket2 partial (09:35 only)
    _assert(len(out) == 2, f"Expected 2 bars, got {len(out)}")
    _assert(out[0].ts_event == t0 and out[0].open == 100 and out[0].close == 100 and out[0].volume == 10, "first 5m bucket")
    _assert(out[1].ts_event == t0 + timedelta(minutes=5) and out[1].open == 105 and out[1].close == 105 and out[1].volume == 15, "second partial bucket")
    print("OK")


def main() -> None:
    test_stream_1m_no_resample_window_and_gap_fill()
    test_stream_resample_1m_to_5m_with_leftover_partial()
    test_stream_large_gap_tags_session_start_and_flushes_bucket()
    test_history_pipeline_matches_batch_transforms()
    print("\nAll handler manual tests passed ✅")


if __name__ == "__main__":
    main()
