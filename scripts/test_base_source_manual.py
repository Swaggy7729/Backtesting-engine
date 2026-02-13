# scripts/test_base_source_manual.py
"""
Manual smoke tests for data/sources/base.py

Run (from repo root):
  python scripts/test_base_source_manual.py
"""

from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from data.sources.base import (  # noqa: E402
    DataSourceWrapper,
    EndOfData,
    HistoryRequest,
    IDataSource,
)
from data.timeframe import parse_timeframe  # noqa: E402
from data.types import Bar, DateRange  # noqa: E402


def _assert_raises(exc_type, fn, *args, **kwargs) -> None:
    try:
        fn(*args, **kwargs)
    except exc_type:
        return
    except Exception as e:
        raise AssertionError(f"Expected {exc_type.__name__}, got {type(e).__name__}: {e}") from e
    raise AssertionError(f"Expected {exc_type.__name__} to be raised, but nothing was raised.")


class DummySource(IDataSource):
    """A tiny in-memory IDataSource implementation to validate the interface."""

    def __init__(self, bars_by_symbol: dict[str, list[Bar]]) -> None:
        self._bars = bars_by_symbol
        self._idx: dict[str, int] = {}
        self._latest: dict[str, Bar] = {}
        self._initialized = False

    def initialize(self, *, symbols, base_timeframe, date_range) -> None:
        # basic checks only
        for s in symbols:
            if s not in self._bars:
                raise ValueError(f"Unknown symbol {s} for DummySource.")
            self._idx[s] = 0
        self._initialized = True

    def get_next_bar(self, symbol: str) -> Bar:
        if not self._initialized:
            raise RuntimeError("DummySource not initialized.")
        i = self._idx[symbol]
        if i >= len(self._bars[symbol]):
            raise EndOfData()
        b = self._bars[symbol][i]
        self._idx[symbol] = i + 1
        self._latest[symbol] = b
        return b

    def get_latest_bar(self, symbol: str):
        return self._latest.get(symbol)

    def get_history(self, req: HistoryRequest):
        data = self._bars[req.symbol]
        if req.last_n is not None:
            return data[-req.last_n :]
        # date_range provided
        start = req.date_range.start
        end = req.date_range.end
        return [b for b in data if start <= b.ts_event < end]

    def close(self) -> None:
        self._initialized = False


def test_history_request_validation() -> None:
    print("== HistoryRequest validation ==")
    tf = parse_timeframe("1min")

    # ok: last_n
    r1 = HistoryRequest(symbol="ESH6", timeframe=tf, last_n=10)
    assert r1.last_n == 10 and r1.date_range is None

    # ok: date_range
    r2 = HistoryRequest(
        symbol="ESH6",
        timeframe=tf,
        date_range=DateRange(start=datetime(2024, 1, 1), end=datetime(2024, 1, 2)),
    )
    assert r2.date_range is not None and r2.last_n is None

    # invalid: neither
    _assert_raises(ValueError, HistoryRequest, symbol="ESH6", timeframe=tf)

    # invalid: both
    _assert_raises(
        ValueError,
        HistoryRequest,
        symbol="ESH6",
        timeframe=tf,
        last_n=5,
        date_range=DateRange(start=datetime(2024, 1, 1), end=datetime(2024, 1, 2)),
    )

    # invalid symbol
    _assert_raises(ValueError, HistoryRequest, symbol="   ", timeframe=tf, last_n=5)

    # invalid last_n
    _assert_raises(ValueError, HistoryRequest, symbol="ESH6", timeframe=tf, last_n=0)

    print("HistoryRequest validation OK")


def test_end_of_data_and_latest() -> None:
    print("\n== EndOfData + get_latest_bar ==")
    tf = parse_timeframe("1min")
    bars = [
        Bar(symbol="ESH6", timeframe=tf, ts_event=datetime(2024, 1, 1, 9, 30), open=1, high=1, low=1, close=1, volume=10),
        Bar(symbol="ESH6", timeframe=tf, ts_event=datetime(2024, 1, 1, 9, 31), open=2, high=2, low=2, close=2, volume=20),
    ]
    src = DummySource({"ESH6": bars})
    src.initialize(
        symbols=["ESH6"],
        base_timeframe=tf,
        date_range=DateRange(start=datetime(2024, 1, 1), end=datetime(2024, 1, 2)),
    )

    assert src.get_latest_bar("ESH6") is None
    b1 = src.get_next_bar("ESH6")
    assert b1.ts_event == datetime(2024, 1, 1, 9, 30)
    assert src.get_latest_bar("ESH6").ts_event == datetime(2024, 1, 1, 9, 30)

    b2 = src.get_next_bar("ESH6")
    assert b2.ts_event == datetime(2024, 1, 1, 9, 31)
    assert src.get_latest_bar("ESH6").ts_event == datetime(2024, 1, 1, 9, 31)

    _assert_raises(EndOfData, src.get_next_bar, "ESH6")
    print("EndOfData + get_latest_bar OK")


def test_history_and_wrapper() -> None:
    print("\n== get_history + DataSourceWrapper ==")
    tf = parse_timeframe("1min")
    bars = [
        Bar(symbol="CLG6",timeframe=tf, ts_event=datetime(2024, 1, 1, 0, 0), open=1, high=1, low=1, close=1, volume=1),
        Bar(symbol="CLG6", timeframe=tf, ts_event=datetime(2024, 1, 1, 0, 1), open=2, high=2, low=2, close=2, volume=2),
        Bar(symbol="CLG6", timeframe=tf, ts_event=datetime(2024, 1, 1, 0, 2), open=3, high=3, low=3, close=3, volume=3),
    ]
    inner = DummySource({"CLG6": bars})
    src = DataSourceWrapper(inner)

    src.initialize(
        symbols=["CLG6"],
        base_timeframe=tf,
        date_range=DateRange(start=datetime(2024, 1, 1), end=datetime(2024, 1, 2)),
    )

    # last_n
    req_last = HistoryRequest(symbol="CLG6", timeframe=tf, last_n=2)
    out_last = src.get_history(req_last)
    assert len(out_last) == 2
    assert out_last[0].ts_event == datetime(2024, 1, 1, 0, 1)
    assert out_last[1].ts_event == datetime(2024, 1, 1, 0, 2)

    # date_range inclusive start, exclusive end
    req_range = HistoryRequest(
        symbol="CLG6",
        timeframe=tf,
        date_range=DateRange(start=datetime(2024, 1, 1, 0, 1), end=datetime(2024, 1, 1, 0, 2)),
    )
    out_range = src.get_history(req_range)
    assert len(out_range) == 1
    assert out_range[0].ts_event == datetime(2024, 1, 1, 0, 1)

    print("get_history + wrapper OK")


def main() -> None:
    test_history_request_validation()
    test_end_of_data_and_latest()
    test_history_and_wrapper()
    print("\nAll manual tests passed ✅")


if __name__ == "__main__":
    main()
