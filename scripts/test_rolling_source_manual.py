# scripts/test_rolling_source_manual.py
"""
Manual tests for data/sources/rolling_source.py

Run (from repo root):
  python scripts/test_rolling_source_manual.py

This script is OFFLINE only (no MySQL needed). It tests:
- streaming across a roll boundary
- boundary tagging (session_start on first bar after roll)
- streaming continuity adjustment when AdjustmentMode.BACK_ADJUST (forward-adjust behavior)
- history range + tail behavior

IMPORTANT NOTE (about your current rolling_source.py):
- In HISTORY mode, your back-adjust function detects roll segments using session_start=True boundaries.
  But DBSource does not emit session_start, so history back-adjust WILL NOT trigger unless you tag
  the first bar of each roll segment before calling _back_adjust_continuous(...).

If the history back-adjust assertion fails, the fix is small:
- in RollingSource.get_history(), after concatenating segment parts, set session_start=True on the
  first bar of each segment after the first, then call _back_adjust_continuous(...).
"""

from __future__ import annotations

import sys
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Tuple

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from data.source_registry import SourceRegistry  # noqa: E402
from data.timeframe import TF_1M  # noqa: E402
from data.types import DateRange, HistoryRequest, Bar  # noqa: E402
from data.sources.base import EndOfData  # noqa: E402
from data.sources.rolling_source import (  # noqa: E402
    RollingSource,
    RollSegment,
    StaticRollScheduleProvider,
)
from data.db.connection import MySQLConnectionConfig  # noqa: E402 (only for types, not used)
from data.config import AdjustmentMode  # noqa: E402


# ---------------------------
# tiny assertion helpers
# ---------------------------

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


# ---------------------------
# OFFLINE fake DB provider
#   (tuple-row cursor like your DBSource expects)
# ---------------------------

class _FakeTupleCursor:
    def __init__(self, rows: List[Tuple[Any, ...]]) -> None:
        self._rows = rows
        self._idx = 0

    def execute(self, sql: str, params: Tuple[Any, ...]) -> None:
        # Reset position on each query
        self._idx = 0

    def fetchmany(self, n: int) -> List[Tuple[Any, ...]]:
        if self._idx >= len(self._rows):
            return []
        out = self._rows[self._idx : self._idx + n]
        self._idx += len(out)
        return out

    def fetchall(self) -> List[Tuple[Any, ...]]:
        out = self._rows[self._idx :]
        self._idx = len(self._rows)
        return out

    def close(self) -> None:
        return


class _FakeConn:
    def __init__(self, cursor_obj: Any) -> None:
        self._cursor_obj = cursor_obj

    def cursor(self) -> Any:
        return self._cursor_obj

    def close(self) -> None:
        return


class _FakeProvider:
    def __init__(self, conn_by_db: Dict[str, _FakeConn]) -> None:
        self._conns = conn_by_db

    def get_connection(self, db_name: str) -> _FakeConn:
        return self._conns[db_name]

    def close_all(self) -> None:
        return


# ---------------------------
# Build minimal registry + fake rows
# ---------------------------

def _offline_registry() -> SourceRegistry:
    return SourceRegistry(
        minute_db_name="ohlcv_1min",
        minute_tables_by_product={"ES": "es_fut_ohlcv", "CL": "cl_fut_ohlcv", "NG": "ng_fut_ohlcv", "GC": "gc_fut_ohlcv"},
        daily_db_name="ohlcv_1day",
        daily_tables_by_product={"ES": "es_fut_ohlcv", "CL": "cl_fut_ohlcv", "NG": "ng_fut_ohlcv", "GC": "gc_fut_ohlcv"},
        product_prefixes=("ES", "CL", "NG", "GC"),
        continuous_suffix="_CONT",
    )


def _mk_row(ts: datetime, o: float, h: float, l: float, c: float, v: int, sym: str) -> Tuple[Any, ...]:
    # DBSource expects tuple row length 7:
    # (ts_event, open, high, low, close, volume, symbol)
    return (ts, o, h, l, c, v, sym)


def _make_fake_rows_two_contracts() -> Dict[str, List[Tuple[Any, ...]]]:
    """
    Two contracts with a roll boundary.
    We intentionally create a price jump at the roll so we can test adjustment.
    """
    t0 = datetime(2024, 1, 1, 9, 30)

    # Contract A: ESH4 from 09:30..09:35
    # closes at 100
    A = [
        _mk_row(t0 + timedelta(minutes=0), 100, 100, 100, 100, 10, "ESH4"),
        _mk_row(t0 + timedelta(minutes=1), 100, 101, 100, 101, 10, "ESH4"),
        _mk_row(t0 + timedelta(minutes=2), 101, 101, 100, 100, 10, "ESH4"),  # close back to 100
    ]

    # Contract B: ESM4 from 09:33..09:36
    # opens at 150 (big jump)
    B = [
        _mk_row(t0 + timedelta(minutes=3), 150, 150, 150, 150, 20, "ESM4"),
        _mk_row(t0 + timedelta(minutes=4), 151, 151, 151, 151, 20, "ESM4"),
        _mk_row(t0 + timedelta(minutes=5), 152, 152, 152, 152, 20, "ESM4"),
    ]

    return {"ESH4": A, "ESM4": B}


def _build_fake_provider(rows_by_contract: Dict[str, List[Tuple[Any, ...]]]) -> _FakeProvider:
    """
    Our DBSource opens a streaming cursor per symbol but uses the SAME table name,
    and our fake connection returns a cursor object.

    For simplicity, we create one fake connection per DB name, but we need different
    cursor row streams depending on which symbol is queried.

    Easiest trick:
    - we create ONE cursor that contains rows for BOTH contracts.
    - BUT DBSource query is filtered by symbol in SQL; our fake cursor doesn't parse SQL.
    So instead we build two DBs (one per symbol) to isolate cursors by db_name. That’s hacky.

    Better trick:
    - build one provider that returns a new cursor instance per call,
      but DBSource expects conn.cursor() -> cursor object; it calls execute(sql, params),
      and our cursor can then choose which rowset to use based on params[0] = symbol.
    We'll implement that: a cursor that switches its internal rows on execute().
    """

    class _SwitchingCursor:
        def __init__(self, rows_map: Dict[str, List[Tuple[Any, ...]]]) -> None:
            self._rows_map = rows_map
            self._rows: List[Tuple[Any, ...]] = []
            self._idx = 0

        def execute(self, sql: str, params: Tuple[Any, ...]) -> None:
            sym = params[0]
            self._rows = list(self._rows_map.get(sym, []))
            self._idx = 0

        def fetchmany(self, n: int) -> List[Tuple[Any, ...]]:
            if self._idx >= len(self._rows):
                return []
            out = self._rows[self._idx : self._idx + n]
            self._idx += len(out)
            return out

        def fetchall(self) -> List[Tuple[Any, ...]]:
            out = self._rows[self._idx :]
            self._idx = len(self._rows)
            return out

        def close(self) -> None:
            return

    class _SwitchingConn:
        def __init__(self, rows_map: Dict[str, List[Tuple[Any, ...]]]) -> None:
            self._rows_map = rows_map

        def cursor(self) -> Any:
            return _SwitchingCursor(self._rows_map)

        def close(self) -> None:
            return

    # DBSource will call get_connection(db_name) and then conn.cursor().
    # We only need to serve the minute DB name used by the registry.
    conn = _SwitchingConn(rows_by_contract)
    return _FakeProvider({"ohlcv_1min": conn})  # type: ignore[arg-type]


# ---------------------------
# Tests
# ---------------------------

def test_streaming_roll_boundary_and_adjustment() -> None:
    print("== OFFLINE: streaming roll boundary + adjustment ==")

    reg = _offline_registry()
    rows = _make_fake_rows_two_contracts()
    provider = _build_fake_provider(rows)

    # Roll schedule: ESH4 for [09:30..09:33), ESM4 for [09:33..09:36)
    t0 = datetime(2024, 1, 1, 9, 30)
    segs = [
        RollSegment(start_ts=t0, end_ts=t0 + timedelta(minutes=3), contract_symbol="ESH4"),
        RollSegment(start_ts=t0 + timedelta(minutes=3), end_ts=t0 + timedelta(minutes=6), contract_symbol="ESM4"),
    ]
    rsp = StaticRollScheduleProvider({"ES_CONT": segs})

    src = RollingSource(
        registry=reg,
        connection_provider=provider,
        roll_schedule_provider=rsp,
        adjustment_mode=AdjustmentMode.BACK_ADJUST,
    )

    src.initialize(
        symbols=["ES_CONT"],
        base_timeframe=TF_1M,
        date_range=DateRange(start=t0, end=t0 + timedelta(minutes=6)),
    )

    out: List[Bar] = []
    while True:
        try:
            out.append(src.get_next_bar("ES_CONT"))
        except EndOfData:
            break

    _assert(len(out) == 6, f"Expected 6 1m bars, got {len(out)}")

    # Ensure symbol rewritten to continuous
    _assert(all(b.symbol == "ES_CONT" for b in out), "All bars should have continuous symbol.")

    # Check boundary tagging: first bar from ESM4 segment should have session_start True
    # (it’s the bar at 09:33)
    b_boundary = out[3]
    _assert(b_boundary.ts_event == t0 + timedelta(minutes=3), "Expected roll boundary at 09:33.")
    _assert(b_boundary.session_start is True, "First bar after roll should be tagged session_start=True.")

    # Check forward continuity adjustment:
    # Last close of segment 1 (09:32 bar close) should equal boundary bar OPEN after adjustment.
    prev_close = float(out[2].close)
    boundary_open = float(out[3].open)
    _assert(
        abs(prev_close - boundary_open) < 1e-9,
        f"Expected continuity: prev_close={prev_close} boundary_open={boundary_open}",
    )

    print("OK")


def test_history_range_and_tail() -> None:
    print("\n== OFFLINE: history range + tail ==")

    reg = _offline_registry()
    rows = _make_fake_rows_two_contracts()
    provider = _build_fake_provider(rows)

    t0 = datetime(2024, 1, 1, 9, 30)
    segs = [
        RollSegment(start_ts=t0, end_ts=t0 + timedelta(minutes=3), contract_symbol="ESH4"),
        RollSegment(start_ts=t0 + timedelta(minutes=3), end_ts=t0 + timedelta(minutes=6), contract_symbol="ESM4"),
    ]
    rsp = StaticRollScheduleProvider({"ES_CONT": segs})

    src = RollingSource(
        registry=reg,
        connection_provider=provider,
        roll_schedule_provider=rsp,
        adjustment_mode=AdjustmentMode.BACK_ADJUST,
    )
    src.initialize(
        symbols=["ES_CONT"],
        base_timeframe=TF_1M,
        date_range=DateRange(start=t0, end=t0 + timedelta(minutes=6)),
    )

    # Range
    req_range = HistoryRequest(
        symbol="ES_CONT",
        timeframe=TF_1M,
        start_ts=t0,
        end_ts=t0 + timedelta(minutes=6),
    )
    bars = src.get_history(req_range)
    _assert(len(bars) == 6, f"Expected 6 bars in range history, got {len(bars)}")
    _assert(bars[0].ts_event == t0, "Range history first ts mismatch.")
    _assert(bars[-1].ts_event == t0 + timedelta(minutes=5), "Range history last ts mismatch.")

    # Tail
    req_tail = HistoryRequest(
        symbol="ES_CONT",
        timeframe=TF_1M,
        last_n=2,
    )
    tail = src.get_history(req_tail)
    _assert(len(tail) == 2, f"Expected 2 bars for tail, got {len(tail)}")
    _assert(tail[0].ts_event == t0 + timedelta(minutes=4), "Tail start ts mismatch.")
    _assert(tail[1].ts_event == t0 + timedelta(minutes=5), "Tail end ts mismatch.")

    # ---- History back-adjust check (THIS WILL FAIL with the current rolling_source.py) ----
    # Desired behavior: continuity at roll boundary in HISTORY too:
    # last_close of minute 2 == first_open of minute 3 after back-adjust.
    # Your current code only back-adjusts if it can detect segment boundaries,
    # and it detects them via session_start flags, which DBSource doesn't set.
    # So if this assertion fails, it's pointing to a real fix you should apply.
    prev_close = float(bars[2].close)
    boundary_open = float(bars[3].open)

    _assert(
        abs(prev_close - boundary_open) < 1e-9,
        (
            "HISTORY back-adjust continuity check failed.\n"
            f"  prev_close={prev_close}, boundary_open={boundary_open}\n\n"
            "This means your RollingSource history back-adjust didn't run.\n"
            "Fix: tag the first bar of each roll segment (after the first) with session_start=True\n"
            "before calling _back_adjust_continuous(...).\n"
        ),
    )

    print("OK")


def main() -> None:
    test_streaming_roll_boundary_and_adjustment()

    # This one may fail until you apply the noted fix.
    test_history_range_and_tail()

    print("\nAll RollingSource manual tests passed ✅")


if __name__ == "__main__":
    main()
