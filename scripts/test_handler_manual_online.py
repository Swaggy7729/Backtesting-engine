# scripts/test_handler_full_manual.py
"""
Full manual test suite for data/handler.py (CONTRACT + CONTINUOUS support).

Run (from repo root):
  python scripts/test_handler_full_manual.py

Modes:
1) OFFLINE (always): no DB required.
   - Uses a tiny in-memory IDataSource.
   - Verifies streaming pipeline: window_filter -> gap_fill -> resample.
   - Verifies history pipeline == manual pipeline using same transforms.

2) ONLINE (optional): runs if env vars are set.
   CONTRACT online required:
     MYSQL_HOST, MYSQL_USER, MYSQL_PASSWORD
     MYSQL_PORT (optional, default 3306)

   Optional overrides (if SourceRegistry.default_for_your_world() isn't set):
     MINUTE_DB
     ES_1M_TABLE

   CONTINUOUS online OPTIONAL:
     Provide roll schedule config expected by your MySQLRollScheduleProvider, e.g.
       ROLL_DB, ROLL_TABLE, ROLL_PRODUCT, ROLL_CONT_SYMBOL
     (names may differ; see _build_roll_provider()).

Notes:
- This script does NOT assert wall-clock alignment of resampled bars.
  Your resampler is consecutive-bucket based, not clock-aligned.
"""

from __future__ import annotations

import os
import sys
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

# Ensure repo root is on sys.path
REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from data.handler import DataHandler  # noqa: E402
from data.types import Bar, DateRange, HistoryRequest  # noqa: E402
from data.timeframe import parse_timeframe  # noqa: E402
from data.transforms.window_filter import filter_bars, is_in_window  # noqa: E402
from data.transforms.gap_fill import gap_fill_bars  # noqa: E402
from data.transforms.resample import resample_bars  # noqa: E402
from data.config import (  # noqa: E402
    DataHandlerConfig,
    ET_TIMEZONE,
    SymbolMode,
    MissingBarPolicy,
    SourcePreference,
    parse_window_spec,
    AdjustmentMode,
)
from data.sources.base import IDataSource, EndOfData  # noqa: E402


# ------------------------
# tiny test helpers
# ------------------------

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


def _bar(sym: str, ts: datetime, px: float, vol: int = 1, *, tf=None, session_start: bool = False) -> Bar:
    if tf is None:
        tf = parse_timeframe("1min")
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


def _bars_sig(bars: List[Bar]) -> List[Tuple]:
    """Stable signature for equality comparisons."""
    return [
        (
            b.ts_event,
            float(b.open),
            float(b.high),
            float(b.low),
            float(b.close),
            int(b.volume),
            bool(b.session_start),
            str(b.timeframe),
            b.symbol,
        )
        for b in bars
    ]


def _debug_print_diff(a: List[Bar], b: List[Bar], *, label_a: str, label_b: str, max_rows: int = 20) -> None:
    n = min(len(a), len(b), max_rows)
    print(f"\n[DEBUG] showing first {n} rows of mismatch:")
    for i in range(n):
        aa = a[i]
        bb = b[i]
        print(
            f"  {i:02d} {label_a}: ts={aa.ts_event} ohlc=({aa.open},{aa.high},{aa.low},{aa.close}) "
            f"vol={aa.volume} ss={aa.session_start}"
        )
        print(
            f"     {label_b}: ts={bb.ts_event} ohlc=({bb.open},{bb.high},{bb.low},{bb.close}) "
            f"vol={bb.volume} ss={bb.session_start}"
        )


# ------------------------
# OFFLINE fake source
# ------------------------

class _InMemorySource(IDataSource):
    """
    Minimal IDataSource for offline handler testing.
    Expects per-symbol bars sorted by ts_event.
    """
    def __init__(self, bars_by_symbol: Dict[str, List[Bar]]) -> None:
        self._bars = bars_by_symbol
        self._idx: Dict[str, int] = {}
        self._latest: Dict[str, Bar] = {}
        self._initialized = False

    def initialize(self, *, symbols: Sequence[str], base_timeframe, date_range) -> None:
        for s in symbols:
            if s not in self._bars:
                raise ValueError(f"Unknown symbol {s} in _InMemorySource.")
            self._idx[s] = 0
        self._initialized = True

    def get_next_bar(self, symbol: str) -> Bar:
        if not self._initialized:
            raise RuntimeError("_InMemorySource not initialized.")
        i = self._idx[symbol]
        data = self._bars[symbol]
        if i >= len(data):
            raise EndOfData()
        b = data[i]
        self._idx[symbol] = i + 1
        self._latest[symbol] = b
        return b

    def get_latest_bar(self, symbol: str) -> Optional[Bar]:
        return self._latest.get(symbol)

    def get_history(self, req: HistoryRequest) -> List[Bar]:
        data = self._bars[req.symbol]
        # Tail mode
        if req.last_n is not None:
            out = data[-req.last_n:]
            if req.asof_ts is not None:
                out = [b for b in out if b.ts_event <= req.asof_ts]
            return out
        # Range mode
        if req.start_ts is None or req.end_ts is None:
            raise ValueError("Range mode requires start_ts/end_ts")
        return [b for b in data if req.start_ts <= b.ts_event < req.end_ts]

    def close(self) -> None:
        self._initialized = False


class _OfflineHandler(DataHandler):
    """
    Subclass DataHandler to inject our fake IDataSource so we can test the pipeline.
    """
    def __init__(self, *, config: DataHandlerConfig, fake_source: IDataSource, gap_threshold_minutes: int = 30) -> None:
        super().__init__(
            config=config,
            registry=None,
            connection_provider=None,
            gap_threshold_minutes=gap_threshold_minutes,
        )
        self._fake = fake_source

    def initialize(self, *, symbols: Optional[Sequence[str]] = None) -> None:
        if self._initialized:
            return
        syms = list(symbols) if symbols is not None else [self._cfg.symbol]
        self._fake.initialize(symbols=syms, base_timeframe=self._cfg.base_timeframe, date_range=self._cfg.date_range)
        self._source = self._fake

        from data.handler import _StreamState  # import real state class
        self._states = {s: _StreamState() for s in syms}
        self._latest.clear()
        self._initialized = True


# ------------------------
# OFFLINE tests
# ------------------------

def test_offline_stream_pipeline() -> None:
    print("== OFFLINE: streaming pipeline window->gap_fill->resample ==")

    tf_1m = parse_timeframe("1min")
    tf_5m = parse_timeframe("5min")

    # Window: allow only 09:45 to 10:10
    w = parse_window_spec("09:45", "10:10")

    t0 = datetime(2024, 1, 1, 9, 40)
    bars = [
        _bar("ESX", t0 + timedelta(minutes=0), 100, 1, tf=tf_1m),  # 09:40 (dropped)
        _bar("ESX", t0 + timedelta(minutes=5), 105, 1, tf=tf_1m),  # 09:45 (kept)
        _bar("ESX", t0 + timedelta(minutes=10), 110, 1, tf=tf_1m), # 09:50 (kept)
        _bar("ESX", t0 + timedelta(minutes=13), 113, 1, tf=tf_1m), # 09:53 (fill 09:51..09:52)
        _bar("ESX", t0 + timedelta(minutes=25), 125, 1, tf=tf_1m), # 10:05 (kept)
        _bar("ESX", t0 + timedelta(minutes=60), 160, 1, tf=tf_1m), # 10:40 (outside window)
    ]
    bars = sorted(bars, key=lambda b: b.ts_event)

    src = _InMemorySource({"ESX": bars})

    cfg = DataHandlerConfig(
        symbol="ESX",
        date_range=DateRange(start=datetime(2024, 1, 1, 0, 0), end=datetime(2024, 1, 2, 0, 0)),
        base_timeframe=tf_1m,
        requested_timeframe=tf_5m,
        window=w,
        timezone=ET_TIMEZONE,
        missing_bar_policy=MissingBarPolicy.NO_TRADE_BAR,
        source_preference=SourcePreference.FULL_HISTORY,
        max_history_cache_bars=5000,
        symbol_mode=SymbolMode.CONTRACT,
    )

    h = _OfflineHandler(config=cfg, fake_source=src, gap_threshold_minutes=30)

    out: List[Bar] = []
    try:
        for _ in range(20):
            out.append(h.get_next_bar("ESX"))
    except EndOfData:
        pass

    _assert(out, "Expected some output bars from streaming.")
    _assert(all(str(b.timeframe) == str(tf_5m) for b in out), "All outputs must be 5m.")

    for i in range(1, len(out)):
        _assert(out[i].ts_event >= out[i - 1].ts_event, "Streaming output must be non-decreasing.")

    print(f"[OK] Streaming produced {len(out)} bars (5m).")
    print("  first:", out[0])
    print("  last :", out[-1])


def test_offline_history_matches_manual_pipeline() -> None:
    print("\n== OFFLINE: history == manual pipeline cross-check ==")

    tf_1m = parse_timeframe("1min")
    tf_5m = parse_timeframe("5min")
    w = parse_window_spec("09:45", "10:10")

    t0 = datetime(2024, 1, 1, 9, 44)
    bars = [
        _bar("ESX", t0 + timedelta(minutes=0), 100, 1, tf=tf_1m),  # 09:44 drop
        _bar("ESX", t0 + timedelta(minutes=1), 101, 1, tf=tf_1m),  # 09:45 keep
        _bar("ESX", t0 + timedelta(minutes=2), 102, 1, tf=tf_1m),  # 09:46 keep
        _bar("ESX", t0 + timedelta(minutes=6), 106, 1, tf=tf_1m),  # 09:50 keep; fill 09:47..09:49
        _bar("ESX", t0 + timedelta(minutes=7), 107, 1, tf=tf_1m),  # 09:51 keep
    ]

    src = _InMemorySource({"ESX": bars})
    cfg = DataHandlerConfig(
        symbol="ESX",
        date_range=DateRange(start=datetime(2024, 1, 1, 0, 0), end=datetime(2024, 1, 2, 0, 0)),
        base_timeframe=tf_1m,
        requested_timeframe=tf_5m,
        window=w,
        timezone=ET_TIMEZONE,
        missing_bar_policy=MissingBarPolicy.NO_TRADE_BAR,
        source_preference=SourcePreference.FULL_HISTORY,
        max_history_cache_bars=5000,
        symbol_mode=SymbolMode.CONTRACT,
    )
    h = _OfflineHandler(config=cfg, fake_source=src, gap_threshold_minutes=30)

    req = HistoryRequest(
        symbol="ESX",
        timeframe=tf_5m,
        start_ts=datetime(2024, 1, 1, 9, 44),
        end_ts=datetime(2024, 1, 1, 10, 0),
        apply_window_filtering=True,
        apply_gap_fill=True,
    )
    got = h.get_history(req)

    raw = src.get_history(
        HistoryRequest(
            symbol="ESX",
            timeframe=tf_1m,
            start_ts=req.start_ts,
            end_ts=req.end_ts,
            apply_window_filtering=False,
            apply_gap_fill=False,
        )
    )
    man = filter_bars(raw, w)
    man = gap_fill_bars(man, gap_threshold_minutes=30)
    man = resample_bars(man, target_timeframe=tf_5m)

    _assert(_bars_sig(got) == _bars_sig(man), "History pipeline mismatch vs manual transforms.")
    print(f"[OK] History cross-check passed (n={len(got)}).")


# ------------------------
# ONLINE tests (optional)
# ------------------------

def _have_online_env() -> bool:
    return all(os.getenv(k) for k in ("MYSQL_HOST", "MYSQL_USER", "MYSQL_PASSWORD"))


def _online_registry():
    from data.source_registry import SourceRegistry
    minute_db = os.getenv("MINUTE_DB")
    es_1m_table = os.getenv("ES_1M_TABLE")

    if minute_db and es_1m_table:
        return SourceRegistry(
            minute_db_name=minute_db,
            minute_tables_by_product={"ES": es_1m_table, "CL": "cl", "NG": "ng", "GC": "gc"},
            daily_db_name=os.getenv("DAILY_DB", "ohlcv_1day"),
            daily_tables_by_product={"ES": "es", "CL": "cl", "NG": "ng", "GC": "gc"},
            product_prefixes=("ES", "CL", "NG", "GC"),
        )
    return SourceRegistry.default_for_your_world()


def _pick_any_symbol(provider, db_name: str, table_name: str, prefix: str = "ES") -> Optional[str]:
    conn = provider.get_connection(db_name)
    cur = conn.cursor()
    try:
        cur.execute(f"SELECT symbol FROM `{table_name}` WHERE symbol LIKE %s LIMIT 1", (prefix + "%",))
        row = cur.fetchone()
        if not row:
            return None
        return row[0]
    finally:
        try:
            cur.close()
        except Exception:
            pass


def _minmax_ts(provider, db_name: str, table_name: str, symbol: str):
    conn = provider.get_connection(db_name)
    cur = conn.cursor()
    try:
        cur.execute(
            f"SELECT MIN(ts_event), MAX(ts_event) FROM `{table_name}` WHERE symbol=%s",
            (symbol,),
        )
        row = cur.fetchone()
        if not row or row[0] is None or row[1] is None:
            return None
        return row[0], row[1]
    finally:
        try:
            cur.close()
        except Exception:
            pass


def test_online_contract_handler_and_transforms() -> None:
    print("\n== ONLINE: CONTRACT handler streaming + history cross-check ==")

    from data.db.connection import MySQLConnectionConfig, MySQLConnectionProvider

    host = os.environ["MYSQL_HOST"]
    port = int(os.getenv("MYSQL_PORT", "3306"))
    user = os.environ["MYSQL_USER"]
    password = os.environ["MYSQL_PASSWORD"]

    provider = MySQLConnectionProvider(
        config=MySQLConnectionConfig(host=host, port=port, user=user, password=password),
        cursorclass=None,  # tuple cursor
    )
    reg = _online_registry()

    tf_1m = parse_timeframe("1min")
    tf_5m = parse_timeframe("5min")

    es_1m_table = reg.get_raw_table(symbol="ESZZ99", timeframe=tf_1m).table_name
    minute_db = reg.get_raw_table(symbol="ESZZ99", timeframe=tf_1m).db_name

    sym = _pick_any_symbol(provider, minute_db, es_1m_table, "ES")
    if sym is None:
        print("No ES symbols found in table; skipping ONLINE contract test.")
        return

    mm = _minmax_ts(provider, minute_db, es_1m_table, sym)
    if mm is None:
        print("Symbol found but no ts range; skipping ONLINE contract test.")
        return

    start_ts, end_ts = mm
    dr = DateRange(start=start_ts, end=min(end_ts, start_ts + timedelta(days=5)))

    print(f"Picked symbol={sym} with ts range [{dr.start} .. {dr.end}]")

    cfg = DataHandlerConfig(
        symbol=sym,
        date_range=dr,
        base_timeframe=tf_1m,
        requested_timeframe=tf_5m,
        window=parse_window_spec("00:00", "23:59"),
        timezone=ET_TIMEZONE,
        missing_bar_policy=MissingBarPolicy.NO_TRADE_BAR,
        source_preference=SourcePreference.FULL_HISTORY,
        max_history_cache_bars=20000,
        symbol_mode=SymbolMode.CONTRACT,
    )

    h = DataHandler(config=cfg, registry=reg, connection_provider=provider, gap_threshold_minutes=30)
    h.initialize(symbols=[sym])

    # Stream a few bars
    out: List[Bar] = []
    try:
        for _ in range(10):
            out.append(h.get_next_bar(sym))
    except EndOfData:
        pass

    _assert(out, "Expected at least 1 output bar from online streaming.")
    print(f"[OK] Handler streaming produced {len(out)} bars (5m)")
    print("  first:", out[0])
    print("  last :", out[-1])

    # Range-mode history: same time window for handler and manual pipeline
    range_start = out[0].ts_event
    range_end = range_start + timedelta(minutes=len(out) * 5 + 300)  # +5h cushion
    if range_end > dr.end:
        range_end = dr.end

    req = HistoryRequest(
        symbol=sym,
        timeframe=tf_5m,
        start_ts=range_start,
        end_ts=range_end,
        last_n=None,
        apply_window_filtering=True,
        apply_gap_fill=True,
    )
    got = h.get_history(req)

    base_req = HistoryRequest(
        symbol=sym,
        timeframe=tf_1m,
        start_ts=range_start,
        end_ts=range_end,
        last_n=None,
        apply_window_filtering=False,
        apply_gap_fill=False,
    )
    raw = h._source.get_history(base_req)  # type: ignore[attr-defined]
    man = [b for b in raw if is_in_window(b.ts_event, cfg.window)]
    man = gap_fill_bars(man, gap_threshold_minutes=30)
    man = resample_bars(man, target_timeframe=tf_5m)

    n = min(len(got), len(man))
    got2 = got[:n]
    man2 = man[:n]

    if _bars_sig(got2) != _bars_sig(man2):
        _debug_print_diff(got2, man2, label_a="handler", label_b="manual", max_rows=15)
        raise AssertionError("ONLINE cross-check failed: handler.get_history != manual transforms pipeline.")

    print(f"[OK] Transforms cross-check passed: manual pipeline == handler.get_history (n={n})")

    h.close()
    provider.close_all()


# ------------------------
# ONLINE CONTINUOUS (optional)
# ------------------------

def _have_roll_env() -> bool:
    # Adjust these keys if your provider uses different env vars.
    # The point is: only run continuous online when user configured it.
    return all(os.getenv(k) for k in ("ROLL_DB", "ROLL_TABLE", "ROLL_CONT_SYMBOL"))


def _build_roll_provider(provider, reg):
    """
    Build your real MySQL roll schedule provider.

    IMPORTANT:
    Change this to match your actual MySQLRollScheduleProvider signature.

    Assumed env vars:
      ROLL_DB        - database containing the roll table
      ROLL_TABLE     - roll table name
      ROLL_PRODUCT   - optional (e.g. "ES")
    """
    from data.rolls.roll_schedule_provider import MySQLRollScheduleProvider

    roll_db = os.environ["ROLL_DB"]
    roll_table = os.environ["ROLL_TABLE"]
    product = os.getenv("ROLL_PRODUCT")  # optional

    return MySQLRollScheduleProvider(
        connection_provider=provider,
        registry=reg,
        roll_db_name=roll_db,
        roll_table_name=roll_table,
        product=product,
    )


def test_online_continuous_handler_and_transforms() -> None:
    """
    Optional continuous-mode smoke test:
    - builds DataHandler in CONTINUOUS mode
    - streams a few bars
    - does range-mode history and compares to manual transform pipeline
    """
    print("\n== ONLINE: CONTINUOUS handler streaming + history cross-check (optional) ==")

    from data.db.connection import MySQLConnectionConfig, MySQLConnectionProvider

    host = os.environ["MYSQL_HOST"]
    port = int(os.getenv("MYSQL_PORT", "3306"))
    user = os.environ["MYSQL_USER"]
    password = os.environ["MYSQL_PASSWORD"]

    provider = MySQLConnectionProvider(
        config=MySQLConnectionConfig(host=host, port=port, user=user, password=password),
        cursorclass=None,
    )
    reg = _online_registry()

    roll_provider = _build_roll_provider(provider, reg)
    cont_sym = os.environ["ROLL_CONT_SYMBOL"].strip()

    tf_1m = parse_timeframe("1min")
    tf_5m = parse_timeframe("5min")

    # Pick a modest date range window (provider schedule should cover it).
    # If you want more control, pass CONT_START/CONT_END env vars.
    start_override = os.getenv("CONT_START_TS")
    end_override = os.getenv("CONT_END_TS")
    if start_override and end_override:
        dr = DateRange(start=datetime.fromisoformat(start_override), end=datetime.fromisoformat(end_override))
    else:
        # default: a "recent-ish" window (still depends on your data). You can override via env.
        dr = DateRange(start=datetime(2010, 1, 1), end=datetime(2010, 1, 10))

    cfg = DataHandlerConfig(
        symbol=cont_sym,
        date_range=dr,
        base_timeframe=tf_1m,
        requested_timeframe=tf_5m,
        window=parse_window_spec("00:00", "23:59"),
        timezone=ET_TIMEZONE,
        missing_bar_policy=MissingBarPolicy.NO_TRADE_BAR,
        source_preference=SourcePreference.FULL_HISTORY,
        max_history_cache_bars=20000,
        symbol_mode=SymbolMode.CONTINUOUS,
    )

    h = DataHandler(
        config=cfg,
        registry=reg,
        connection_provider=provider,
        dbsource_config=None,
        gap_threshold_minutes=30,
        roll_schedule_provider=roll_provider,
        adjustment_mode=AdjustmentMode.BACK_ADJUST,
    )
    h.initialize(symbols=[cont_sym])

    out: List[Bar] = []
    try:
        for _ in range(10):
            out.append(h.get_next_bar(cont_sym))
    except EndOfData:
        pass

    _assert(out, "Expected at least 1 output bar from continuous streaming.")
    print(f"[OK] Continuous streaming produced {len(out)} bars (5m)")
    print("  first:", out[0])
    print("  last :", out[-1])

    range_start = out[0].ts_event
    range_end = range_start + timedelta(minutes=len(out) * 5 + 300)
    if range_end > dr.end:
        range_end = dr.end

    req = HistoryRequest(
        symbol=cont_sym,
        timeframe=tf_5m,
        start_ts=range_start,
        end_ts=range_end,
        apply_window_filtering=True,
        apply_gap_fill=True,
    )
    got = h.get_history(req)

    base_req = HistoryRequest(
        symbol=cont_sym,
        timeframe=tf_1m,
        start_ts=range_start,
        end_ts=range_end,
        apply_window_filtering=False,
        apply_gap_fill=False,
    )
    raw = h._source.get_history(base_req)  # type: ignore[attr-defined]

    man = [b for b in raw if is_in_window(b.ts_event, cfg.window)]
    man = gap_fill_bars(man, gap_threshold_minutes=30)
    man = resample_bars(man, target_timeframe=tf_5m)

    n = min(len(got), len(man))
    got2 = got[:n]
    man2 = man[:n]

    if _bars_sig(got2) != _bars_sig(man2):
        _debug_print_diff(got2, man2, label_a="handler", label_b="manual", max_rows=15)
        raise AssertionError("CONTINUOUS cross-check failed: handler.get_history != manual transforms pipeline.")

    print(f"[OK] Continuous transforms cross-check passed (n={n})")

    h.close()
    provider.close_all()


# ------------------------
# main
# ------------------------

def main() -> None:
    # OFFLINE always
    test_offline_stream_pipeline()
    test_offline_history_matches_manual_pipeline()
    print("\nOFFLINE handler tests passed ✅")

    # ONLINE optional
    if _have_online_env():
        test_online_contract_handler_and_transforms()

        if _have_roll_env():
            test_online_continuous_handler_and_transforms()
            print("\nONLINE continuous tests passed ✅")
        else:
            print("\n(ONLINE continuous test skipped: set ROLL_DB/ROLL_TABLE/ROLL_CONT_SYMBOL to enable.)")

        print("\nONLINE contract tests passed ✅")
    else:
        print("\n(ONLINE tests skipped: set MYSQL_HOST/MYSQL_USER/MYSQL_PASSWORD to enable.)")

    print("\nALL handler tests passed ✅")


if __name__ == "__main__":
    main()
