# scripts/test_db_source_manual.py
"""
Manual tests for data/sources/db_source.py

Run (from repo root):
  python scripts/test_db_source_manual.py

This script has two parts:
1) OFFLINE tests (no DB needed): validates tuple-cursor enforcement via a fake DB provider.
2) ONLINE tests (needs MySQL creds via env vars): runs small sanity checks against your real tables.

Env vars for ONLINE:
  MYSQL_HOST
  MYSQL_PORT          (optional, default 3306)
  MYSQL_USER
  MYSQL_PASSWORD

Optional (if your SourceRegistry.default_for_your_world() is not filled with real names):
  MINUTE_DB
  DAILY_DB
  ES_1M_TABLE CL_1M_TABLE NG_1M_TABLE GC_1M_TABLE
  ES_1D_TABLE CL_1D_TABLE NG_1D_TABLE GC_1D_TABLE

NOTE:
- This assumes your OHLCV tables have columns:
    symbol, ts_event, open, high, low, close, volume
- And primary key (symbol, ts_event) as you set.
"""

from __future__ import annotations

import os
import sys
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

# Ensure repo root is on sys.path
REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from data.sources.db_source import DBSource, DBSourceConfig  # noqa: E402
from data.source_registry import SourceRegistry  # noqa: E402
from data.timeframe import TF_1M, TF_1D  # noqa: E402
from data.types import DateRange  # noqa: E402
from data.types import HistoryRequest
from data.sources.base import EndOfData

from data.db.connection import MySQLConnectionConfig, MySQLConnectionProvider  # noqa: E402


def _assert_raises(exc_type, fn, *args, **kwargs) -> None:
    try:
        fn(*args, **kwargs)
    except exc_type:
        return
    except Exception as e:
        raise AssertionError(f"Expected {exc_type.__name__}, got {type(e).__name__}: {e}") from e
    raise AssertionError(f"Expected {exc_type.__name__} to be raised, but nothing was raised.")


# -------------------------
# OFFLINE fakes
# -------------------------

class _FakeDictCursor:
    """Simulates a dict-row cursor (bad for DBSource)."""

    def __init__(self, rows: List[Dict[str, Any]]) -> None:
        self._rows = rows
        self._idx = 0

    def execute(self, sql: str, params: Tuple[Any, ...]) -> None:
        self._idx = 0

    def fetchmany(self, n: int) -> List[Dict[str, Any]]:
        if self._idx >= len(self._rows):
            return []
        out = self._rows[self._idx : self._idx + n]
        self._idx += len(out)
        return out

    def fetchall(self) -> List[Dict[str, Any]]:
        out = self._rows[self._idx :]
        self._idx = len(self._rows)
        return out

    def close(self) -> None:
        return


class _FakeTupleCursor:
    """Simulates tuple-row cursor (good)."""

    def __init__(self, rows: List[Tuple[Any, ...]]) -> None:
        self._rows = rows
        self._idx = 0

    def execute(self, sql: str, params: Tuple[Any, ...]) -> None:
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


def _offline_registry() -> SourceRegistry:
    # Minimal registry with placeholder DB/table names
    return SourceRegistry(
        minute_db_name="ohlcv_1min",
        minute_tables_by_product={"ES": "es_table", "CL": "cl_table", "NG": "ng_table", "GC": "gc_table"},
        daily_db_name="ohlcv_1day",
        daily_tables_by_product={"ES": "es_table", "CL": "cl_table", "NG": "ng_table", "GC": "gc_table"},
        product_prefixes=("ES", "CL", "NG", "GC"),
    )


def test_offline_enforce_tuple_rows() -> None:
    print("== OFFLINE: tuple cursor enforcement ==")

    reg = _offline_registry()
    dr = DateRange(start=datetime(2024, 1, 1, 0, 0), end=datetime(2024, 1, 1, 0, 10))

    # dict-row cursor -> should raise TypeError when fetching
    dict_rows = [
        {
            "ts_event": datetime(2024, 1, 1, 0, 0),
            "open": 1,
            "high": 1,
            "low": 1,
            "close": 1,
            "volume": 1,
            "symbol": "ESH4",
        },
    ]
    prov_bad = _FakeProvider({"ohlcv_1min": _FakeConn(_FakeDictCursor(dict_rows))})

    src_bad = DBSource(registry=reg, connection_provider=prov_bad, config=DBSourceConfig(fetch_batch_size=10))
    src_bad.initialize(symbols=["ESH4"], base_timeframe=TF_1M, date_range=dr)

    _assert_raises(TypeError, src_bad.get_next_bar, "ESH4")
    print("DictCursor rejection OK")

    # tuple-row cursor -> should work (7 columns now: includes symbol)
    tuple_rows = [
        (datetime(2024, 1, 1, 0, 0), 1, 1, 1, 1, 10, "ESH4"),
        (datetime(2024, 1, 1, 0, 1), 2, 2, 2, 2, 20, "ESH4"),
    ]
    prov_ok = _FakeProvider({"ohlcv_1min": _FakeConn(_FakeTupleCursor(tuple_rows))})

    src_ok = DBSource(registry=reg, connection_provider=prov_ok, config=DBSourceConfig(fetch_batch_size=1))
    src_ok.initialize(symbols=["ESH4"], base_timeframe=TF_1M, date_range=dr)

    b1 = src_ok.get_next_bar("ESH4")
    assert b1.ts_event == datetime(2024, 1, 1, 0, 0)
    assert b1.volume == 10
    assert b1.symbol == "ESH4"

    b2 = src_ok.get_next_bar("ESH4")
    assert b2.ts_event == datetime(2024, 1, 1, 0, 1)
    assert b2.volume == 20
    assert b2.symbol == "ESH4"

    _assert_raises(EndOfData, src_ok.get_next_bar, "ESH4")
    print("TupleCursor streaming OK")


# -------------------------
# ONLINE (real DB) helpers
# -------------------------

def _have_online_env() -> bool:
    return all(os.getenv(k) for k in ("MYSQL_HOST", "MYSQL_USER", "MYSQL_PASSWORD"))


def _env_registry() -> SourceRegistry:
    """
    Build SourceRegistry from env vars if provided, else fall back to your default_for_your_world().
    """
    minute_db = os.getenv("MINUTE_DB")
    daily_db = os.getenv("DAILY_DB")

    if not minute_db and not daily_db:
        return SourceRegistry.default_for_your_world()

    def _t(name: str, default: str) -> str:
        return os.getenv(name, default)

    minute_tables = {
        "ES": _t("ES_1M_TABLE", "es_fut_ohlcv"),
        "CL": _t("CL_1M_TABLE", "cl_fut_ohlcv"),
        "NG": _t("NG_1M_TABLE", "ng_fut_ohlcv"),
        "GC": _t("GC_1M_TABLE", "gc_fut_ohlcv"),
    }
    daily_tables = {
        "ES": _t("ES_1D_TABLE", "es_fut_ohlcv"),
        "CL": _t("CL_1D_TABLE", "cl_fut_ohlcv"),
        "NG": _t("NG_1D_TABLE", "ng_fut_ohlcv"),
        "GC": _t("GC_1D_TABLE", "gc_fut_ohlcv"),
    }

    return SourceRegistry(
        minute_db_name=minute_db or "ohlcv_1min",
        minute_tables_by_product=minute_tables,
        daily_db_name=daily_db or "ohlcv_1day",
        daily_tables_by_product=daily_tables,
        product_prefixes=("ES", "CL", "NG", "GC"),
    )


def _pick_any_symbol_for_product(
    provider: MySQLConnectionProvider, db_name: str, table_name: str, product_prefix: str
) -> Optional[str]:
    """
    Pick one symbol that exists in the table for that product.
    This avoids hardcoding a specific contract.
    """
    conn = provider.get_connection(db_name)
    cur = conn.cursor()
    try:
        sql = f"SELECT symbol FROM `{table_name}` WHERE symbol LIKE %s LIMIT 1"
        cur.execute(sql, (product_prefix.upper() + "%",))
        row = cur.fetchone()
        if not row:
            return None
        return row[0]
    finally:
        try:
            cur.close()
        except Exception:
            pass


def _minmax_ts_for_symbol(
    provider: MySQLConnectionProvider, db_name: str, table_name: str, symbol: str
) -> Optional[Tuple[datetime, datetime]]:
    conn = provider.get_connection(db_name)
    cur = conn.cursor()
    try:
        sql = f"SELECT MIN(ts_event), MAX(ts_event) FROM `{table_name}` WHERE symbol=%s"
        cur.execute(sql, (symbol,))
        row = cur.fetchone()
        if not row or row[0] is None or row[1] is None:
            return None
        return row[0], row[1]
    finally:
        try:
            cur.close()
        except Exception:
            pass


def test_online_stream_and_history() -> None:
    print("\n== ONLINE: stream + history ==")

    host = os.environ["MYSQL_HOST"]
    port = int(os.getenv("MYSQL_PORT", "3306"))
    user = os.environ["MYSQL_USER"]
    password = os.environ["MYSQL_PASSWORD"]

    provider = MySQLConnectionProvider(
        config=MySQLConnectionConfig(host=host, user=user, password=password, port=port),
        cursorclass=None,  # IMPORTANT: tuple cursor
    )

    reg = _env_registry()

    # Pick one ES symbol from 1-minute store
    es_1m_table = reg.get_raw_table(symbol="ESZZ99", timeframe=TF_1M).table_name  # uses ES mapping
    sym = _pick_any_symbol_for_product(provider, reg._minute_db_name, es_1m_table, "ES")  # type: ignore[attr-defined]
    if sym is None:
        print("No ES symbol found in 1m table; skipping ONLINE tests.")
        return

    mm = _minmax_ts_for_symbol(provider, reg._minute_db_name, es_1m_table, sym)  # type: ignore[attr-defined]
    if mm is None:
        print("Symbol found but no ts range; skipping ONLINE tests.")
        return
    start_ts, end_ts = mm

    dr = DateRange(start=start_ts, end=end_ts)

    src = DBSource(registry=reg, connection_provider=provider, config=DBSourceConfig(fetch_batch_size=5000))
    src.initialize(symbols=[sym], base_timeframe=TF_1M, date_range=dr)

    # Stream first 5 bars
    bars = []
    for _ in range(5):
        try:
            bars.append(src.get_next_bar(sym))
        except EndOfData:
            break

    assert bars, "Expected at least 1 bar from streaming."
    for i in range(1, len(bars)):
        assert bars[i].ts_event >= bars[i - 1].ts_event
    print(f"Streaming OK (got {len(bars)} bars). First ts={bars[0].ts_event}")

    # History last_n (10)
    hreq = HistoryRequest(symbol=sym, timeframe=TF_1M, last_n=10)
    hbars = src.get_history(hreq)
    assert len(hbars) <= 10
    for i in range(1, len(hbars)):
        assert hbars[i].ts_event >= hbars[i - 1].ts_event
    print(f"History last_n OK (got {len(hbars)} bars).")

    # History date_range
    if len(bars) >= 1:
        rstart = bars[0].ts_event
        rreq = HistoryRequest(symbol=sym, timeframe=TF_1M, start_ts=rstart,end_ts=end_ts)
        rbars = src.get_history(rreq)
        assert rbars
        assert rbars[0].ts_event >= rstart
        print(f"History date_range OK (got {len(rbars)} bars).")

    src.close()
    provider.close_all()
    print("ONLINE DBSource OK")


def main() -> None:
    test_offline_enforce_tuple_rows()

    if _have_online_env():
        test_online_stream_and_history()
    else:
        print("\n(ONLINE tests skipped: set MYSQL_HOST/MYSQL_USER/MYSQL_PASSWORD to enable.)")

    print("\nAll DBSource manual tests passed ✅")


if __name__ == "__main__":
    main()
