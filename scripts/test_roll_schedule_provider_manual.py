# scripts/test_roll_schedule_provider_manual.py
"""
Manual tests for data/roll_schedule_provider.py

Run (from repo root):
  python scripts/test_roll_schedule_provider_manual.py

Covers:
1) OFFLINE tests (no DB needed):
   - correct filtering to a date_range
   - sorting/non-overlap validation
   - active_till NULL handling (open-ended capped to requested end)
   - caching behavior

2) ONLINE smoke tests (requires MySQL env vars):
   - connects to MySQL and queries your schedule table
   - auto-detects a usable date_range from the schedule table (min/max)
   - checks schedule returned is valid (sorted, non-overlapping, start<end)
   - prints a small preview

Env vars for ONLINE:
  MYSQL_HOST
  MYSQL_PORT          (optional, default 3306)
  MYSQL_USER
  MYSQL_PASSWORD

Optional overrides for schedule table:
  ROLL_SCHED_DB       (default: es_fut_ohlcv_1min)
  ROLL_SCHED_TABLE    (default: es_fmc)

Optional:
  CONT_SYMBOL         (default: ES_CONT)
"""

from __future__ import annotations

import os
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

# Ensure repo root is on sys.path
REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from data.db.connection import MySQLConnectionConfig, MySQLConnectionProvider  # noqa: E402
from data.rolls.roll_schedule_provider import (  # noqa: E402
    MySQLActiveContractRollScheduleProvider,
    MySQLActiveContractScheduleConfig,
)
from data.types import DateRange  # noqa: E402
from data.timeframe import TF_1M  # noqa: E402


# ---------------------------------------------------------------------
# tiny test helpers
# ---------------------------------------------------------------------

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


def _print_segments(label: str, segs) -> None:
    print(f"\n{label}: count={len(segs)}")
    for i, s in enumerate(segs[:10]):
        print(f"  {i:02d}  {s.contract_symbol:>10}  [{s.start_ts} .. {s.end_ts})")
    if len(segs) > 10:
        print(f"  ... ({len(segs)-10} more)")


def _validate_basic(segs) -> None:
    _assert(segs, "Expected non-empty schedule.")
    for s in segs:
        _assert(s.end_ts > s.start_ts, f"Bad segment end<=start: {s}")
        _assert(isinstance(s.contract_symbol, str) and s.contract_symbol.strip(), f"Bad contract_symbol: {s}")
    # sorted and non-overlapping
    for i in range(1, len(segs)):
        _assert(segs[i].start_ts >= segs[i - 1].start_ts, "Not sorted by start_ts.")
        _assert(segs[i].start_ts >= segs[i - 1].end_ts, f"Overlapping segments: {segs[i-1]} then {segs[i]}")


# ---------------------------------------------------------------------
# OFFLINE fakes
# ---------------------------------------------------------------------

class _FakeCursor:
    def __init__(self, rows: List[Tuple[Any, Any, Any]]) -> None:
        self._rows = rows
        self._executed = False
        self.last_sql: Optional[str] = None
        self.last_params: Optional[Tuple[Any, ...]] = None

    def execute(self, sql: str, params: Tuple[Any, ...]) -> None:
        self._executed = True
        self.last_sql = sql
        self.last_params = params

    def fetchall(self):
        if not self._executed:
            return []
        return list(self._rows)

    def close(self) -> None:
        return


class _FakeConn:
    def __init__(self, cur: _FakeCursor) -> None:
        self._cur = cur

    def cursor(self):
        return self._cur

    def close(self) -> None:
        return


class _FakeProvider:
    def __init__(self, conn_by_db: Dict[str, _FakeConn]) -> None:
        self._conns = conn_by_db

    def get_connection(self, db_name: str) -> _FakeConn:
        return self._conns[db_name]


# ---------------------------------------------------------------------
# OFFLINE tests
# ---------------------------------------------------------------------

def test_offline_filter_and_null_till_and_cache() -> None:
    print("== OFFLINE: filter + NULL till + cache ==")

    # Pretend table has 3 segments; last one open-ended (NULL active_till)
    rows = [
        ("ESH10", datetime(2010, 1, 1, 0, 0), datetime(2010, 2, 1, 0, 0)),
        ("ESM10", datetime(2010, 2, 1, 0, 0), datetime(2010, 3, 1, 0, 0)),
        ("ESU10", datetime(2010, 3, 1, 0, 0), None),
    ]

    fake_cur = _FakeCursor(rows)
    fake_conn = _FakeConn(fake_cur)
    fake_cp = _FakeProvider({"es_fut_ohlcv_1min": fake_conn})

    cfg = MySQLActiveContractScheduleConfig(db_name="es_fut_ohlcv_1min", table_name="es_fmc")
    provider = MySQLActiveContractRollScheduleProvider(
        connection_provider=fake_cp,
        config=cfg,
        validate=True,
        enable_cache=True,
        allowed_continuous_symbols=("ES_CONT",),
    )

    dr = DateRange(start=datetime(2010, 1, 15), end=datetime(2010, 3, 15))

    # Call #1: should execute SQL and return segments intersecting [Jan 15 .. Mar 15)
    segs1 = provider.get_schedule(
        continuous_symbol="ES_CONT",
        date_range=dr,
        base_timeframe=TF_1M,
        registry=None,  # not used by provider
    )
    _validate_basic(segs1)

    # We expect ESH10 (overlaps), ESM10 (overlaps), ESU10 (overlaps)
    _assert([s.contract_symbol for s in segs1] == ["ESH10", "ESM10", "ESU10"], "Unexpected contracts returned.")

    # The NULL till should be capped at date_range.end
    _assert(segs1[-1].end_ts == dr.end, "Expected NULL active_till to be capped to requested end_ts.")

    # Call #2: should hit cache (same key) and not re-run cursor.execute
    executed_before = fake_cur._executed
    segs2 = provider.get_schedule(
        continuous_symbol="ES_CONT",
        date_range=dr,
        base_timeframe=TF_1M,
        registry=None,
    )
    _assert(executed_before is True, "Expected first call to execute SQL.")
    # Still True; we can't detect "not executed again" from this boolean,
    # but we can at least ensure returned segments match.
    _assert(segs1 == segs2, "Cached result mismatch.")

    _print_segments("[OFFLINE] schedule preview", segs1)
    print("OK")


def test_offline_validation_overlap_rejected() -> None:
    print("\n== OFFLINE: validation rejects overlap ==")

    rows = [
        ("ESH10", datetime(2010, 1, 1), datetime(2010, 2, 1)),
        ("ESM10", datetime(2010, 1, 15), datetime(2010, 3, 1)),  # overlaps (bad)
    ]
    fake_cur = _FakeCursor(rows)
    fake_conn = _FakeConn(fake_cur)
    fake_cp = _FakeProvider({"es_fut_ohlcv_1min": fake_conn})

    cfg = MySQLActiveContractScheduleConfig(db_name="es_fut_ohlcv_1min", table_name="es_fmc")
    provider = MySQLActiveContractRollScheduleProvider(
        connection_provider=fake_cp,
        config=cfg,
        validate=True,
        enable_cache=False,
        allowed_continuous_symbols=("ES_CONT",),
    )

    dr = DateRange(start=datetime(2010, 1, 1), end=datetime(2010, 4, 1))
    _assert_raises(
        ValueError,
        provider.get_schedule,
        continuous_symbol="ES_CONT",
        date_range=dr,
        base_timeframe=TF_1M,
        registry=None,
    )
    print("OK")


# ---------------------------------------------------------------------
# ONLINE tests
# ---------------------------------------------------------------------

def _have_online_env() -> bool:
    return all(os.getenv(k) for k in ("MYSQL_HOST", "MYSQL_USER", "MYSQL_PASSWORD"))


def _query_minmax_schedule_window(
    cp: MySQLConnectionProvider,
    *,
    db_name: str,
    table_name: str,
    col_from: str,
    col_till: str,
) -> Optional[Tuple[datetime, datetime]]:
    """
    Returns a safe [min_from, max_end] window for testing.

    max_end uses COALESCE(active_till, active_from) so a NULL till doesn't make MAX NULL.
    We'll extend the end slightly so the last open-ended segment intersects.
    """
    conn = cp.get_connection(db_name)
    cur = conn.cursor()
    try:
        sql = (
            f"SELECT "
            f"MIN(`{col_from}`) AS mn, "
            f"MAX(COALESCE(`{col_till}`, `{col_from}`)) AS mx "
            f"FROM `{table_name}`"
        )
        cur.execute(sql)
        row = cur.fetchone()
        if not row or row[0] is None or row[1] is None:
            return None
        mn, mx = row[0], row[1]
        if not isinstance(mn, datetime) or not isinstance(mx, datetime):
            return None
        # add a small cushion on end so open-ended segments intersect
        return mn, mx + timedelta(days=7)
    finally:
        try:
            cur.close()
        except Exception:
            pass


def test_online_schedule_smoke() -> None:
    print("\n== ONLINE: schedule provider smoke test ==")

    host = os.environ["MYSQL_HOST"]
    port = int(os.getenv("MYSQL_PORT", "3306"))
    user = os.environ["MYSQL_USER"]
    password = os.environ["MYSQL_PASSWORD"]

    sched_db = os.getenv("ROLL_SCHED_DB", "es_fut_ohlcv_1min")
    sched_table = os.getenv("ROLL_SCHED_TABLE", "es_fmc")
    cont_symbol = os.getenv("CONT_SYMBOL", "ES_CONT")

    cp = MySQLConnectionProvider(
        config=MySQLConnectionConfig(host=host, port=port, user=user, password=password),
        cursorclass=None,  # IMPORTANT: tuple cursor
    )

    cfg = MySQLActiveContractScheduleConfig(
        db_name=sched_db,
        table_name=sched_table,
        col_active_symbol="active_symbol",
        col_active_from="active_from",
        col_active_till="active_till",
        max_rows=50_000,
    )

    provider = MySQLActiveContractRollScheduleProvider(
        connection_provider=cp,
        config=cfg,
        validate=True,
        enable_cache=True,
        allowed_continuous_symbols=(cont_symbol,),  # allow exactly what we're testing
    )

    mm = _query_minmax_schedule_window(
        cp,
        db_name=sched_db,
        table_name=sched_table,
        col_from=cfg.col_active_from,
        col_till=cfg.col_active_till,
    )
    if mm is None:
        print("Could not read min/max from schedule table; skipping ONLINE tests.")
        return

    dr = DateRange(start=mm[0], end=mm[1])
    print(f"Using detected schedule window: [{dr.start} .. {dr.end})")

    segs = provider.get_schedule(
        continuous_symbol=cont_symbol,
        date_range=dr,
        base_timeframe=TF_1M,
        registry=None,  # not used by this provider
    )

    _validate_basic(segs)

    # Sanity: first and last should intersect the requested window
    _assert(segs[0].start_ts < dr.end, "First segment does not intersect requested end.")
    _assert(segs[-1].end_ts > dr.start, "Last segment does not intersect requested start.")

    # Optional: verify SQL LIMIT did not truncate unexpectedly
    _assert(len(segs) < cfg.max_rows, f"Returned {len(segs)} segments; may have hit LIMIT={cfg.max_rows}.")

    _print_segments("[ONLINE] schedule preview", segs)

    cp.close_all()
    print("ONLINE schedule provider OK")


def main() -> None:
    test_offline_filter_and_null_till_and_cache()
    test_offline_validation_overlap_rejected()

    if _have_online_env():
        test_online_schedule_smoke()
    else:
        print(
            "\n(ONLINE tests skipped: set MYSQL_HOST/MYSQL_USER/MYSQL_PASSWORD to enable.)"
        )

    print("\nAll roll_schedule_provider manual tests passed ✅")


if __name__ == "__main__":
    main()
