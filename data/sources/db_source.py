from __future__ import annotations
from typing import Optional, List, Dict, Sequence, Iterable, Any, Tuple

from data.source_registry import SourceRegistry, TableRef
from data.timeframe import Timeframe
from data.sources.base import EndOfData, IDataSource
from data.types import HistoryRequest


from data.types import Bar, DateRange


from dataclasses import dataclass



@dataclass(frozen=True, slots=True)
class DBSourceConfig:
    """
    Configuration for DBSource.

    `fetch_batch_size` controls how many rows we fetch per round-trip when streaming bars.
    """
    fetch_batch_size: int = 10_000

    def __post_init__(self) -> None:
        if not isinstance(self.fetch_batch_size, int) or self.fetch_batch_size <= 0:
            raise ValueError("fetch_batch_size must be a positive integer.")
        

class DBSource(IDataSource):
    """
    MySQL-backed IDataSource.

    Responsibilities:
    - Use SourceRegistry to route (symbol, raw timeframe) -> (db, table)
    - Stream bars per symbol (get_next_bar)
    - Provide history pulls (get_history)
    - Convert DB rows -> Bar objects

    Non-responsibilities (handled elsewhere):
    - window filtering (session windows)
    - gap fill (NO_TRADE_BAR)
    - resampling (5m, 1h, 1w, etc.)
    """

    def __init__(
        self,
        *,
        registry: SourceRegistry,
        connection_provider: Any,
        config: Optional[DBSourceConfig] = None,
    ) -> None:
        """
        Parameters
        ----------
        registry:
            SourceRegistry mapping (symbol, timeframe) -> physical table.
        connection_provider:
            An object that can provide DB-API connections per database name.

            Expected minimal interface:
              - get_connection(db_name: str) -> connection
            Where `connection.cursor()` returns a DB-API cursor supporting:
              - execute(sql, params)
              - fetchone(), fetchmany(n)
              - close()

            You will implement this in data/db/connection.py.
        """
        self._registry = registry
        self._cp = connection_provider
        self._cfg = config or DBSourceConfig()

        self._initialized: bool = False
        self._symbols: Tuple[str, ...] = ()
        self._base_timeframe: Optional[Timeframe] = None
        self._date_range: Optional[DateRange] = None

        # Per-symbol streaming state
        self._tables: Dict[str, TableRef] = {}
        self._cursors: Dict[str, Any] = {}
        self._buffers: Dict[str, List[Tuple[Any,...]]] = {}
        self._buffer_idx: Dict[str, int] = {}
        self._latest: Dict[str, Bar] = {}
        self._exhausted: Dict[str, bool] = {}

        # For streaming queries, we keep one connection per db_name
        self._conns: Dict[str, Any] = {}

    # ---------------- IDataSource API ----------------

    def initialize(
        self,
        *,
        symbols: Sequence[str],
        base_timeframe: Timeframe,
        date_range: DateRange,
    ) -> None:
        if not symbols:
            raise ValueError("symbols must be a non-empty list/sequence.")

        # Normalize symbols (keep order, strip)
        cleaned: List[str] = []
        for s in symbols:
            if not isinstance(s, str) or not s.strip():
                raise ValueError("All symbols must be non-empty strings.")
            cleaned.append(s.strip())

        self._symbols = tuple(cleaned)
        self._base_timeframe = base_timeframe
        self._date_range = date_range

        if not self._registry.is_supported_raw_timeframe(base_timeframe):
            raise ValueError(
                f"DBSource only supports raw stored timeframes. Got {base_timeframe}."
            )

        # Resolve tables for each symbol at the raw timeframe
        self._tables = {sym: self._registry.get_raw_table(symbol=sym, timeframe=base_timeframe) for sym in self._symbols}

        # Reset per-symbol state
        self._cursors.clear()
        self._buffers = {sym: [] for sym in self._symbols}
        self._buffer_idx = {sym: 0 for sym in self._symbols}
        self._latest.clear()
        self._exhausted = {sym: False for sym in self._symbols}

        # Prepare streaming cursors (one per symbol)
        for sym in self._symbols:
            self._open_stream(sym)

        self._initialized = True

    def get_next_bar(self, symbol: str) -> Bar:
        self._ensure_initialized()
        sym = self._normalize_symbol(symbol)

        if self._exhausted.get(sym, False):
            raise EndOfData()

        # Ensure buffer has at least one available row
        if not self._buffer_has_next(sym):
            self._fill_buffer(sym)

        if not self._buffer_has_next(sym):
            self._exhausted[sym] = True
            raise EndOfData()

        row = self._buffers[sym][self._buffer_idx[sym]]
        self._buffer_idx[sym] += 1

        assert self._base_timeframe is not None
        bar = self._row_to_bar(sym, row, timeframe=self._base_timeframe)  # raw timeframe
        self._latest[sym] = bar
        return bar

    def get_latest_bar(self, symbol: str) -> Optional[Bar]:
        self._ensure_initialized()
        sym = self._normalize_symbol(symbol)
        return self._latest.get(sym)

    def get_history(self, req: HistoryRequest) -> List[Bar]:
        self._ensure_initialized()
        sym = self._normalize_symbol(req.symbol)

        # DBSource only returns raw stored timeframe bars.
        # Resampling is done in transforms/resample.py or handler.py.
        if self._base_timeframe is None:
            raise RuntimeError("DBSource not initialized.")
        if str(req.timeframe) != str(self._base_timeframe):
            raise ValueError(
                f"DBSource can only serve raw timeframe {self._base_timeframe}. "
                f"Requested {req.timeframe}. Resampling must be handled above DBSource."
            )

        table = self._tables[sym]
        conn = self._get_conn(table.db_name)
        cur = conn.cursor()

        try:
            if req.last_n is not None:
                # Pull last N within the initialized date_range (defensive)
                dr = self._date_range
                if dr is None:
                    raise RuntimeError("DBSource not initialized with date_range.")

                sql = (
                    f"SELECT ts_event, `open`, high, low, `close`, volume, symbol "
                    f"FROM `{table.table_name}` "
                    f"WHERE symbol = %s AND ts_event >= %s AND ts_event < %s "
                    f"ORDER BY ts_event DESC "
                    f"LIMIT %s"
                )
                cur.execute(sql, (sym, dr.start, dr.end, req.last_n))
                rows = cur.fetchall() or []
                self._enforce_tuple_rows(rows, context="get_history(last_n)")
                rows = list(rows)
                rows.reverse()  # back to ascending
            else:
                # Range-based request: use start_ts/end_ts
                if req.start_ts is None or req.end_ts is None:
                    raise ValueError("Range-based HistoryRequest requires both start_ts and end_ts.")

                sql = (
                    f"SELECT ts_event, `open`, high, low, `close`, volume, symbol "
                    f"FROM `{table.table_name}` "
                    f"WHERE symbol = %s AND ts_event >= %s AND ts_event < %s "
                    f"ORDER BY ts_event ASC"
                )
                cur.execute(sql, (sym, req.start_ts, req.end_ts))
                rows = cur.fetchall() or []
                self._enforce_tuple_rows(rows, context="get_history(range)")

            return [self._row_to_bar(sym, r, timeframe=req.timeframe) for r in rows]
        finally:
            cur.close()

    def close(self) -> None:
        # Close cursors
        for cur in list(self._cursors.values()):
            try:
                cur.close()
            except Exception:
                pass
        self._cursors.clear()

        if hasattr(self._cp, "close_all") and callable(getattr(self._cp, "close_all")):
            try:
                self._cp.close_all()
            except Exception:
                pass
        else:
            # Fallback: close cached conns if provider doesn't support close_all
            for conn in list(self._conns.values()):
                try:
                    conn.close()
                except Exception:
                    pass
        self._conns.clear()

        self._initialized = False

        

    # ---------------- Internal helpers ----------------

    def _ensure_initialized(self) -> None:
        if not self._initialized:
            raise RuntimeError("DBSource is not initialized. Call initialize(...) first.")

    def _normalize_symbol(self, symbol: str) -> str:
        if not isinstance(symbol, str) or not symbol.strip():
            raise ValueError("symbol must be a non-empty string.")
        return symbol.strip()

    def _get_conn(self, db_name: str) -> Any:
        if db_name in self._conns:
            return self._conns[db_name]
        conn = self._cp.get_connection(db_name)
        self._conns[db_name] = conn
        return conn

    def _open_stream(self, symbol: str) -> None:
        """Open a streaming cursor for a symbol."""
        table = self._tables[symbol]
        conn = self._get_conn(table.db_name)

        # Important: DB-API cursor type differs by driver (mysql-connector, pymysql, etc.)
        cur = conn.cursor()

        dr = self._date_range
        if dr is None:
            raise RuntimeError("DBSource not initialized with date_range.")

        sql = (
            f"SELECT ts_event, `open`, high, low, `close`, volume, symbol "
            f"FROM `{table.table_name}` "
            f"WHERE symbol = %s AND ts_event >= %s AND ts_event < %s "
            f"ORDER BY ts_event ASC"
        )
        cur.execute(sql, (symbol, dr.start, dr.end))

        self._cursors[symbol] = cur
        self._buffers[symbol] = []
        self._buffer_idx[symbol] = 0

    def _buffer_has_next(self, symbol: str) -> bool:
        buf = self._buffers[symbol]
        idx = self._buffer_idx[symbol]
        return idx < len(buf)

    def _fill_buffer(self, symbol: str) -> None:
        """Fetch the next batch of rows into the per-symbol buffer."""
        cur = self._cursors.get(symbol)
        if cur is None:
            # Should not happen if initialized properly; treat as exhausted.
            self._buffers[symbol] = []
            self._buffer_idx[symbol] = 0
            return

        rows = cur.fetchmany(self._cfg.fetch_batch_size) or []
        self._enforce_tuple_rows(rows, context=f"stream fetchmany({self._cfg.fetch_batch_size})")
        self._buffers[symbol] = list(rows)
        self._buffer_idx[symbol] = 0
        
        if not rows:
            # Exhausted: close cursor now
            try:
                cur.close()
            except Exception:
                pass
            self._cursors.pop(symbol, None)

    def _enforce_tuple_rows(self, rows: Any, *, context: str) -> None:
        """
        Enforce that cursor returns tuple rows.

        If you accidentally configured DictCursor, rows will be dicts and the rest of this
        module will break silently. We fail fast with a clear message.
        """
        if not rows:
            return
        first = rows[0]
        if isinstance(first, dict):
            raise TypeError(
                f"DBSource expects tuple rows, but got dict rows in {context}. "
                f"Fix: do NOT use pymysql.cursors.DictCursor for this datasource."
            )
        if not isinstance(first, tuple):
            raise TypeError(
                f"DBSource expects tuple rows, but got {type(first).__name__} in {context}."
            )
        

    def _row_to_bar(self, symbol: str, row: Tuple[Any, ...], *, timeframe: Timeframe) -> Bar:
        """
        Row shape expected from SQL:
          (ts_event, open, high, low, close, volume, symbol)
        """
        # Tuple enforcement happens at fetch time, but keep this defensive too
        if not isinstance(row, tuple):
            raise TypeError(f"Expected tuple row, got {type(row).__name__}")

        if len(row) != 7:
            raise ValueError(f"Unexpected row length {len(row)}. Expected 7 columns.")

        ts_event, o, h, l, c, v, sym_col = row

        return Bar(
            symbol=sym_col,
            timeframe=timeframe,
            ts_event=ts_event,
            open=float(o),
            high=float(h),
            low=float(l),
            close=float(c),
            volume=int(v),
        )






