# data/roll_schedule_provider.py
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from data.sources.rolling_source import IRollScheduleProvider, RollSegment
from data.source_registry import SourceRegistry
from data.timeframe import Timeframe
from data.types import DateRange


@dataclass(frozen=True, slots=True)
class MySQLActiveContractScheduleConfig:
    """
    Reads a roll schedule from a MySQL table that looks like:

      active_symbol   VARCHAR
      active_from     DATETIME
      active_till     DATETIME   (nullable)

    Meaning:
      - active_symbol is the contract used for the continuous series
      - active_from is inclusive
      - active_till is exclusive (recommended)
        If active_till is NULL -> treat as open-ended.

    This provider returns RollSegments with interval convention [start_ts, end_ts).

    IMPORTANT:
    - This is a "schedule DB", not the OHLCV DB.
      You told me your schedule lives in: es_fut_ohlcv_1min.es_fmc
      We'll query that.
    """

    db_name: str = "es_fut_ohlcv_1min"
    table_name: str = "es_fmc"

    col_active_symbol: str = "active_symbol"
    col_active_from: str = "active_from"
    col_active_till: str = "active_till"

    # Safety caps
    max_rows: int = 10_000

    def __post_init__(self) -> None:
        if not isinstance(self.db_name, str) or not self.db_name.strip():
            raise ValueError("db_name must be a non-empty string.")
        if not isinstance(self.table_name, str) or not self.table_name.strip():
            raise ValueError("table_name must be a non-empty string.")
        for c in (self.col_active_symbol, self.col_active_from, self.col_active_till):
            if not isinstance(c, str) or not c.strip():
                raise ValueError("Column names must be non-empty strings.")
        if not isinstance(self.max_rows, int) or self.max_rows <= 0:
            raise ValueError("max_rows must be a positive integer.")


class MySQLActiveContractRollScheduleProvider(IRollScheduleProvider):
    """
    Roll schedule provider for your schema:
      active_symbol, active_from, active_till

    It does NOT require roll_policy / roll_schedule / base_timeframe columns.
    It simply returns the segment list intersecting date_range.

    continuous_symbol:
      - You can pass "ES_CONT" (ignored for SQL filtering in this minimal version),
        OR (optionally) you can enforce that only ES_CONT is supported.

    If later you add a column like `continuous_symbol` or `product`,
    we can filter on it. For now, this assumes the table is already for ES only.
    """

    def __init__(
        self,
        *,
        connection_provider: Any,
        config: Optional[MySQLActiveContractScheduleConfig] = None,
        validate: bool = True,
        enable_cache: bool = True,
        allowed_continuous_symbols: Optional[Tuple[str, ...]] = ("ES_CONT",),
    ) -> None:
        self._cp = connection_provider
        self._cfg = config or MySQLActiveContractScheduleConfig()
        self._validate = bool(validate)
        self._enable_cache = bool(enable_cache)
        self._allowed_continuous_symbols = tuple(allowed_continuous_symbols) if allowed_continuous_symbols else None

        # cache key -> list[RollSegment]
        self._cache: Dict[Tuple[str, str, datetime, datetime], List[RollSegment]] = {}

    def get_schedule(
        self,
        *,
        continuous_symbol: str,
        date_range: DateRange,
        base_timeframe: Timeframe,
        registry: SourceRegistry,
        product: Optional[str] = None,
        roll_policy: Optional[str] = None,
        roll_schedule: Optional[str] = None,
    ) -> List[RollSegment]:
        # base_timeframe/registry/product/roll_policy/roll_schedule are part of the interface,
        # but your current schedule table doesn't need them.
        _ = base_timeframe
        _ = registry
        _ = product
        _ = roll_policy
        _ = roll_schedule

        if not isinstance(continuous_symbol, str) or not continuous_symbol.strip():
            raise ValueError("continuous_symbol must be a non-empty string.")
        cont = continuous_symbol.strip()

        if self._allowed_continuous_symbols is not None and cont not in self._allowed_continuous_symbols:
            raise ValueError(
                f"Unknown continuous symbol {cont!r} for this provider. "
                f"Allowed: {self._allowed_continuous_symbols}"
            )

        if not isinstance(date_range, DateRange):
            raise ValueError("date_range must be a DateRange.")
        if date_range.start >= date_range.end:
            raise ValueError("date_range.start must be < date_range.end.")

        cache_key = (cont, self._cfg.table_name, date_range.start, date_range.end)
        if self._enable_cache and cache_key in self._cache:
            return list(self._cache[cache_key])

        segs = self._query(cont=cont, date_range=date_range)

        if self._validate:
            self._validate_schedule(segs, cont)

        if self._enable_cache:
            self._cache[cache_key] = list(segs)

        return segs

    def _query(self, *, cont: str, date_range: DateRange) -> List[RollSegment]:
        # NOTE: cont currently not used in SQL because table is ES-only.
        _ = cont

        conn = self._cp.get_connection(self._cfg.db_name)
        cur = conn.cursor()

        # Intersection logic for [start,end):
        # segment intersects requested window if:
        #   active_from < req.end AND (active_till > req.start OR active_till IS NULL)
        sql = (
            f"SELECT "
            f"  {self._q(self._cfg.col_active_symbol)}, "
            f"  {self._q(self._cfg.col_active_from)}, "
            f"  {self._q(self._cfg.col_active_till)} "
            f"FROM {self._q(self._cfg.table_name)} "
            f"WHERE {self._q(self._cfg.col_active_from)} < %s "
            f"  AND ( {self._q(self._cfg.col_active_till)} > %s OR {self._q(self._cfg.col_active_till)} IS NULL ) "
            f"ORDER BY {self._q(self._cfg.col_active_from)} ASC "
            f"LIMIT %s"
        )

        params = (date_range.end, date_range.start, self._cfg.max_rows)

        try:
            cur.execute(sql, params)
            rows = cur.fetchall() or []
        finally:
            try:
                cur.close()
            except Exception:
                pass

        segs: List[RollSegment] = []
        for r in rows:
            if not isinstance(r, tuple) or len(r) != 3:
                raise TypeError(
                    "Expected tuple rows (active_symbol, active_from, active_till), "
                    f"got {type(r).__name__}: {r}"
                )

            active_symbol, active_from, active_till = r

            if not isinstance(active_symbol, str) or not active_symbol.strip():
                raise ValueError(f"Bad active_symbol: {active_symbol!r}")
            if not isinstance(active_from, datetime):
                raise TypeError(f"active_from must be datetime, got {active_from!r}")

            # NULL active_till => open-ended; cap to requested end so downstream segments remain finite
            if active_till is None:
                end_ts = date_range.end
            else:
                if not isinstance(active_till, datetime):
                    raise TypeError(f"active_till must be datetime or NULL, got {active_till!r}")
                end_ts = active_till

            # Build [start,end)
            segs.append(
                RollSegment(
                    start_ts=active_from,
                    end_ts=end_ts,
                    contract_symbol=active_symbol.strip(),
                )
            )

        return segs

    @staticmethod
    def _q(name: str) -> str:
        # Identifier quoting. Column/table names come from config (not user input).
        return f"`{name}`"

    @staticmethod
    def _validate_schedule(segs: List[RollSegment], continuous_symbol: str) -> None:
        if not segs:
            raise ValueError(f"Empty roll schedule for {continuous_symbol!r}.")

        # start<end
        for s in segs:
            if s.end_ts <= s.start_ts:
                raise ValueError(f"Bad segment (end<=start) for {continuous_symbol!r}: {s}")

        # sorted by start_ts
        for i in range(1, len(segs)):
            if segs[i].start_ts < segs[i - 1].start_ts:
                raise ValueError(f"Schedule for {continuous_symbol!r} not sorted by start_ts.")

        # non-overlapping (allow exact touch where next.start == prev.end)
        for i in range(1, len(segs)):
            if segs[i].start_ts < segs[i - 1].end_ts:
                raise ValueError(
                    f"Schedule for {continuous_symbol!r} overlaps: {segs[i-1]} then {segs[i]}"
                )

    def clear_cache(self) -> None:
        self._cache.clear()
