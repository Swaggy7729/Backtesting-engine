# data/config.py
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, time
from enum import Enum
from typing import Optional

from data.timeframe import TF_1M, TF_1D
from data.timeframe import Timeframe, parse_timeframe
from data.types import DateRange, WindowSpec

ET_TIMEZONE = "America/New_York"


class MissingBarPolicy(str, Enum):
    NO_TRADE_BAR = "no_trade_bar"


class SourcePreference(str, Enum):
    FULL_HISTORY = "full_history"
    PER_DAY_TABLES = "per_day_tables"


class SymbolMode(str, Enum):
    CONTRACT = "contract"
    CONTINUOUS = "continuous"


class AdjustmentMode(str, Enum):
    BACK_ADJUST = "back_adjust"
    NONE = "none"


@dataclass(frozen=True, slots=True)
class DataHandlerConfig:
    # required (no defaults) first
    symbol: str
    base_timeframe: Timeframe
    requested_timeframe: Timeframe
    date_range: DateRange
    window: WindowSpec

    # defaults after
    symbol_mode: SymbolMode = SymbolMode.CONTRACT
    timezone: str = ET_TIMEZONE
    missing_bar_policy: MissingBarPolicy = MissingBarPolicy.NO_TRADE_BAR
    source_preference: SourcePreference = SourcePreference.FULL_HISTORY
    max_history_cache_bars: int = 5000

    # ---- roll / continuous-series knobs (only used when symbol_mode=CONTINUOUS) ----
    # If you want, you can set product explicitly (ES/CL/NG/GC) instead of inferring.
    product: Optional[str] = None

    # Identifier for where/how to load the roll schedule (table name or logical schedule key).
    # Use whichever your rolls/mysql_store.py expects; handler can pass it through.
    roll_schedule: Optional[str] = None

    # Which roll policy implementation to use (e.g., "es", "cl", "ng", "gc").
    roll_policy: Optional[str] = None

    # Back-adjust on roll boundaries (recommended for continuous series).
    adjustment_mode: AdjustmentMode = AdjustmentMode.BACK_ADJUST

    def __post_init__(self) -> None:
        if not isinstance(self.symbol, str) or not self.symbol.strip():
            raise ValueError("symbol must be a non-empty string.")

        if self.timezone != ET_TIMEZONE:
            raise ValueError(f"timezone must be {ET_TIMEZONE}.")

        if not isinstance(self.max_history_cache_bars, int) or self.max_history_cache_bars <= 0:
            raise ValueError("max_history_cache_bars must be a positive integer.")

        # Enforce your storage rule:
        # intraday requested -> 1m base, daily+ requested -> 1D base
        expected_base = TF_1M if self.requested_timeframe.is_intraday() else TF_1D
        if str(self.base_timeframe) != str(expected_base):
            raise ValueError(
                f"Invalid base_timeframe {self.base_timeframe} for requested_timeframe {self.requested_timeframe}. "
                f"Expected base_timeframe to be {expected_base}."
            )

        # Structural compatibility (e.g., 5m derived from 1m)
        if str(self.requested_timeframe) != str(self.base_timeframe):
            self.requested_timeframe.validate_compatible_with_base(self.base_timeframe)

        # If continuous mode, lightly validate optional roll knobs
        if self.symbol_mode == SymbolMode.CONTINUOUS:
            if self.product is not None and (not isinstance(self.product, str) or not self.product.strip()):
                raise ValueError("product must be a non-empty string when provided.")
            if self.roll_policy is not None and (not isinstance(self.roll_policy, str) or not self.roll_policy.strip()):
                raise ValueError("roll_policy must be a non-empty string when provided.")
            if self.roll_schedule is not None and (
                not isinstance(self.roll_schedule, str) or not self.roll_schedule.strip()
            ):
                raise ValueError("roll_schedule must be a non-empty string when provided.")


def parse_hhmm(value: str) -> time:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("Time-of-day must be a non-empty string like '09:45'.")
    parts = value.strip().split(":")
    if len(parts) != 2:
        raise ValueError(f"Invalid time-of-day '{value}'. Expected HH:MM.")
    hh = int(parts[0])
    mm = int(parts[1])
    if not (0 <= hh <= 23):
        raise ValueError(f"Hour out of range in '{value}'.")
    if not (0 <= mm <= 59):
        raise ValueError(f"Minute out of range in '{value}'.")
    return time(hour=hh, minute=mm)


def parse_window_spec(start_hhmm: str, end_hhmm: str, timezone: str = ET_TIMEZONE) -> WindowSpec:
    if timezone != ET_TIMEZONE:
        raise ValueError(f"WindowSpec timezone must be {ET_TIMEZONE}. Got '{timezone}'.")
    return WindowSpec(start_time=parse_hhmm(start_hhmm), end_time=parse_hhmm(end_hhmm), timezone=timezone)


def _parse_dt(s: str) -> datetime:
    s = s.strip()
    fmts = (
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%dT%H:%M",
        "%Y-%m-%d",  # date-only -> midnight
    )
    for fmt in fmts:
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    raise ValueError(f"Could not parse datetime '{s}'. Expected ISO-like formats.")


def parse_date_range(start: str, end: str) -> DateRange:
    if not isinstance(start, str) or not isinstance(end, str):
        raise ValueError("start and end must be strings.")
    start_dt = _parse_dt(start)
    end_dt = _parse_dt(end)
    return DateRange(start=start_dt, end=end_dt)


def build_datahandler_config(
    *,
    symbol: str,
    start: str,
    end: str,
    base_timeframe: str = "1min",
    requested_timeframe: Optional[str] = None,
    window_start: str = "00:00",
    window_end: str = "23:59",
    timezone: str = ET_TIMEZONE,
    missing_bar_policy: MissingBarPolicy = MissingBarPolicy.NO_TRADE_BAR,
    source_preference: SourcePreference = SourcePreference.FULL_HISTORY,
    max_history_cache_bars: int = 5000,
    # new
    symbol_mode: str | SymbolMode = SymbolMode.CONTRACT,
    product: Optional[str] = None,
    roll_schedule: Optional[str] = None,
    roll_policy: Optional[str] = None,
    adjustment_mode: str | AdjustmentMode = AdjustmentMode.BACK_ADJUST,
) -> DataHandlerConfig:
    dr = parse_date_range(start, end)

    req_tf = parse_timeframe(requested_timeframe) if requested_timeframe else parse_timeframe(base_timeframe)
    base_tf = TF_1M if req_tf.is_intraday() else TF_1D
    win = parse_window_spec(window_start, window_end, timezone=timezone)

    # normalize enums if passed as strings
    if isinstance(symbol_mode, str):
        try:
            symbol_mode_enum = SymbolMode(symbol_mode)
        except ValueError as e:
            raise ValueError("symbol_mode must be 'contract' or 'continuous'.") from e
    else:
        symbol_mode_enum = symbol_mode

    if isinstance(adjustment_mode, str):
        try:
            adj_enum = AdjustmentMode(adjustment_mode)
        except ValueError as e:
            raise ValueError("adjustment_mode must be 'back_adjust' or 'none'.") from e
    else:
        adj_enum = adjustment_mode

    return DataHandlerConfig(
        symbol=symbol,
        base_timeframe=base_tf,
        requested_timeframe=req_tf,
        date_range=dr,
        window=win,
        symbol_mode=symbol_mode_enum,
        timezone=timezone,
        missing_bar_policy=missing_bar_policy,
        source_preference=source_preference,
        max_history_cache_bars=max_history_cache_bars,
        product=product,
        roll_schedule=roll_schedule,
        roll_policy=roll_policy,
        adjustment_mode=adj_enum,
    )
