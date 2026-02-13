# data/timeframe.py
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import re
from typing import Optional


class TimeframeKind(str, Enum):
    """Coarse category of a timeframe."""
    INTRADAY = "intraday"
    DAILY_OR_HIGHER = "daily_or_higher"


@dataclass(frozen=True, slots=True)
class Timeframe:
    """
    Represents a bar timeframe like 1m, 5m, 1h, 1D, 1W, 1M.

    Notes:
    - This module is deliberately timezone-agnostic. Your system-level contract
      (ET only) should be enforced in the data handler / validators.
    - Month ("1M") is treated as calendar month, so it is not convertible to seconds
      reliably. Use kind checks where needed.
    """
    n: int
    unit: str  # one of: "m", "h", "D", "W", "M"

    def __post_init__(self) -> None:
        if self.n <= 0:
            raise ValueError(f"Timeframe multiplier must be positive, got {self.n}.")
        if self.unit not in {"m", "h", "D", "W", "M"}:
            raise ValueError(f"Invalid timeframe unit '{self.unit}'. Use m/h/D/W/M.")

    @property
    def kind(self) -> TimeframeKind:
        return TimeframeKind.INTRADAY if self.unit in {"m", "h"} else TimeframeKind.DAILY_OR_HIGHER

    def is_intraday(self) -> bool:
        return self.kind == TimeframeKind.INTRADAY

    def is_daily_or_higher(self) -> bool:
        return self.kind == TimeframeKind.DAILY_OR_HIGHER

    def __str__(self) -> str:
        return f"{self.n}{self.unit}"

    def to_pandas_freq(self) -> str:
        """
        Convert to a pandas frequency string.
        Examples:
          1m -> '1min'
          1h -> '1H'
          1D -> '1D'
          1W -> '1W'
          1M -> '1M'
        """
        if self.unit == "m":
            return f"{self.n}min"
        if self.unit == "h":
            return f"{self.n}H"
        return f"{self.n}{self.unit}"

    def approx_seconds(self) -> Optional[int]:
        """
        Approximate duration in seconds for units that have fixed length.
        Returns None for months ('M') because month length varies.
        """
        if self.unit == "m":
            return self.n * 60
        if self.unit == "h":
            return self.n * 3600
        if self.unit == "D":
            return self.n * 86400
        if self.unit == "W":
            return self.n * 7 * 86400
        if self.unit == "M":
            return None
        raise AssertionError("Unreachable")

    def validate_compatible_with_base(self, base: "Timeframe") -> None:
        """
        Validate that this timeframe can be derived from `base` by simple aggregation
        (e.g., 5m from 1m, 1D from 1m). This is a structural check only.

        Raises ValueError if incompatible.
        """
        if base.unit == "M" and self.unit != "M":
            raise ValueError("Cannot reliably resample from monthly base to non-monthly timeframe.")
        if base.unit != "M" and self.unit == "M":
            # You can resample to month, but alignment rules are calendar-based.
            # We allow it, but the resampler must be calendar-aware.
            return

        # Fixed-second compatibility check when possible
        base_s = base.approx_seconds()
        tgt_s = self.approx_seconds()
        if base_s is None or tgt_s is None:
            return
        if tgt_s % base_s != 0:
            raise ValueError(f"Target timeframe {self} is not an integer multiple of base {base}.")


# Common canonical timeframes you mentioned
TF_1M = Timeframe(1, "m")
TF_5M = Timeframe(5, "m")
TF_15M = Timeframe(15, "m")
TF_30M = Timeframe(30, "m")
TF_1H = Timeframe(1, "h")
TF_4H = Timeframe(4, "h")
TF_1D = Timeframe(1, "D")
TF_1W = Timeframe(1, "W")
TF_1MO = Timeframe(1, "M")


_ALIAS_MAP = {
    # minutes
    "m": "m",
    "min": "m",
    "mins": "m",
    "minute": "m",
    "minutes": "m",
    # hours
    "h": "h",
    "hr": "h",
    "hrs": "h",
    "hour": "h",
    "hours": "h",
    # days
    "d": "D",
    "day": "D",
    "days": "D",
    # weeks
    "w": "W",
    "wk": "W",
    "wks": "W",
    "week": "W",
    "weeks": "W",
    # months (calendar months)
    "mo": "M",
    "mon": "M",
    "month": "M",
    "months": "M",
    "mth": "M",
    "mths": "M",
    "M": "M",  # allow literal
    "D": "D",
    "W": "W",
    "H": "h",
}


_TIMEFRAME_RE = re.compile(r"^\s*(\d+)\s*([A-Za-z]+)\s*$")


def parse_timeframe(value: str) -> Timeframe:
    """
    Parse timeframe strings like:
      '1min', '5m', '15MIN', '1hr', '4h', '1day', '1D', '1week', '1W', '1month', '1M'

    Returns a canonical Timeframe with units in {'m','h','D','W','M'}.
    """
    if not isinstance(value, str) or not value.strip():
        raise ValueError("Timeframe must be a non-empty string.")

    m = _TIMEFRAME_RE.match(value)
    if not m:
        raise ValueError(f"Invalid timeframe format '{value}'. Examples: 1min, 5m, 1hr, 1day, 1week, 1month.")

    n = int(m.group(1))
    unit_raw = m.group(2).strip()

    unit_key = unit_raw.lower()
    unit = _ALIAS_MAP.get(unit_key, _ALIAS_MAP.get(unit_raw, None))
    if unit is None:
        raise ValueError(f"Unknown timeframe unit '{unit_raw}' in '{value}'.")

    return Timeframe(n=n, unit=unit)


def normalize_timeframe(value: str) -> str:
    """Convenience: parse then return canonical string like '5m' or '1D'."""
    return str(parse_timeframe(value))
