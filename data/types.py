from __future__ import annotations
import typing
from dataclasses import dataclass
from datetime import datetime,time
from typing import Optional,Union
import re
from data.timeframe import (
    Timeframe
)
Number = Union[int|float]
@dataclass(frozen=True,slots=True)
class Bar:
    symbol:str
    ts_event: datetime
    open:float
    high:float
    low:float
    close:float
    volume: int
    timeframe: Timeframe
    session_start:bool=False
    

    def __post_init__(self) -> None:

        if not isinstance(self.symbol,str) or not self.symbol.strip():
            raise ValueError("Bar symbol should be a non empty string!!")
        if self.low>self.high:
            raise ValueError("Bar low should be lower than Bar high")
        if self.volume<0:
            raise ValueError("Bar volume should be non negative")
        if self.volume > 0:
            if not (self.low <= self.open <= self.high):
                raise ValueError("Bar open value should lie in between Bar low and Bar high")
            if not (self.low <= self.close <= self.high):
                raise ValueError("Bar close should lie in between Bar low and Bar high")


@dataclass(frozen=True,slots=True)
class WindowSpec:
    start_time: time
    end_time: time
    timezone:str= "America/New_York"
    
    def is_overnight(self) -> bool:
        """Returns True if window crosses midnight (e.g., 18:00 -> 17:00)."""
        return self.start_time > self.end_time
    
    def contains(self, t: time) -> bool:
        """
        Check if a time-of-day is inside the window.
        - Non-overnight: start <= t <= end
        - Overnight: t >= start OR t <= end
        """
        if not self.is_overnight():
            return self.start_time <= t <= self.end_time
        return t >= self.start_time or t <= self.end_time

@dataclass(frozen=True,slots=True)
class DateRange:
    start: datetime
    end:datetime

    def __post_init__(self) -> None:
        if self.start>self.end:
            raise ValueError("Starting date cannot be more than ending date")


@dataclass(frozen=True,slots=True)
class HistoryRequest:
    symbol: str
    timeframe: Timeframe
    start_ts: Optional[datetime] = None
    end_ts: Optional[datetime] = None
    last_n: Optional[int] = None
    asof_ts: Optional[datetime] = None  # if None, interpret as "latest available
    apply_window_filtering: bool = True
    apply_gap_fill: bool = True

    def __post_init__(self) -> None:
        if not isinstance(self.symbol, str) or not self.symbol.strip():
            raise ValueError("HistoryRequest.symbol must be a non-empty string.")

        has_range = self.start_ts is not None or self.end_ts is not None
        has_tail = self.last_n is not None

        if has_range and has_tail:
            raise ValueError("HistoryRequest must be either range-based or tail-based, not both.")

        if not has_range and not has_tail:
            raise ValueError("HistoryRequest must specify either (start_ts/end_ts) or last_n.")

        if has_range:
            if self.start_ts is None or self.end_ts is None:
                raise ValueError("Range-based HistoryRequest requires both start_ts and end_ts.")
            if self.end_ts < self.start_ts:
                raise ValueError("HistoryRequest.end_ts cannot be earlier than start_ts.")

        if has_tail:
            if self.last_n is None or self.last_n <= 0:
                raise ValueError("HistoryRequest.last_n must be a positive integer.")
            
    
class EndOfData(Exception):
    """Raised when a DataHandler stream for a symbol has no more bars."""
    pass





