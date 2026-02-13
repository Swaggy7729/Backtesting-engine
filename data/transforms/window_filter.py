from __future__ import annotations
from datetime import datetime, time
from dataclasses import dataclass
from data.types import WindowSpec, Bar
from typing import Iterable, List

from data.config import ET_TIMEZONE


def _validate_window(window: WindowSpec) -> None:
    """
    Project convention: all timestamps are ET and WindowSpec must also be ET.
    """
    if window.timezone != ET_TIMEZONE:
        raise ValueError(
            f"WindowSpec timezone must be {ET_TIMEZONE}. Got '{window.timezone}'."
        )
    if not isinstance(window.start_time, time) or not isinstance(window.end_time, time):
        raise ValueError("WindowSpec start_time and end_time must be datetime.time objects.")
    

def is_in_window(ts_event: datetime, window: WindowSpec) -> bool:
    """
    Return True if ts_event (bar start time) falls within the window.

    Rules:
    - If start_time < end_time: normal same-day window (inclusive start, exclusive end).
      Example: 09:45-15:30 => in-window when start <= t < end
    - If start_time > end_time: overnight window crossing midnight.
      Example: 18:00-17:00 => in-window when t >= start OR t < end
    - If start_time == end_time: treat as full-day window (always True)
      (This avoids "empty window" surprises.)
    """
    _validate_window(window)

    if not isinstance(ts_event, datetime):
        raise ValueError("ts_event must be a datetime.")

    t = ts_event.time()
    start = window.start_time
    end = window.end_time

    # Full-day window
    if start == end:
        return True

    # Same-day window
    if start < end:
        return (t >= start) and (t < end)

    # Overnight window (crosses midnight)
    return (t >= start) or (t < end)

def should_emit_bar(bar: Bar, window: WindowSpec) -> bool:
    """
    Streaming-friendly predicate for a single bar.
    """
    return is_in_window(bar.ts_event, window)

def filter_bars(bars: Iterable[Bar], window: WindowSpec) -> List[Bar]:
    """
    Filter an iterable of bars, keeping only those inside `window`.
    """
    _validate_window(window)
    out: List[Bar] = []
    for b in bars:
        if is_in_window(b.ts_event, window):
            out.append(b)
    return out





