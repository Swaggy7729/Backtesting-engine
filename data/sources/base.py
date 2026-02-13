from __future__ import annotations

from dataclasses import dataclass

from typing import Optional, List, Iterable, Sequence

from enum import Enum
from datetime import datetime, time, date
from abc import ABC, abstractmethod

from data.timeframe import Timeframe
from data.types import HistoryRequest
from data.types import Bar, DateRange





class EndOfData(Exception):
    """
    Raised when a streaming source has no more bars to emit.

    You may also choose to return None instead of raising; but raising is explicit
    and makes it harder to accidentally treat 'no bar' as a valid bar.
    """
    pass

class IDataSource(ABC):
    """
    Abstract interface for any market data source.

    Contract / conventions:
    - One bar is represented as a `Bar` from data.types.
    - All timestamps are treated as ET in this project (naive datetimes interpreted as ET).
    - `symbol` may be either:
        (a) a specific contract symbol, e.g. "CLF24"
        (b) a logical/continuous symbol, e.g. "CL_CONT"
      A roll-aware datasource may internally map logical symbols to active underlying contracts.
    - Session boundaries / roll boundaries:
        - We do NOT create synthetic "no-trade" bars across true session breaks or roll switches.
        - Implementations may tag the first real bar after a boundary with `Bar.session_start=True`.
    - This interface does NOT force gap-fill behavior. Gap-fill (NO_TRADE_BAR)
      is typically implemented in the DataHandler or in a wrapping transform layer.

    Typical pipeline shape:
        source -> window_filter -> gap_fill -> resample -> cache
    """

    @abstractmethod
    def initialize(
        self,
        *,
        symbols: Sequence[str],
        base_timeframe: Timeframe,
        date_range: DateRange,
    ) -> None:
        """
        Prepare internal state and validate configuration.

        `base_timeframe` here refers to the physical/raw storage timeframe
        being streamed (e.g., 1m or 1D).
        """
        raise NotImplementedError


    @abstractmethod
    def get_next_bar(self, symbol: str) -> Bar:
        """
        Streaming API: return the next bar for a given symbol.

        - Must return bars strictly increasing by ts_event.
        - When exhausted, should raise EndOfData.
        """
        raise NotImplementedError
    
    @abstractmethod
    def get_latest_bar(self, symbol: str) -> Optional[Bar]:
        """
        Return the most recently emitted bar for `symbol`, if any.

        This is useful for strategies/indicators that need "current" state
        without asking for history again.
        """
        raise NotImplementedError

    @abstractmethod
    def get_history(self, req: HistoryRequest) -> List[Bar]:
        """
        Historical API: return bars for a symbol/timeframe.

        Behavior:
        - If req.last_n is provided: return last_n bars (ending at the latest known point).
        - If req.date_range is provided: return all bars within the range.
        - The returned bars must be sorted by ts_event ascending.
        """
        raise NotImplementedError

    @abstractmethod
    def close(self) -> None:
        """Release resources (DB connections, file handles, etc.)."""
        raise NotImplementedError
    

class DataSourceWrapper(IDataSource):
    """
    Convenience wrapper to build transform chains.

    You can wrap an IDataSource with another IDataSource that modifies output,
    e.g. WindowFilterSource(GapFillSource(DBSource(...))).

    Implementations can override whichever methods they need.
    """

    def __init__(self, inner: IDataSource) -> None:
        self.inner = inner

    def initialize(self, *, symbols: Sequence[str], base_timeframe: Timeframe, date_range: DateRange) -> None:
        self.inner.initialize(symbols=symbols, base_timeframe=base_timeframe, date_range=date_range)

    def get_next_bar(self, symbol: str) -> Bar:
        return self.inner.get_next_bar(symbol)

    def get_latest_bar(self, symbol: str) -> Optional[Bar]:
        return self.inner.get_latest_bar(symbol)

    def get_history(self, req: HistoryRequest) -> List[Bar]:
        return self.inner.get_history(req)

    def close(self) -> None:
        self.inner.close()

