# data/handler.py
from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Deque, Dict, List, Optional, Sequence
from collections import deque

from data.config import DataHandlerConfig, SymbolMode, AdjustmentMode
from data.sources.base import EndOfData, IDataSource
from data.sources.db_source import DBSource, DBSourceConfig
from data.sources.rolling_source import RollingSource
from data.transforms.window_filter import is_in_window
from data.transforms.gap_fill import DEFAULT_GAP_THRESHOLD_MINUTES, gap_fill_bars
from data.transforms.resample import resample_bars
from data.types import Bar, HistoryRequest


def _aggregate_bucket(bucket: List[Bar], target_tf) -> Bar:
    """
    Same aggregation rules as transforms/resample.py:
      open  = first.open
      high  = max(high)
      low   = min(low)
      close = last.close
      vol   = sum(volume)
      ts_event = first.ts_event
      session_start carried from first bar in bucket
    """
    if not bucket:
        raise ValueError("Internal error: cannot aggregate an empty bucket.")

    first = bucket[0]
    last = bucket[-1]

    o = float(first.open)
    h = max(float(b.high) for b in bucket)
    l = min(float(b.low) for b in bucket)
    c = float(last.close)
    v = int(sum(int(b.volume) for b in bucket))

    return Bar(
        symbol=first.symbol,
        ts_event=first.ts_event,
        open=o,
        high=h,
        low=l,
        close=c,
        volume=v,
        timeframe=target_tf,
        session_start=bool(first.session_start),
    )


@dataclass
class _StreamState:
    """
    Per-symbol streaming state used by DataHandler.

    Pipeline (streaming):
      source.get_next_bar -> window_filter -> gap_fill -> resample -> output
    """
    # gap-fill state
    prev_real: Optional[Bar] = None
    pending_base: Deque[Bar] = None

    # resample state
    bucket: List[Bar] = None
    bucket_size: Optional[int] = None
    pending_out: Deque[Bar] = None

    # termination
    exhausted: bool = False

    def __post_init__(self) -> None:
        if self.pending_base is None:
            self.pending_base = deque()
        if self.bucket is None:
            self.bucket = []
        if self.pending_out is None:
            self.pending_out = deque()


class DataHandler:
    """
    High-level orchestrator for the data module.

    Responsibilities:
    - Build the correct datasource based on DataHandlerConfig:
        * SymbolMode.CONTRACT   -> DBSource
        * SymbolMode.CONTINUOUS -> RollingSource (wraps DBSource internally)
    - Apply transforms in order:
        source -> window_filter -> gap_fill -> resample
    - Provide:
        - streaming API: get_next_bar / get_latest_bar
        - history API: get_history(req)

    Notes:
    - All timestamps are treated as ET (naive datetime interpreted as America/New_York).
    """

    def __init__(
        self,
        *,
        config: DataHandlerConfig,
        registry: Any,
        connection_provider: Any,
        dbsource_config: Optional[DBSourceConfig] = None,
        gap_threshold_minutes: int = DEFAULT_GAP_THRESHOLD_MINUTES,
        # Used only for SymbolMode.CONTINUOUS
        roll_schedule_provider: Optional[Any] = None,
        adjustment_mode: AdjustmentMode = AdjustmentMode.BACK_ADJUST,
        roll_policy: Optional[str] = None,
        roll_schedule: Optional[str] = None,
        product: Optional[str] = None,
    ) -> None:
        self._cfg = config
        self._registry = registry
        self._cp = connection_provider
        self._db_cfg = dbsource_config or DBSourceConfig()

        if not isinstance(gap_threshold_minutes, int) or gap_threshold_minutes <= 0:
            raise ValueError("gap_threshold_minutes must be a positive integer.")
        self._gap_threshold = timedelta(minutes=gap_threshold_minutes)

        # continuous wiring
        self._roll_schedule_provider = roll_schedule_provider
        self._adjustment_mode = adjustment_mode
        self._roll_policy = roll_policy
        self._roll_schedule = roll_schedule
        self._product = product

        self._source: Optional[IDataSource] = None
        self._states: Dict[str, _StreamState] = {}
        self._latest: Dict[str, Bar] = {}
        self._initialized: bool = False

    # ---------------------------------------------------------------------
    # Lifecycle
    # ---------------------------------------------------------------------

    def initialize(self, *, symbols: Optional[Sequence[str]] = None) -> None:
        """
        Initialize underlying datasource and per-symbol stream states.

        If symbols is None, uses [config.symbol].
        """
        if self._initialized:
            return

        syms = list(symbols) if symbols is not None else [self._cfg.symbol]
        if not syms:
            raise ValueError("symbols must be non-empty.")

        clean: List[str] = []
        for s in syms:
            if not isinstance(s, str) or not s.strip():
                raise ValueError("All symbols must be non-empty strings.")
            clean.append(s.strip())

        # Choose datasource
        if self._cfg.symbol_mode == SymbolMode.CONTRACT:
            src: IDataSource = DBSource(
                registry=self._registry,
                connection_provider=self._cp,
                config=self._db_cfg,
            )

        elif self._cfg.symbol_mode == SymbolMode.CONTINUOUS:
            if self._roll_schedule_provider is None:
                raise ValueError("SymbolMode.CONTINUOUS requires roll_schedule_provider passed to DataHandler.")

            src = RollingSource(
                registry=self._registry,
                connection_provider=self._cp,
                roll_schedule_provider=self._roll_schedule_provider,
                dbsource_config=self._db_cfg,
                product=self._product,
                roll_policy=self._roll_policy,
                roll_schedule=self._roll_schedule,
                adjustment_mode=self._adjustment_mode,
            )
        else:
            raise ValueError(f"Unknown SymbolMode: {self._cfg.symbol_mode}")

        # Initialize datasource at the storage base timeframe
        src.initialize(
            symbols=clean,
            base_timeframe=self._cfg.base_timeframe,
            date_range=self._cfg.date_range,
        )

        self._source = src
        self._states = {sym: _StreamState() for sym in clean}
        self._latest.clear()
        self._initialized = True

    def close(self) -> None:
        if self._source is not None:
            try:
                self._source.close()
            except Exception:
                pass
        self._source = None
        self._states.clear()
        self._latest.clear()
        self._initialized = False

    # ---------------------------------------------------------------------
    # Streaming API
    # ---------------------------------------------------------------------

    def get_next_bar(self, symbol: Optional[str] = None) -> Bar:
        """
        Return next bar at config.requested_timeframe after applying transforms.
        """
        self._ensure_initialized()
        sym = self._norm_symbol(symbol or self._cfg.symbol)

        st = self._states[sym]
        if st.exhausted:
            raise EndOfData()

        while not st.pending_out:
            self._produce_more(sym)
            if st.exhausted and not st.pending_out:
                raise EndOfData()

        out = st.pending_out.popleft()
        self._latest[sym] = out
        return out

    def get_latest_bar(self, symbol: Optional[str] = None) -> Optional[Bar]:
        self._ensure_initialized()
        sym = self._norm_symbol(symbol or self._cfg.symbol)
        return self._latest.get(sym)

    # ---------------------------------------------------------------------
    # History API
    # ---------------------------------------------------------------------

    def get_history(self, req: HistoryRequest) -> List[Bar]:
        """
        Return history bars at req.timeframe, applying transforms according to:
          - req.apply_window_filtering
          - req.apply_gap_fill

        Contract:
        - Raw pull is at config.base_timeframe (1m or 1D).
        - Window filter then gap fill then resample.
        """
        self._ensure_initialized()
        if self._source is None:
            raise RuntimeError("DataHandler internal error: source is None after initialization.")

        # IMPORTANT: for both CONTRACT and CONTINUOUS, the symbol key is the handler's symbol key.
        # - CONTRACT: contract symbol (e.g., ESH11)
        # - CONTINUOUS: continuous symbol (e.g., ES_CONT)
        sym = self._norm_symbol(req.symbol)

        base_tf = self._cfg.base_timeframe
        requested_tf = req.timeframe

        # DBSource and RollingSource both enforce "raw only" timeframe == base_tf
        base_req = HistoryRequest(
            symbol=sym,
            timeframe=base_tf,
            start_ts=req.start_ts,
            end_ts=req.end_ts,
            last_n=req.last_n,
            asof_ts=req.asof_ts,
            apply_window_filtering=req.apply_window_filtering,
            apply_gap_fill=req.apply_gap_fill,
        )
        raw = self._source.get_history(base_req)

        if req.apply_window_filtering:
            raw = [b for b in raw if is_in_window(b.ts_event, self._cfg.window)]

        if req.apply_gap_fill and base_tf.is_intraday():
            raw = gap_fill_bars(raw, gap_threshold_minutes=int(self._gap_threshold.total_seconds() // 60))

        if str(requested_tf) != str(base_tf):
            raw = resample_bars(raw, target_timeframe=requested_tf)

        return raw

    # ---------------------------------------------------------------------
    # Internal mechanics (streaming)
    # ---------------------------------------------------------------------

    def _ensure_initialized(self) -> None:
        if not self._initialized:
            self.initialize()

    def _norm_symbol(self, symbol: str) -> str:
        if not isinstance(symbol, str) or not symbol.strip():
            raise ValueError("symbol must be a non-empty string.")
        s = symbol.strip()
        if s not in self._states:
            raise ValueError(f"Unknown symbol '{s}' for this DataHandler instance.")
        return s

    def _produce_more(self, sym: str) -> None:
        """
        Produce more output bars for sym and place them in st.pending_out.
        Streaming pipeline: window_filter -> gap_fill -> resample
        """
        if self._source is None:
            raise RuntimeError("DataHandler internal error: source is None.")

        st = self._states[sym]
        base_tf = self._cfg.base_timeframe
        req_tf = self._cfg.requested_timeframe

        # Step A: ensure we have at least one base bar ready (real or synthetic)
        if not st.pending_base:
            self._fill_pending_base(sym)

        # If still none, we might be exhausted; flush resampler bucket if needed
        if not st.pending_base:
            if str(req_tf) != str(base_tf) and st.bucket:
                st.pending_out.append(_aggregate_bucket(st.bucket, req_tf))
                st.bucket = []
            st.exhausted = True
            return

        # Step B: consume base bars into resampler (or direct output)
        while st.pending_base and not st.pending_out:
            b = st.pending_base.popleft()

            if str(req_tf) == str(base_tf):
                st.pending_out.append(b)
                continue

            if st.bucket_size is None:
                base_s = base_tf.approx_seconds()
                tgt_s = req_tf.approx_seconds()
                if base_s is None or tgt_s is None:
                    raise ValueError("Streaming resample does not support month-based timeframes.")
                if tgt_s < base_s or (tgt_s % base_s != 0):
                    raise ValueError(f"requested_timeframe {req_tf} must be an integer multiple of base {base_tf}.")
                st.bucket_size = int(tgt_s // base_s)

            # Do not span across session boundaries
            if b.session_start and st.bucket:
                st.pending_out.append(_aggregate_bucket(st.bucket, req_tf))
                st.bucket = []

            st.bucket.append(b)

            if len(st.bucket) == st.bucket_size:
                st.pending_out.append(_aggregate_bucket(st.bucket, req_tf))
                st.bucket = []

    def _fill_pending_base(self, sym: str) -> None:
        """
        Pull next *real* bar from source (post-window-filter),
        apply streaming gap-fill, queue into st.pending_base.
        """
        if self._source is None:
            raise RuntimeError("DataHandler internal error: source is None.")

        st = self._states[sym]
        base_tf = self._cfg.base_timeframe

        # Pull until we find a bar passing window filter (or hit EndOfData)
        cur: Optional[Bar] = None
        while True:
            try:
                nxt = self._source.get_next_bar(sym)
            except EndOfData:
                cur = None
                break

            if is_in_window(nxt.ts_event, self._cfg.window):
                cur = nxt
                break

        if cur is None:
            return

        # If base not intraday, or gap-fill disabled: just queue
        if (not base_tf.is_intraday()) or (not self._should_gap_fill_for_stream()):
            st.pending_base.append(cur)
            st.prev_real = cur
            return

        prev = st.prev_real
        if prev is None:
            st.pending_base.append(cur)
            st.prev_real = cur
            return

        # Defensive checks
        if cur.symbol != prev.symbol:
            raise ValueError(f"Streaming gap-fill expects one symbol. Got prev={prev.symbol}, cur={cur.symbol}.")
        if str(cur.timeframe) != str(prev.timeframe):
            raise ValueError(
                f"Streaming gap-fill expects constant timeframe. Got prev={prev.timeframe}, cur={cur.timeframe}."
            )
        if cur.ts_event < prev.ts_event:
            raise ValueError("Bars must be non-decreasing by ts_event.")

        step_seconds = cur.timeframe.approx_seconds()
        if step_seconds is None:
            raise ValueError("Streaming gap-fill does not support month-based timeframes.")
        step = timedelta(seconds=step_seconds)

        gap = cur.ts_event - prev.ts_event

        # Same ts or next expected bar
        if gap <= step:
            st.pending_base.append(cur)
            st.prev_real = cur
            return

        # Large gap => boundary: no fill, tag session_start on cur
        if gap > self._gap_threshold:
            if not cur.session_start:
                cur = Bar(
                    symbol=cur.symbol,
                    ts_event=cur.ts_event,
                    open=cur.open,
                    high=cur.high,
                    low=cur.low,
                    close=cur.close,
                    volume=cur.volume,
                    timeframe=cur.timeframe,
                    session_start=True,
                )
            st.pending_base.append(cur)
            st.prev_real = cur
            return

        # Fill missing bars; require step multiple
        if gap.total_seconds() % step_seconds != 0:
            raise ValueError(
                f"Gap {gap} is not an integer multiple of timeframe step {step_seconds}s "
                f"between {prev.ts_event} and {cur.ts_event}."
            )

        missing_steps = int(gap.total_seconds() // step_seconds) - 1

        px = float(prev.close)
        for i in range(1, missing_steps + 1):
            ts_fill = prev.ts_event + step * i
            st.pending_base.append(
                Bar(
                    symbol=prev.symbol,
                    ts_event=ts_fill,
                    open=px,
                    high=px,
                    low=px,
                    close=px,
                    volume=0,
                    timeframe=prev.timeframe,
                    session_start=False,
                )
            )

        st.pending_base.append(cur)
        st.prev_real = cur

    def _should_gap_fill_for_stream(self) -> bool:
        """
        Streaming mode uses config-level enablement.
        (History mode uses HistoryRequest.apply_gap_fill.)
        """
        return True
