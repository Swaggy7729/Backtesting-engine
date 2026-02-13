# data/sources/rolling_source.py
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, Dict, List, Optional, Sequence

from data.sources.base import EndOfData, IDataSource
from data.sources.db_source import DBSource, DBSourceConfig
from data.source_registry import SourceRegistry
from data.timeframe import Timeframe
from data.types import Bar, DateRange, HistoryRequest
from data.config import AdjustmentMode


# ---------------------------------------------------------------------
# Roll schedule model + provider
# ---------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class RollSegment:
    """
    A single continuous-series segment mapping a time interval to one contract symbol.

    Interval convention: [start_ts, end_ts)
      - start_ts inclusive
      - end_ts exclusive
    """
    start_ts: datetime
    end_ts: datetime
    contract_symbol: str


class IRollScheduleProvider:
    """
    Implement this to load roll schedules from wherever you store them (MySQL table, CSV, etc.).

    Contract:
      - Returned segments must be:
          * sorted by start_ts ascending
          * non-overlapping
          * contiguous or with gaps (gaps allowed; handler/gap_fill logic is above this layer)
      - The union should cover the period you're going to request/stream.
    """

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
        raise NotImplementedError


class StaticRollScheduleProvider(IRollScheduleProvider):
    """
    Simple provider for testing / bootstrapping.

    Pass in schedules explicitly as:
      schedules = {
        "ES_CONT": [RollSegment(...), RollSegment(...), ...],
        "CL_CONT": [...],
      }
    """

    def __init__(self, schedules: Dict[str, List[RollSegment]]) -> None:
        # Normalize keys once so lookups are consistent.
        self._schedules: Dict[str, List[RollSegment]] = {k.strip().upper(): v for k, v in schedules.items()}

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
        key = continuous_symbol.strip().upper()
        segs = self._schedules.get(key)
        if not segs:
            raise ValueError(f"No static roll schedule found for {continuous_symbol!r}.")

        # Filter to overlapping window (keep those that intersect date_range)
        out: List[RollSegment] = []
        for s in segs:
            if s.end_ts <= date_range.start:
                continue
            if s.start_ts >= date_range.end:
                break
            out.append(s)

        if not out:
            raise ValueError(
                f"Static roll schedule for {continuous_symbol!r} has no overlap with date_range "
                f"[{date_range.start} .. {date_range.end})."
            )
        return out


# ---------------------------------------------------------------------
# RollingSource
# ---------------------------------------------------------------------

@dataclass
class _ContState:
    """Per-continuous-symbol streaming state."""
    seg_idx: int = 0
    exhausted: bool = False

    # Used for streaming continuity adjustment (forward-adjust)
    forward_adj: float = 0.0
    have_prev_emitted: bool = False
    prev_emitted_close_adj: float = 0.0

    # Used to tag first bar after a roll boundary + to compute forward-adjust delta
    needs_roll_boundary_tag: bool = False


class RollingSource(IDataSource):
    """
    Roll-aware IDataSource for *_CONT symbols.

    It wraps a DBSource and uses a roll schedule to map the continuous symbol to
    the active underlying contract over time.

    Important notes:
    - This datasource does NOT do window filtering, gap fill, or resampling.
      Those remain above (DataHandler/transforms), exactly like DBSource.
    - Adjustment handling:
        * History mode (get_history): implements TRUE back-adjust when adjustment_mode=BACK_ADJUST.
        * Streaming mode (get_next_bar): cannot rewrite already-emitted past bars, so it uses
          a FORWARD continuity adjustment when adjustment_mode=BACK_ADJUST (keeps the live stream continuous).
          This is a practical compromise for streaming.
    """

    def __init__(
        self,
        *,
        registry: SourceRegistry,
        connection_provider: Any,
        roll_schedule_provider: IRollScheduleProvider,
        dbsource_config: Optional[DBSourceConfig] = None,
        product: Optional[str] = None,
        roll_policy: Optional[str] = None,
        roll_schedule: Optional[str] = None,
        adjustment_mode: AdjustmentMode = AdjustmentMode.BACK_ADJUST,
    ) -> None:
        self._registry = registry
        self._cp = connection_provider
        self._rsp = roll_schedule_provider
        self._db_cfg = dbsource_config or DBSourceConfig()

        self._product = product
        self._roll_policy = roll_policy
        self._roll_schedule = roll_schedule
        self._adjustment_mode = adjustment_mode

        self._initialized: bool = False
        self._base_timeframe: Optional[Timeframe] = None
        self._date_range: Optional[DateRange] = None

        # Underlying DBSource streaming raw contracts
        self._db: Optional[DBSource] = None

        # Continuous symbol -> schedule segments (normalized key)
        self._sched: Dict[str, List[RollSegment]] = {}

        # Continuous symbol -> streaming state (normalized key)
        self._state: Dict[str, _ContState] = {}

        # Latest emitted bar per continuous symbol (normalized key)
        self._latest: Dict[str, Bar] = {}

        # Contract symbol -> latest emitted raw bar (from DBSource)
        self._latest_contract: Dict[str, Bar] = {}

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

        self._base_timeframe = base_timeframe
        self._date_range = date_range

        cont_syms: List[str] = []
        for s in symbols:
            if not isinstance(s, str) or not s.strip():
                raise ValueError("All symbols must be non-empty strings.")
            cont_syms.append(self._norm_key(s))

        # Build schedules + list all contracts needed
        all_contracts: List[str] = []
        self._sched.clear()
        self._state.clear()
        self._latest.clear()
        self._latest_contract.clear()

        for cs in cont_syms:
            segs = self._rsp.get_schedule(
                continuous_symbol=cs,
                date_range=date_range,
                base_timeframe=base_timeframe,
                registry=self._registry,
                product=self._product,
                roll_policy=self._roll_policy,
                roll_schedule=self._roll_schedule,
            )
            _validate_schedule(segs, cs)

            self._sched[cs] = segs
            self._state[cs] = _ContState()

            for seg in segs:
                all_contracts.append(seg.contract_symbol.strip())

        # De-duplicate contracts while preserving order
        uniq_contracts: List[str] = []
        seen = set()
        for c in all_contracts:
            if c not in seen:
                seen.add(c)
                uniq_contracts.append(c)

        # Underlying DBSource streams the raw contracts
        db = DBSource(
            registry=self._registry,
            connection_provider=self._cp,
            config=self._db_cfg,
        )
        db.initialize(symbols=uniq_contracts, base_timeframe=base_timeframe, date_range=date_range)

        self._db = db
        self._initialized = True

    def get_next_bar(self, symbol: str) -> Bar:
        self._ensure_initialized()
        cs = self._norm_cont(symbol)
        st = self._state[cs]
        segs = self._sched[cs]
        assert self._db is not None

        if st.exhausted:
            raise EndOfData()

        while True:
            # If we ran out of segments, we're done.
            if st.seg_idx >= len(segs):
                st.exhausted = True
                raise EndOfData()

            seg = segs[st.seg_idx]
            contract = seg.contract_symbol

            try:
                b_raw = self._db.get_next_bar(contract)
                self._latest_contract[contract] = b_raw
            except EndOfData:
                # Contract stream exhausted; advance to next segment.
                st.seg_idx += 1
                st.needs_roll_boundary_tag = True
                continue

            # Drop bars outside the current segment’s interval
            if b_raw.ts_event < seg.start_ts:
                continue
            if b_raw.ts_event >= seg.end_ts:
                # We crossed boundary: advance and reprocess (do not emit this bar under old seg)
                st.seg_idx += 1
                st.needs_roll_boundary_tag = True
                continue

            # We have a bar within the active segment.
            out = self._to_continuous_bar(cs, b_raw, st=st)

            # Tag boundary as session_start=True on the first emitted bar after a roll
            if st.needs_roll_boundary_tag and not out.session_start:
                out = replace(out, session_start=True)
                # IMPORTANT: clear the boundary flag AFTER computing forward-adjust delta in _to_continuous_bar
                st.needs_roll_boundary_tag = False

            self._latest[cs] = out
            return out

    def get_latest_bar(self, symbol: str) -> Optional[Bar]:
        self._ensure_initialized()
        cs = self._norm_cont(symbol)
        return self._latest.get(cs)

    def get_history(self, req: HistoryRequest) -> List[Bar]:
        """
        Return history for a continuous symbol by stitching underlying contracts using the roll schedule.

        Note:
        - RollingSource only serves RAW timeframe (same as initialized base_timeframe).
        - Window filtering / gap fill / resample happen above this layer (DataHandler/transforms).
        """
        self._ensure_initialized()
        assert self._db is not None

        cont_sym = self._norm_key(req.symbol)

        if cont_sym not in self._sched:
            raise ValueError(f"RollingSource.get_history: unknown continuous symbol {cont_sym!r}")

        if self._base_timeframe is None:
            raise RuntimeError("RollingSource not initialized.")
        if str(req.timeframe) != str(self._base_timeframe):
            raise ValueError(
                f"RollingSource can only serve raw timeframe {self._base_timeframe}. "
                f"Requested {req.timeframe}."
            )

        dr = self._date_range
        if dr is None:
            raise RuntimeError("RollingSource not initialized with date_range.")

        # Build the time window to fetch
        # - tail mode: use initialized date_range and then trim last_n
        # - range mode: use req.start_ts/end_ts
        if req.last_n is not None:
            start_ts = dr.start
            end_ts = dr.end
        else:
            if req.start_ts is None or req.end_ts is None:
                raise ValueError("Range-based HistoryRequest requires both start_ts and end_ts.")
            start_ts = req.start_ts
            end_ts = req.end_ts

        segs = self._sched[cont_sym]

        collected: List[Bar] = []
        seg_id_of_bar: List[int] = []  # parallel list indicating which segment produced each bar

        for seg_idx, seg in enumerate(segs):
            # segment overlap with requested window
            seg_start = max(start_ts, seg.start_ts)
            seg_end = min(end_ts, seg.end_ts)
            if seg_start >= seg_end:
                continue

            base_req = HistoryRequest(
                symbol=seg.contract_symbol,
                timeframe=self._base_timeframe,
                start_ts=seg_start,
                end_ts=seg_end,
                last_n=None,
                asof_ts=None,
                apply_window_filtering=False,
                apply_gap_fill=False,
            )
            bars = self._db.get_history(base_req)

            # Rewrite symbol -> continuous symbol
            for b in bars:
                collected.append(
                    Bar(
                        symbol=cont_sym,
                        ts_event=b.ts_event,
                        open=b.open,
                        high=b.high,
                        low=b.low,
                        close=b.close,
                        volume=b.volume,
                        timeframe=b.timeframe,
                        session_start=False,  # we'll set boundaries explicitly below
                    )
                )
                seg_id_of_bar.append(seg_idx)

        if not collected:
            return []

        # Tail mode: keep last_n after concatenation
        if req.last_n is not None:
            collected = collected[-req.last_n:]
            seg_id_of_bar = seg_id_of_bar[-req.last_n:]

        # Tag roll boundaries:
        # when seg index changes between adjacent bars, mark the first bar of the new segment as session_start=True
        prev_seg = seg_id_of_bar[0]
        for i in range(1, len(collected)):
            cur_seg = seg_id_of_bar[i]
            if cur_seg != prev_seg:
                collected[i] = replace(collected[i], session_start=True)
            prev_seg = cur_seg

        # Apply adjustment mode (history)
        if self._adjustment_mode == AdjustmentMode.BACK_ADJUST:
            collected = _back_adjust_continuous(collected)

        return collected

    def close(self) -> None:
        if self._db is not None:
            try:
                self._db.close()
            except Exception:
                pass
        self._db = None
        self._sched.clear()
        self._state.clear()
        self._latest.clear()
        self._latest_contract.clear()
        self._initialized = False

    # ---------------- internal helpers ----------------

    def _ensure_initialized(self) -> None:
        if not self._initialized:
            raise RuntimeError("RollingSource is not initialized. Call initialize(...) first.")

    def _norm_key(self, s: str) -> str:
        if not isinstance(s, str) or not s.strip():
            raise ValueError("symbol must be a non-empty string.")
        return s.strip().upper()

    def _norm_cont(self, symbol: str) -> str:
        s = self._norm_key(symbol)
        if s not in self._sched:
            raise ValueError(f"Unknown continuous symbol '{s}' for this RollingSource instance.")
        return s

    def _to_continuous_bar(self, cont_symbol: str, b_raw: Bar, *, st: _ContState) -> Bar:
        """
        Convert raw contract bar to continuous-symbol bar, applying STREAMING adjustment behavior.

        - If adjustment_mode == BACK_ADJUST:
            streaming cannot adjust past, so we do forward continuity adjustment at roll boundaries:
              when switching contracts, compute delta so the new contract’s first emitted bar
              aligns with previous emitted close; apply that delta to all subsequent bars.
        - If adjustment_mode != BACK_ADJUST:
            no adjustment.
        """
        out = replace(b_raw, symbol=cont_symbol)

        if self._adjustment_mode != AdjustmentMode.BACK_ADJUST:
            st.have_prev_emitted = True
            st.prev_emitted_close_adj = float(out.close)
            return out

        # forward continuity adjustment (streaming-friendly)
        px_o = float(out.open)
        px_h = float(out.high)
        px_l = float(out.low)
        px_c = float(out.close)

        if not st.have_prev_emitted:
            # First emitted bar for this continuous symbol
            adj = st.forward_adj
            out = replace(out, open=px_o + adj, high=px_h + adj, low=px_l + adj, close=px_c + adj)
            st.have_prev_emitted = True
            st.prev_emitted_close_adj = float(out.close)
            return out

        # If we just crossed a roll boundary, compute delta on the FIRST emitted bar after boundary
        if st.needs_roll_boundary_tag:
            prev_close_adj = st.prev_emitted_close_adj
            delta = prev_close_adj - px_o  # align new open to previous adjusted close
            st.forward_adj += delta

        adj = st.forward_adj
        out = replace(out, open=px_o + adj, high=px_h + adj, low=px_l + adj, close=px_c + adj)

        st.prev_emitted_close_adj = float(out.close)
        return out


# ---------------------------------------------------------------------
# Utilities
# ---------------------------------------------------------------------

def _validate_schedule(segs: List[RollSegment], continuous_symbol: str) -> None:
    if not segs:
        raise ValueError(f"Empty roll schedule for {continuous_symbol!r}.")

    # sorted?
    for i in range(1, len(segs)):
        if segs[i].start_ts < segs[i - 1].start_ts:
            raise ValueError(f"Roll schedule for {continuous_symbol!r} is not sorted by start_ts.")

    # non-overlapping
    for i in range(1, len(segs)):
        if segs[i].start_ts < segs[i - 1].end_ts:
            raise ValueError(
                f"Roll schedule for {continuous_symbol!r} overlaps: "
                f"{segs[i-1]} then {segs[i]}"
            )

    # basic sanity
    for s in segs:
        if s.end_ts <= s.start_ts:
            raise ValueError(f"Bad segment (end<=start) for {continuous_symbol!r}: {s}")
        if not isinstance(s.contract_symbol, str) or not s.contract_symbol.strip():
            raise ValueError(f"Bad contract_symbol for {continuous_symbol!r}: {s}")


def _back_adjust_continuous(bars: List[Bar]) -> List[Bar]:
    """
    TRUE back-adjustment on a *chronologically sorted* list that may contain roll boundaries
    flagged via session_start=True.

    Approach:
    - Identify segments by session_start boundaries (first bar always starts a segment).
    - Keep the LAST segment unadjusted (adj=0).
    - For each earlier segment i:
        adj_i = adj_{i+1} + (first_open_{i+1} - last_close_i)
      and add adj_i to OHLC of that segment.

    Returns new bars list (does not mutate input).
    """
    if not bars:
        return bars

    # Ensure sorted
    bars = sorted(bars, key=lambda b: b.ts_event)

    # Split into segments by session_start
    segments: List[List[Bar]] = []
    cur: List[Bar] = []

    for i, b in enumerate(bars):
        if i == 0:
            cur = [b]
            continue
        if b.session_start:
            segments.append(cur)
            cur = [b]
        else:
            cur.append(b)
    segments.append(cur)

    if len(segments) == 1:
        return bars

    # Compute adjustments backwards
    seg_adj: List[float] = [0.0] * len(segments)
    seg_adj[-1] = 0.0  # latest segment unchanged

    for i in range(len(segments) - 2, -1, -1):
        seg_i = segments[i]
        seg_next = segments[i + 1]

        first_open_next = float(seg_next[0].open) + seg_adj[i + 1]
        last_close_i_unadj = float(seg_i[-1].close)

        delta = first_open_next - last_close_i_unadj
        seg_adj[i] = seg_adj[i + 1] + delta

    # Apply
    out: List[Bar] = []
    for i, seg in enumerate(segments):
        adj = seg_adj[i]
        if adj == 0.0:
            out.extend(seg)
            continue
        for b in seg:
            out.append(
                replace(
                    b,
                    open=float(b.open) + adj,
                    high=float(b.high) + adj,
                    low=float(b.low) + adj,
                    close=float(b.close) + adj,
                )
            )

    out.sort(key=lambda b: b.ts_event)
    return out
