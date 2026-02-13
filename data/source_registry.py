# data/source_registry.py
from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Tuple, Optional

from data.timeframe import Timeframe, TF_1D, TF_1M


@dataclass(frozen=True, slots=True)
class TableRef:
    db_name: str
    table_name: str

    def qualified_name(self) -> str:
        return f"{self.db_name}.{self.table_name}"


class UnsupportedTimeframeError(ValueError):
    pass


class UnknownProductError(ValueError):
    pass


class SourceRegistry:
    """
    Maps (symbol, timeframe) -> (db, table).

    This file intentionally does NOT connect to the DB or run SQL.
    It only provides routing decisions.

    Supports:
    - contract symbols like: ESH24, CLF25, NGH24, GCZ24
    - continuous symbols like: ES_CONT, CL_CONT, NG_CONT, GC_CONT
      (routing uses the product inferred from the continuous symbol)
    """

    def __init__(
        self,
        *,
        minute_db_name: str,
        minute_tables_by_product: Dict[str, str],
        daily_db_name: str,
        daily_tables_by_product: Dict[str, str],
        product_prefixes: Tuple[str, ...] = ("ES", "CL", "NG", "GC"),
        continuous_suffix: str = "_CONT",
    ) -> None:
        if not isinstance(minute_db_name, str) or not minute_db_name.strip():
            raise ValueError("minute_db_name must be a non-empty string.")
        if not isinstance(daily_db_name, str) or not daily_db_name.strip():
            raise ValueError("daily_db_name must be a non-empty string.")

        if not isinstance(continuous_suffix, str) or not continuous_suffix.strip():
            raise ValueError("continuous_suffix must be a non-empty string.")

        self._minute_db_name = minute_db_name.strip()
        self._daily_db_name = daily_db_name.strip()

        self._minute_tables_by_product = {k.upper(): v for k, v in minute_tables_by_product.items()}
        self._daily_tables_by_product = {k.upper(): v for k, v in daily_tables_by_product.items()}
        self._product_prefixes = tuple(p.upper() for p in product_prefixes)
        self._continuous_suffix = continuous_suffix.strip().upper()

        for p in self._product_prefixes:
            if p not in self._minute_tables_by_product:
                raise ValueError(f"Missing 1m table mapping for product '{p}'.")
            if p not in self._daily_tables_by_product:
                raise ValueError(f"Missing 1D table mapping for product '{p}'.")

    # -----------------------------
    # Symbol / product inference
    # -----------------------------

    def is_continuous_symbol(self, symbol: str) -> bool:
        if not isinstance(symbol, str) or not symbol.strip():
            return False
        return symbol.strip().upper().endswith(self._continuous_suffix)

    def infer_product_from_symbol(self, symbol: str) -> str:
        """
        Infer product from either a contract or continuous symbol.

        Contract examples: "ESH24" -> "ES", "CLF25" -> "CL"
        Continuous examples: "ES_CONT" -> "ES", "CL_CONT" -> "CL"
        """
        if not isinstance(symbol, str) or not symbol.strip():
            raise ValueError("symbol must be a non-empty string.")
        s = symbol.strip().upper()

        # Continuous: "<PRODUCT>_CONT"
        if s.endswith(self._continuous_suffix):
            base = s[: -len(self._continuous_suffix)]
            base = base.rstrip("_").strip()
            # Accept either exact product (ES) or accidental longer (ES1) etc.
            for p in self._product_prefixes:
                if base == p or base.startswith(p):
                    return p
            raise UnknownProductError(
                f"Could not infer product from continuous symbol '{symbol}'. "
                f"Expected prefix before '{self._continuous_suffix}' to be one of {self._product_prefixes}."
            )

        # Contract: starts with product prefix
        for p in self._product_prefixes:
            if s.startswith(p):
                return p

        raise UnknownProductError(
            f"Could not infer product from symbol '{symbol}'. "
            f"Expected symbol to start with one of {self._product_prefixes}."
        )

    # -----------------------------
    # Timeframe routing
    # -----------------------------

    def is_supported_raw_timeframe(self, timeframe: Timeframe) -> bool:
        """Only the physically stored timeframes."""
        return str(timeframe) in {str(TF_1M), str(TF_1D)}

    def storage_base_timeframe_for(self, requested_timeframe: Timeframe) -> Timeframe:
        """
        Rule:
        - Intraday requested -> use 1m stored data
        - Daily-or-higher requested -> use 1D stored data
        """
        return TF_1M if requested_timeframe.is_intraday() else TF_1D

    # -----------------------------
    # Table selection
    # -----------------------------

    def get_raw_table(self, *, symbol: str, timeframe: Timeframe) -> TableRef:
        """
        Returns the physical/raw storage table for the given symbol at the given raw timeframe.

        - timeframe must be 1m or 1D
        - symbol can be contract or continuous; routing is by inferred product.
        """
        if not self.is_supported_raw_timeframe(timeframe):
            raise UnsupportedTimeframeError(
                f"Unsupported raw timeframe '{timeframe}'. Supported raw: {TF_1M}, {TF_1D}."
            )

        product = self.infer_product_from_symbol(symbol)

        if str(timeframe) == str(TF_1M):
            return TableRef(db_name=self._minute_db_name, table_name=self._minute_tables_by_product[product])

        return TableRef(db_name=self._daily_db_name, table_name=self._daily_tables_by_product[product])

    def get_storage_table_for_requested(self, *, symbol: str, requested_timeframe: Timeframe) -> TableRef:
        """
        Convenience used by DataHandler:
        - chooses storage base tf (1m vs 1D) based on requested_timeframe
        - returns the corresponding physical table
        """
        base_tf = self.storage_base_timeframe_for(requested_timeframe)
        return self.get_raw_table(symbol=symbol, timeframe=base_tf)

    # -----------------------------
    # Defaults
    # -----------------------------

    @staticmethod
    def default_for_your_world() -> "SourceRegistry":
        """
        Template default registry.

        Replace db/table names if your MySQL names differ.
        """
        minute_db_name = "ohlcv_1min"
        daily_db_name = "ohlcv_1day"

        minute_tables_by_product = {
            "ES": "es_fut_ohlcv",
            "CL": "cl_fut_ohlcv",
            "NG": "ng_fut_ohlcv",
            "GC": "gc_fut_ohlcv",
        }
        daily_tables_by_product = {
            "ES": "es_fut_ohlcv",
            "CL": "cl_fut_ohlcv",
            "NG": "ng_fut_ohlcv",
            "GC": "gc_fut_ohlcv",
        }

        return SourceRegistry(
            minute_db_name=minute_db_name,
            minute_tables_by_product=minute_tables_by_product,
            daily_db_name=daily_db_name,
            daily_tables_by_product=daily_tables_by_product,
            product_prefixes=("ES", "CL", "NG", "GC"),
            continuous_suffix="_CONT",
        )
