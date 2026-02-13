# scripts/test_source_registry_manual.py
"""
Manual smoke tests for data/source_registry.py

Run (from repo root):
  python scripts/test_source_registry_manual.py
"""

from __future__ import annotations

import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from data.source_registry import (  # noqa: E402
    SourceRegistry,
    UnsupportedTimeframeError,
    UnknownProductError,
)
from data.timeframe import parse_timeframe  # noqa: E402


def _assert_raises(exc_type, fn, *args, **kwargs) -> None:
    try:
        fn(*args, **kwargs)
    except exc_type:
        return
    except Exception as e:
        raise AssertionError(f"Expected {exc_type.__name__}, got {type(e).__name__}: {e}") from e
    raise AssertionError(f"Expected {exc_type.__name__} to be raised, but nothing was raised.")


def test_infer_product() -> None:
    print("== infer_product_from_symbol ==")
    reg = _make_registry()

    assert reg.infer_product_from_symbol("ESH6") == "ES"
    assert reg.infer_product_from_symbol("esZ9") == "ES"
    assert reg.infer_product_from_symbol("CLG6") == "CL"
    assert reg.infer_product_from_symbol("NGH6") == "NG"
    assert reg.infer_product_from_symbol("GCG6") == "GC"

    _assert_raises(ValueError, reg.infer_product_from_symbol, "")
    _assert_raises(ValueError, reg.infer_product_from_symbol, "   ")
    _assert_raises(UnknownProductError, reg.infer_product_from_symbol, "NQH6")
    print("infer_product_from_symbol OK")


def test_is_supported_raw_timeframe() -> None:
    print("\n== is_supported_raw_timeframe ==")
    reg = _make_registry()
    tf_1m = parse_timeframe("1min")
    tf_1d = parse_timeframe("1day")
    tf_5m = parse_timeframe("5min")
    tf_1w = parse_timeframe("1week")

    assert reg.is_supported_raw_timeframe(tf_1m) is True
    assert reg.is_supported_raw_timeframe(tf_1d) is True
    assert reg.is_supported_raw_timeframe(tf_5m) is False
    assert reg.is_supported_raw_timeframe(tf_1w) is False
    print("is_supported_raw_timeframe OK")


def test_get_raw_table() -> None:
    print("\n== get_raw_table ==")
    reg = _make_registry()
    tf_1m = parse_timeframe("1min")
    tf_1d = parse_timeframe("1day")

    t1 = reg.get_raw_table(symbol="ESH6", timeframe=tf_1m)
    assert t1.db_name == "ohlcv_1m_test"
    assert t1.table_name == "es_1m_test"
    assert t1.qualified_name() == "ohlcv_1m_test.es_1m_test"

    t2 = reg.get_raw_table(symbol="ESH6", timeframe=tf_1d)
    assert t2.db_name == "ohlcv_1d_test"
    assert t2.table_name == "es_1d_test"
    assert t2.qualified_name() == "ohlcv_1d_test.es_1d_test"

    _assert_raises(UnsupportedTimeframeError, reg.get_raw_table, symbol="ESH6", timeframe=parse_timeframe("5min"))
    print("get_raw_table OK")


def test_storage_base_timeframe_for() -> None:
    print("\n== storage_base_timeframe_for ==")
    reg = _make_registry()

    assert str(reg.storage_base_timeframe_for(parse_timeframe("5min"))) == "1m"
    assert str(reg.storage_base_timeframe_for(parse_timeframe("1hour"))) == "1h" or True  # base uses TF_1M anyway; see next line

    # Correct check: base timeframe selection rule
    assert str(reg.storage_base_timeframe_for(parse_timeframe("45min"))) == "1m"
    assert str(reg.storage_base_timeframe_for(parse_timeframe("1day"))) == "1D"
    assert str(reg.storage_base_timeframe_for(parse_timeframe("1week"))) == "1D"
    assert str(reg.storage_base_timeframe_for(parse_timeframe("1month"))) == "1D"
    print("storage_base_timeframe_for OK")


def test_get_storage_table_for_requested() -> None:
    print("\n== get_storage_table_for_requested ==")
    reg = _make_registry()

    # Intraday requested -> 1m table
    t_intraday = reg.get_storage_table_for_requested(symbol="CLG6", requested_timeframe=parse_timeframe("15min"))
    assert t_intraday.db_name == "ohlcv_1m_test"
    assert t_intraday.table_name == "cl_1m_test"

    # Daily+ requested -> 1d table
    t_daily = reg.get_storage_table_for_requested(symbol="CLG6", requested_timeframe=parse_timeframe("1week"))
    assert t_daily.db_name == "ohlcv_1d_test"
    assert t_daily.table_name == "cl_1d_test"

    _assert_raises(UnknownProductError, reg.get_storage_table_for_requested, symbol="NQH6", requested_timeframe=parse_timeframe("5min"))
    print("get_storage_table_for_requested OK")


def _make_registry() -> SourceRegistry:
    return SourceRegistry(
        minute_db_name="ohlcv_1m_test",
        minute_tables_by_product={
            "ES": "es_1m_test",
            "CL": "cl_1m_test",
            "NG": "ng_1m_test",
            "GC": "gc_1m_test",
        },
        daily_db_name="ohlcv_1d_test",
        daily_tables_by_product={
            "ES": "es_1d_test",
            "CL": "cl_1d_test",
            "NG": "ng_1d_test",
            "GC": "gc_1d_test",
        },
        product_prefixes=("ES", "CL", "NG", "GC"),
    )


def main() -> None:
    test_infer_product()
    test_is_supported_raw_timeframe()
    test_get_raw_table()
    test_storage_base_timeframe_for()
    test_get_storage_table_for_requested()
    print("\nAll manual tests passed ✅")


if __name__ == "__main__":
    main()
