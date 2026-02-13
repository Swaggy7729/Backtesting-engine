# scripts/test_config_manual.py
"""
Manual smoke tests for data/config.py

Run (from repo root):
  python scripts/test_config_manual.py
"""

from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

# Ensure repo root is on sys.path
REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from data.config import (  # noqa: E402
    ET_TIMEZONE,
    DataHandlerConfig,
    MissingBarPolicy,
    SourcePreference,
    build_datahandler_config,
    parse_date_range,
    parse_window_spec,
)
from data.timeframe import parse_timeframe  # noqa: E402
from data.types import DateRange  # noqa: E402


def _assert_raises(exc_type, fn, *args, **kwargs) -> None:
    try:
        fn(*args, **kwargs)
    except exc_type:
        return
    except Exception as e:
        raise AssertionError(f"Expected {exc_type.__name__}, got {type(e).__name__}: {e}") from e
    raise AssertionError(f"Expected {exc_type.__name__} to be raised, but nothing was raised.")


def test_parse_window_spec() -> None:
    print("== parse_window_spec ==")
    w = parse_window_spec("09:45", "15:30")
    assert w.start_time.hour == 9 and w.start_time.minute == 45
    assert w.end_time.hour == 15 and w.end_time.minute == 30
    assert w.timezone == ET_TIMEZONE
    print("WindowSpec OK")

    _assert_raises(ValueError, parse_window_spec, "09:60", "15:30")
    _assert_raises(ValueError, parse_window_spec, "09:45", "24:00")
    _assert_raises(ValueError, parse_window_spec, "0945", "1530")
    _assert_raises(ValueError, parse_window_spec, "09:45", "15:30", timezone="UTC")
    print("WindowSpec invalid cases OK")


def test_parse_date_range() -> None:
    print("\n== parse_date_range ==")
    dr = parse_date_range("2024-01-01 09:30", "2024-01-01 16:00")
    assert isinstance(dr, DateRange)
    assert dr.start == datetime(2024, 1, 1, 9, 30)
    assert dr.end == datetime(2024, 1, 1, 16, 0)
    print("DateRange OK")

    dr2 = parse_date_range("2024-01-01", "2024-01-02")
    assert dr2.start == datetime(2024, 1, 1, 0, 0)
    assert dr2.end == datetime(2024, 1, 2, 0, 0)
    print("DateRange date-only OK")

    _assert_raises(ValueError, parse_date_range, "2024/01/01", "2024-01-02")
    print("DateRange invalid cases OK")


def test_datahandler_config_direct() -> None:
    print("\n== DataHandlerConfig direct ==")
    cfg = DataHandlerConfig(
        symbol="ESH6",
        date_range=DateRange(start=datetime(2024, 1, 1, 0, 0), end=datetime(2024, 1, 2, 0, 0)),
        base_timeframe=parse_timeframe("1min"),
        requested_timeframe=parse_timeframe("1min"),
        window=parse_window_spec("00:00", "23:59"),
        timezone=ET_TIMEZONE,
        missing_bar_policy=MissingBarPolicy.NO_TRADE_BAR,
        source_preference=SourcePreference.FULL_HISTORY,
        max_history_cache_bars=5000,
    )
    assert cfg.symbol == "ESH6"
    assert str(cfg.base_timeframe) == "1m"
    assert str(cfg.requested_timeframe) == "1m"
    assert cfg.timezone == ET_TIMEZONE
    print("Direct DataHandlerConfig OK")

    print("Direct DataHandlerConfig invalid cases (should raise ValueError):")
    _assert_raises(
        ValueError,
        DataHandlerConfig,
        symbol="ESH6",
        date_range=DateRange(start=datetime(2024, 1, 1), end=datetime(2024, 1, 2)),
        base_timeframe=parse_timeframe("1min"),
        requested_timeframe=parse_timeframe("1min"),
        window=parse_window_spec("00:00", "23:59"),
        timezone="UTC",
    )
    _assert_raises(
        ValueError,
        DataHandlerConfig,
        symbol="   ",
        date_range=DateRange(start=datetime(2024, 1, 1), end=datetime(2024, 1, 2)),
        base_timeframe=parse_timeframe("1min"),
        requested_timeframe=parse_timeframe("1min"),
        window=parse_window_spec("00:00", "23:59"),
        timezone=ET_TIMEZONE,
    )
    _assert_raises(
        ValueError,
        DataHandlerConfig,
        symbol="ESH6",
        date_range=DateRange(start=datetime(2024, 1, 1), end=datetime(2024, 1, 2)),
        base_timeframe=parse_timeframe("1min"),
        requested_timeframe=parse_timeframe("1min"),
        window=parse_window_spec("00:00", "23:59"),
        timezone=ET_TIMEZONE,
        max_history_cache_bars=0,
    )
    print("Direct DataHandlerConfig invalid cases OK")


def test_build_datahandler_config() -> None:
    print("\n== build_datahandler_config ==")
    cfg = build_datahandler_config(
        symbol="CLG6",
        start="2024-01-01 00:00",
        end="2024-01-10 23:59",
        base_timeframe="1min",
        requested_timeframe="1min",
        window_start="18:00",
        window_end="17:00",
        timezone=ET_TIMEZONE,
        missing_bar_policy=MissingBarPolicy.NO_TRADE_BAR,
        source_preference=SourcePreference.FULL_HISTORY,
        max_history_cache_bars=10000,
    )
    assert cfg.symbol == "CLG6"
    assert cfg.window.is_overnight()
    assert str(cfg.base_timeframe) == "1m"
    assert str(cfg.requested_timeframe) == "1m"
    assert cfg.max_history_cache_bars == 10000
    print("build_datahandler_config OK")

    print("build_datahandler_config invalid cases (should raise ValueError):")
    _assert_raises(
        ValueError,
        build_datahandler_config,
        symbol="CLG6",
        start="2024-01-10 00:00",
        end="2024-01-01 00:00",  # end < start -> DateRange should error
        base_timeframe="1min",
    )
    
    # The above is actually compatible. Let's instead test a true incompatibility:
    
    _assert_raises(
        ValueError,
        build_datahandler_config,
        symbol="CLG6",
        start="2024-01-01 00:00",
        end="2024-01-10 00:00",
        base_timeframe="1min",
        window_start="18:00",
        window_end="17:00",
        timezone="UTC",
    )
    _assert_raises(
    ValueError,
    build_datahandler_config,
    symbol="CLG6",
    start="2024-01-01 00:00",
    end="2024-01-10 00:00",
    requested_timeframe="12min",
    timezone="UTC",
    )
    _assert_raises(
    ValueError,
    build_datahandler_config,
    symbol="CLG6",
    start="2024-01-01 00:00",
    end="2024-01-10 00:00",
    requested_timeframe="12min",
    window_start="25:00",
    window_end="17:00",
    )



    print("build_datahandler_config invalid cases OK")


def main() -> None:
    test_parse_window_spec()
    test_parse_date_range()
    test_datahandler_config_direct()
    test_build_datahandler_config()
    print("\nAll manual tests passed ✅")


if __name__ == "__main__":
    main()
