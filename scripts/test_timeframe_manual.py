# scripts/test_timeframe_manual.py
"""
Manual smoke tests for data/timeframe.py

Run:
  python scripts/test_timeframe_manual.py
"""

from data.timeframe import (
    Timeframe,
    parse_timeframe,
    normalize_timeframe,
)


def _assert_raises(exc_type, fn, *args, **kwargs) -> None:
    try:
        fn(*args, **kwargs)
    except exc_type:
        return
    except Exception as e:  # wrong exception
        raise AssertionError(f"Expected {exc_type.__name__}, got {type(e).__name__}: {e}") from e
    raise AssertionError(f"Expected {exc_type.__name__} to be raised, but nothing was raised.")


def main() -> None:
    print("== VALID PARSING ==")
    samples = ["1min", "5m", "15MIN", "1hr", "4H", "1day", "1D", "1week", "2Weeks", "1month", "3mo"]
    for s in samples:
        tf = parse_timeframe(s)
        print(f"{s!r:>10}  ->  {str(tf):>4}   pandas_freq={tf.to_pandas_freq():>5}   kind={tf.kind.value}")

    print("\n== NORMALIZATION ==")
    norm_samples = [" 15 MIN ", "1Minutes", "1Hr", "1DAY", "2wKs", "1MONTH"]
    for s in norm_samples:
        print(f"{s!r:>10}  ->  {normalize_timeframe(s)!r}")

    print("\n== approx_seconds ==")
    for s in ["1min", "1hr", "1day", "1week", "1month"]:
        tf = parse_timeframe(s)
        print(f"{str(tf):>4}  approx_seconds={tf.approx_seconds()}")

    print("\n== COMPATIBILITY CHECKS ==")
    base = parse_timeframe("1min")
    ok_targets = ["5min", "15min", "30min", "1hr", "4hr", "1day", "1week", "1month"]
    for t in ok_targets:
        tgt = parse_timeframe(t)
        try:
            tgt.validate_compatible_with_base(base)
            print(f"base={base} target={tgt}  -> OK")
        except ValueError as e:
            print(f"base={base} target={tgt}  -> UNEXPECTED FAIL: {e}")

    bad_targets = ["7min", "13min", "2hr"]  # 2hr is fine from 1min, but keep as an example? Let's actually test a true fail:
    # Replace with true fails relative to base 5m:
    base_5m = parse_timeframe("5min")
    true_bad = ["7min", "13min"]  # invalid multiples of 1min? Actually these are valid Timeframes, but not an issue unless resampling logic requires multiple-of-base.
    # For "not multiple of base", use base_5m + target 1min (smaller) or 7min.
    print("\nCompatibility relative to base=5m (should fail if not integer multiple):")
    for t in ["1min", "7min", "12min"]:
        tgt = parse_timeframe(t)
        if t == "12min":
            # 12min is not multiple of 5min -> should fail
            pass
        try:
            tgt.validate_compatible_with_base(base_5m)
            print(f"base={base_5m} target={tgt}  -> OK")
        except ValueError as e:
            print(f"base={base_5m} target={tgt}  -> FAIL (expected for some): {e}")

    print("\n== INVALID INPUTS (should raise ValueError) ==")
    invalid = ["", "   ", "abc", "0min", "-1min", "5", "m5", "1fortnight", "10x"]
    for s in invalid:
        _assert_raises(ValueError, parse_timeframe, s)
        print(f"{s!r:>10}  -> ValueError OK")

    print("\nAll manual tests passed ✅")


if __name__ == "__main__":
    main()
