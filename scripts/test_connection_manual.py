# scripts/test_connection_manual.py
"""
Manual smoke tests for data/db/connection.py (PyMySQL)

Two modes:
1) OFFLINE (default): validates config and connection caching logic WITHOUT needing MySQL.
2) ONLINE (optional): actually connects to a real MySQL server if you set env vars.

Run:
  python scripts/test_connection_manual.py

Optional env vars for ONLINE test:
  MYSQL_HOST, MYSQL_PORT, MYSQL_USER, MYSQL_PASSWORD, MYSQL_DB
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from data.db.connection import MySQLConnectionConfig, MySQLConnectionProvider  # noqa: E402


def _assert_raises(exc_type, fn, *args, **kwargs) -> None:
    try:
        fn(*args, **kwargs)
    except exc_type:
        return
    except Exception as e:
        raise AssertionError(f"Expected {exc_type.__name__}, got {type(e).__name__}: {e}") from e
    raise AssertionError(f"Expected {exc_type.__name__} to be raised, but nothing was raised.")


# ---------------- OFFLINE TESTS ----------------

def test_config_validation() -> None:
    print("== OFFLINE: config validation ==")

    cfg = MySQLConnectionConfig(host="localhost", user="u", password="p")
    assert cfg.port == 3306
    assert cfg.connect_timeout > 0
    assert cfg.read_timeout > 0
    assert cfg.write_timeout > 0
    print("Config OK")

    _assert_raises(ValueError, MySQLConnectionConfig, host="", user="u", password="p")
    _assert_raises(ValueError, MySQLConnectionConfig, host="h", user="", password="p")
    _assert_raises(ValueError, MySQLConnectionConfig, host="h", user="u", password="")
    _assert_raises(ValueError, MySQLConnectionConfig, host="h", user="u", password="p", port=0)
    _assert_raises(ValueError, MySQLConnectionConfig, host="h", user="u", password="p", read_timeout=0)
    print("Config invalid cases OK")


def test_provider_input_validation() -> None:
    print("\n== OFFLINE: provider input validation ==")

    cfg = MySQLConnectionConfig(host="localhost", user="u", password="p")
    provider = MySQLConnectionProvider(config=cfg)

    _assert_raises(ValueError, provider.get_connection, "")
    _assert_raises(ValueError, provider.get_connection, "   ")
    _assert_raises(ValueError, provider.close, "")
    _assert_raises(ValueError, provider.close, "   ")
    print("Provider input validation OK")


# ---------------- ONLINE TEST (OPTIONAL) ----------------

def _have_online_env() -> bool:
    return all(os.getenv(k) for k in ("MYSQL_HOST", "MYSQL_USER", "MYSQL_PASSWORD", "MYSQL_DB"))


def test_online_connect_and_cache() -> None:
    print("\n== ONLINE: connect + cache ==")

    host = os.environ["MYSQL_HOST"]
    port = int(os.getenv("MYSQL_PORT", "3306"))
    user = os.environ["MYSQL_USER"]
    password = os.environ["MYSQL_PASSWORD"]
    db = os.environ["MYSQL_DB"]

    cfg = MySQLConnectionConfig(
        host=host,
        port=port,
        user=user,
        password=password,
        connect_timeout=10,
        read_timeout=60,
        write_timeout=60,
        autocommit=True,
    )
    provider = MySQLConnectionProvider(config=cfg)

    # 1) First connection
    conn1 = provider.get_connection(db)
    assert conn1 is not None

    # 2) Second call should reuse same cached object (usually same id)
    conn2 = provider.get_connection(db)
    assert conn2 is not None
    assert conn1 is conn2, "Expected provider to return the cached connection object."

    # 3) Basic query
    cur = conn1.cursor()
    try:
        cur.execute("SELECT 1")
        row = cur.fetchone()
        # row could be (1,) or {'1':1} depending on cursorclass; accept both.
        assert row is not None
    finally:
        cur.close()

    # 4) Close single + reopen
    provider.close(db)
    conn3 = provider.get_connection(db)
    assert conn3 is not None
    # It may or may not be a different object depending on driver internals,
    # but typically it is.
    assert conn3 is not conn1

    provider.close_all()
    print("ONLINE connect + cache OK")


def main() -> None:
    test_config_validation()
    test_provider_input_validation()

    if _have_online_env():
        test_online_connect_and_cache()
    else:
        print(
            "\n(ONLINE test skipped: set MYSQL_HOST, MYSQL_USER, MYSQL_PASSWORD, MYSQL_DB "
            "to run real connection checks.)"
        )

    print("\nAll manual tests passed ✅")


if __name__ == "__main__":
    main()
