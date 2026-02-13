from __future__ import annotations
from typing import Optional, List, Sequence, Dict, Type, Any

from dataclasses import dataclass
import pymysql

@dataclass(frozen=True,slots=True)
class MySQLConnectionConfig:

    """
    Connection configuration for PyMySQL.

    Notes:
    - We deliberately do NOT include `database` here because DBSource/SourceRegistry
      choose the database per request (1m DB vs 1D DB).
    - All timestamps in your system are ET by convention; timezone handling is NOT
      done at the connection layer.
    """
    host: str
    user: str
    password: str
    port: int = 3306

    connect_timeout: int = 10
    read_timeout: int = 30
    write_timeout: int = 30


    charset: str = "utf8mb4"
    autocommit: bool = True


    def __post_init__(self) -> None:
        if not isinstance(self.host, str) or not self.host.strip():
            raise ValueError("host must be a non-empty string.")
        if not isinstance(self.user, str) or not self.user.strip():
            raise ValueError("user must be a non-empty string.")
        if not isinstance(self.password, str) or not self.password.strip():
            raise ValueError("password must be a non-empty string.")
        if not isinstance(self.port, int) or self.port <= 0:
            raise ValueError("port must be a positive integer.")

        for name, v in (
            ("connect_timeout", self.connect_timeout),
            ("read_timeout", self.read_timeout),
            ("write_timeout", self.write_timeout),
        ):
            if not isinstance(v, int) or v <= 0:
                raise ValueError(f"{name} must be a positive integer.")
            

class MySQLConnectionProvider:
    """
    A tiny connection manager that provides one PyMySQL connection per database name.

    This matches what DBSource expects:
      - get_connection(db_name) -> connection

    Behavior:
    - Lazily creates connections (first time a db_name is requested).
    - Caches connections per db_name.
    - If an existing connection is present, ping(reconnect=True) is used to ensure
      it's alive (and to reconnect if the server dropped it).
    - Provides close(db_name) and close_all() for cleanup.
    """
    

    def __init__(
        self,
        *,
        config: MySQLConnectionConfig,
        cursorclass:Optional[Type[Any]] = None,
    ) -> None:
        self._cfg = config
        self._cursorclass = cursorclass  # e.g., pymysql.cursors.DictCursor (optional)
        self._conns: Dict[str, pymysql.connections.Connection] = {}
    
    def get_connection(self, db_name: str) -> pymysql.connections.Connection:
        """
        Return a cached connection for db_name, creating it if needed.
        """
        if not isinstance(db_name, str) or not db_name.strip():
            raise ValueError("db_name must be a non-empty string.")
        db = db_name.strip()

        conn = self._conns.get(db)
        if conn is not None:
            # If server dropped the connection, ping will reconnect.
            try:
                conn.ping(reconnect=True)
                return conn
            except Exception:
                # Recreate below
                try:
                    conn.close()
                except Exception:
                    pass
                self._conns.pop(db, None)

        kwargs = dict(
            host=self._cfg.host,
            user=self._cfg.user,
            password=self._cfg.password,
            port=self._cfg.port,
            database=db,
            connect_timeout=self._cfg.connect_timeout,
            read_timeout=self._cfg.read_timeout,
            write_timeout=self._cfg.write_timeout,
            charset=self._cfg.charset,
            autocommit=self._cfg.autocommit,
        )

        if self._cursorclass is not None:
            kwargs["cursorclass"] = self._cursorclass

        new_conn = pymysql.connect(**kwargs)

        self._conns[db] = new_conn
        return new_conn
    
    def has_connection(self, db_name: str) -> bool:
        """Return True if we currently have a cached connection for db_name."""
        if not isinstance(db_name, str) or not db_name.strip():
            return False
        return db_name.strip() in self._conns
    
    
    def close(self, db_name: str) -> None:
        """
        Close and remove a single cached connection (if present).
        """
        if not isinstance(db_name, str) or not db_name.strip():
            raise ValueError("db_name must be a non-empty string.")
        db = db_name.strip()
        conn = self._conns.pop(db, None)
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
    

    def close_all(self) -> None:
        """
        Close and clear all cached connections.
        """
        for db, conn in list(self._conns.items()):
            try:
                conn.close()
            except Exception:
                pass
        self._conns.clear()



    




