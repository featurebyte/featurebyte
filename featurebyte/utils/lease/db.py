"""
Database access of the Postgres lease provider: lazy engine, bootstrap, retries and the executor
"""

from __future__ import annotations

import logging
import os
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Mapping, Optional

from sqlalchemy import Connection, Engine, create_engine, text
from sqlalchemy.exc import InterfaceError, OperationalError
from sqlalchemy.pool import NullPool

from featurebyte.utils.lease.config import LeaseSettings
from featurebyte.utils.lease.sql import Statements

logger = logging.getLogger(__name__)

# A short bounded retry on transient connection errors (D3: then raise, never proceed unlocked)
RETRY_BACKOFF_SECONDS = (0.2, 0.5)
# Roughly 1% of successful acquires sweep rows that expired more than a day ago
SWEEP_PROBABILITY = 0.01
EXECUTOR_THREADS = 4

_executor_lock = threading.Lock()
_executor: Optional[ThreadPoolExecutor] = None
_executor_pid: Optional[int] = None


def get_lease_executor() -> ThreadPoolExecutor:
    """
    Get the small executor dedicated to lease statements.

    Lease statements must never run on asyncio's default executor: warehouse queries occupy it, and
    polls and renewals queued there would wait behind them.

    Returns
    -------
    ThreadPoolExecutor
    """
    global _executor, _executor_pid  # noqa: PLW0603
    with _executor_lock:
        if _executor is None or _executor_pid != os.getpid():
            # A forked child must not reuse the parent's executor threads
            _executor = ThreadPoolExecutor(
                max_workers=EXECUTOR_THREADS, thread_name_prefix="lease-db"
            )
            _executor_pid = os.getpid()
        return _executor


class LeaseDatabase:
    """
    One per process and settings: owns the SQLAlchemy engine (created lazily, so import never
    opens a connection) and the heartbeat of the leases the process holds.
    """

    def __init__(self, settings: LeaseSettings):
        self.settings = settings
        self.statements = Statements(settings.schema)
        self._engine: Optional[Engine] = None
        self._engine_pid: Optional[int] = None
        self._engine_lock = threading.Lock()
        self._bootstrapped = False
        self._heartbeat: Any = None
        self._heartbeat_pid: Optional[int] = None

    def _connect_args(self) -> Dict[str, Any]:
        args: Dict[str, Any] = {
            "keepalives": 1,
            "keepalives_idle": 60,
            "keepalives_interval": 10,
            "keepalives_count": 5,
        }
        if self.settings.ssl_ca:
            args["sslrootcert"] = self.settings.ssl_ca
        if self.settings.ssl_cert:
            args["sslcert"] = self.settings.ssl_cert
        if self.settings.ssl_key:
            args["sslkey"] = self.settings.ssl_key
        return args

    @property
    def engine(self) -> Engine:
        """
        The pooled engine of this process, created on first use.

        After a fork the child must not reuse the parent's connections: the inherited engine is
        disposed without closing them (SQLAlchemy's documented pattern) and a new one is created.

        Returns
        -------
        Engine
        """
        with self._engine_lock:
            if self._engine is not None and self._engine_pid != os.getpid():
                self._engine.dispose(close=False)
                self._engine = None
                self._bootstrapped = False
            if self._engine is None:
                self._engine = create_engine(
                    self.settings.uri,
                    pool_pre_ping=True,
                    pool_recycle=self.settings.pool_recycle,
                    pool_size=self.settings.pool_size,
                    max_overflow=self.settings.max_overflow,
                    isolation_level="AUTOCOMMIT",
                    connect_args=self._connect_args(),
                )
                self._engine_pid = os.getpid()
            return self._engine

    def open_dedicated_connection(self) -> Connection:
        """
        Open a connection outside the pool, for the heartbeat thread.

        Returns
        -------
        Connection
        """
        engine = create_engine(
            self.settings.uri,
            poolclass=NullPool,
            isolation_level="AUTOCOMMIT",
            connect_args=self._connect_args(),
        )
        return engine.connect()

    def execute(
        self, statement: Any, params: Optional[Mapping[str, Any]] = None
    ) -> List[Mapping[str, Any]]:
        """
        Run one statement on a pooled connection in autocommit mode.

        Transient connection errors are retried a few times with backoff, then raised. A failure
        is never swallowed: callers fail closed.

        Parameters
        ----------
        statement: Any
            A SQLAlchemy text clause
        params: Optional[Mapping[str, Any]]
            Bind parameters

        Returns
        -------
        List[Mapping[str, Any]]
            The returned rows (empty when the statement returns none)

        Raises
        ------
        OperationalError
            If the database is still unreachable after the retries
        InterfaceError
            If the connection layer keeps failing after the retries
        """
        self.ensure_schema()
        attempt = 0
        while True:
            try:
                with self.engine.connect() as conn:
                    result = conn.execute(statement, dict(params or {}))
                    return [dict(row) for row in result.mappings()] if result.returns_rows else []
            except (OperationalError, InterfaceError) as exc:
                if attempt >= len(RETRY_BACKOFF_SECONDS):
                    raise
                logger.warning("Lease statement failed, retrying: %s", exc)
                time.sleep(RETRY_BACKOFF_SECONDS[attempt])
                attempt += 1

    def ensure_schema(self) -> None:
        """
        Create the schema and table if they are missing. Done once per process.

        The existence checks come first because CREATE ... IF NOT EXISTS still needs the CREATE
        privilege even when the object exists, and the platform provisions the schema.
        """
        if self._bootstrapped and self._engine_pid == os.getpid():
            return
        stmts = self.statements
        engine = self.engine
        with engine.connect() as conn:
            schema_exists = conn.execute(stmts.schema_exists, {"schema": stmts.schema}).first()
            table_exists = conn.execute(stmts.table_exists, {"table_name": stmts.table}).scalar()
        if not (schema_exists and table_exists):
            with engine.connect().execution_options(isolation_level="READ COMMITTED") as conn:
                with conn.begin():
                    # serialise concurrent bootstraps, the lock is held for this transaction only
                    conn.execute(stmts.bootstrap_lock, {"name": stmts.table})
                    conn.execute(text(stmts.create_schema))
                    conn.execute(text(stmts.create_table))
                    conn.execute(text(stmts.create_index))
        self._bootstrapped = True

    def maybe_sweep(self) -> None:
        """
        Opportunistically delete rows that expired more than a day ago. Never raises.
        """
        if random.random() >= SWEEP_PROBABILITY:
            return
        try:
            self.execute(self.statements.sweep)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Lease sweep failed: %s", exc)

    @property
    def heartbeat(self) -> Any:
        """
        The heartbeat of this process, created on first use and recreated in a forked child.

        Returns
        -------
        LeaseHeartbeat
        """
        from featurebyte.utils.lease.heartbeat import LeaseHeartbeat

        with self._engine_lock:
            if self._heartbeat is None or self._heartbeat_pid != os.getpid():
                self._heartbeat = LeaseHeartbeat(self)
                self._heartbeat_pid = os.getpid()
            return self._heartbeat


_databases: Dict[LeaseSettings, LeaseDatabase] = {}
_databases_lock = threading.Lock()


def get_lease_database(settings: Optional[LeaseSettings] = None) -> LeaseDatabase:
    """
    Get the process-wide database for some settings (from the environment by default).

    Parameters
    ----------
    settings: Optional[LeaseSettings]
        Settings, defaults to LeaseSettings.from_env()

    Returns
    -------
    LeaseDatabase
    """
    settings = settings or LeaseSettings.from_env()
    with _databases_lock:
        if settings not in _databases:
            _databases[settings] = LeaseDatabase(settings)
        return _databases[settings]
