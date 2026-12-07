"""
Transitional shim: a Redis client whose locks live in Postgres.

Every other Redis command (cache, publish, queue scan) is inherited and unchanged, so call sites
keep using `self.redis.lock(...)`. The name says what it is on purpose; it goes away when Redis is
no longer needed for anything else (phase 6 of the plan).
"""

from __future__ import annotations

from typing import Any, Optional

from redis import Redis

from featurebyte.utils.lease.db import LeaseDatabase, get_lease_database
from featurebyte.utils.lease.lock import PostgresLock


class RedisWithPostgresLocks(Redis):  # type: ignore[type-arg]
    """
    Redis client that overrides only `lock()`, which returns a PostgresLock
    """

    lease_database: Optional[LeaseDatabase] = None

    def get_lease_database(self) -> LeaseDatabase:
        """
        Get the lease database (from the LOCK_POSTGRES_* environment unless one was set)

        Returns
        -------
        LeaseDatabase
        """
        if self.lease_database is None:
            self.lease_database = get_lease_database()
        return self.lease_database

    def lock(  # type: ignore[override]
        self,
        name: str,
        timeout: Optional[float] = None,
        sleep: float = 0.1,
        blocking: bool = True,
        blocking_timeout: Optional[float] = None,
        lock_class: Any = None,
        thread_local: bool = True,
    ) -> PostgresLock:
        """
        Create a lock with the arguments of Redis.lock. `lock_class` and `thread_local` are ignored.

        Parameters
        ----------
        name: str
            Name of the lock
        timeout: Optional[float]
            Fixed expiry in seconds, no renewal. None means no expiry.
        sleep: float
            First poll interval while waiting
        blocking: bool
            Whether acquire() waits by default
        blocking_timeout: Optional[float]
            Default maximum wait of acquire()
        lock_class: Any
            Ignored
        thread_local: bool
            Ignored

        Returns
        -------
        PostgresLock
        """
        return PostgresLock(
            self.get_lease_database(),
            name,
            timeout=timeout,
            sleep=sleep,
            blocking=blocking,
            blocking_timeout=blocking_timeout,
        )
