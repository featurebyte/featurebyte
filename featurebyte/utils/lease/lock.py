"""
Distributed lock on a Postgres lease table, a drop-in for the part of redis-py's Lock that
FeatureByte uses.

Behaviour (decision D7, Redis parity)
-------------------------------------
- `timeout=N` writes one fixed expiry of N seconds at acquire. There is no renewal: a holder that
  runs past N loses the lock silently, exactly as with Redis. `timeout=None` means no expiry.
- The lock is not reentrant: a second acquire of the same name blocks (or returns False), even
  from the same process.
- The database clock decides expiry, never the clock of the pod.
- A database error on acquire propagates (fail closed). A database error on release is logged and
  the row is left to expire.

Manual unlock
-------------
Postgres never forgets a lock on restart, so a lock left by a killed holder stays until its
expiry. To free one by hand::

    DELETE FROM featurebyte.lock_leases WHERE key = 'lock:<name>';
"""

from __future__ import annotations

import logging
import random
import time
import uuid
from types import TracebackType
from typing import Any, Optional, Type

from redis.exceptions import LockError, LockNotOwnedError

from featurebyte.utils.lease.db import LeaseDatabase

logger = logging.getLogger(__name__)

LOCK_PREFIX = "lock:"
POLL_START_SECONDS = 0.1
POLL_MAX_SECONDS = 1.0


def poll_delay(interval: float) -> float:
    """
    Time to wait before the next attempt, with jitter so waiters do not poll in step

    Parameters
    ----------
    interval: float
        Current polling interval in seconds

    Returns
    -------
    float
    """
    return interval * random.uniform(0.75, 1.25)


def next_poll_interval(interval: float) -> float:
    """
    Back off the polling interval, up to POLL_MAX_SECONDS

    Parameters
    ----------
    interval: float
        Current polling interval in seconds

    Returns
    -------
    float
    """
    return min(interval * 1.5, POLL_MAX_SECONDS)


class PostgresLock:
    """
    A lock stored as one row of the lease table (slot 0)
    """

    def __init__(
        self,
        database: LeaseDatabase,
        name: str,
        timeout: Optional[float] = None,
        sleep: float = POLL_START_SECONDS,
        blocking: bool = True,
        blocking_timeout: Optional[float] = None,
    ):
        self._database = database
        self.name = name
        self.timeout = timeout
        self.sleep = sleep
        self.blocking = blocking
        self.blocking_timeout = blocking_timeout
        self._key = f"{LOCK_PREFIX}{name}"
        self._token: Optional[str] = None

    def _params(self, token: str) -> dict[str, Any]:
        return {"key": self._key, "slot": 0, "owner": token}

    def _try_acquire(self, token: str) -> bool:
        stmts = self._database.statements
        if self.timeout is None:
            rows = self._database.execute(stmts.acquire_no_expiry, self._params(token))
        else:
            rows = self._database.execute(
                stmts.acquire, {**self._params(token), "lease": float(self.timeout)}
            )
        return bool(rows)

    def acquire(
        self,
        blocking: Optional[bool] = None,
        blocking_timeout: Optional[float] = None,
        token: Optional[str] = None,
    ) -> bool:
        """
        Try to acquire the lock.

        Non-blocking returns False at once if the lock is busy. Blocking polls (0.1 s growing to
        1 s, with jitter) until `blocking_timeout` (forever if None) and then returns False, like
        redis-py, it does not raise.

        Parameters
        ----------
        blocking: Optional[bool]
            Wait for the lock, defaults to the value given to the constructor
        blocking_timeout: Optional[float]
            Maximum seconds to wait, defaults to the value given to the constructor
        token: Optional[str]
            Owner token, random by default

        Returns
        -------
        bool
            True if the lock was acquired
        """
        blocking = self.blocking if blocking is None else blocking
        blocking_timeout = self.blocking_timeout if blocking_timeout is None else blocking_timeout
        new_token = token or uuid.uuid4().hex
        start = time.monotonic()
        interval = self.sleep
        while True:
            if self._try_acquire(new_token):
                self._token = new_token
                self._database.maybe_sweep()
                return True
            if not blocking:
                return False
            remaining = (
                None if blocking_timeout is None else blocking_timeout - (time.monotonic() - start)
            )
            if remaining is not None and remaining <= 0:
                return False
            delay = poll_delay(interval)
            time.sleep(delay if remaining is None else min(delay, remaining))
            interval = next_poll_interval(interval)

    def release(self) -> None:
        """
        Release the lock

        Raises
        ------
        LockError
            If the lock was never acquired through this object
        LockNotOwnedError
            If the lock is no longer owned (it expired and may belong to someone else)
        """
        token = self._token
        if token is None:
            raise LockError("Cannot release an unlocked lock")
        self._token = None
        try:
            rows = self._database.execute(self._database.statements.release, self._params(token))
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "Failed to release lock %s, it will expire on its own after %s s. To free it by "
                "hand: DELETE FROM %s WHERE key = '%s'. Error: %s",
                self.name,
                self.timeout,
                self._database.statements.table,
                self._key,
                exc,
            )
            return
        # An expired lease that nobody took over is still deleted, but it counts as lost, as in Redis
        # where an expired key is gone and release() raises
        if not rows or not rows[0]["live"]:
            raise LockNotOwnedError("Cannot release a lock that's no longer owned")

    def owned(self) -> bool:
        """
        Whether this object holds the lock and it has not expired

        Returns
        -------
        bool
            False on a database error, which is logged
        """
        if self._token is None:
            return False
        try:
            rows = self._database.execute(
                self._database.statements.owned, self._params(self._token)
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("Failed to check ownership of lock %s: %s", self.name, exc)
            return False
        return bool(rows)

    def locked(self) -> bool:
        """
        Whether anyone holds the lock

        Returns
        -------
        bool
        """
        rows = self._database.execute(
            self._database.statements.locked, {"key": self._key, "slot": 0}
        )
        return bool(rows)

    def extend(self, *args: Any, **kwargs: Any) -> bool:
        """
        Not supported, no caller needs it (D7: locks are not renewed)

        Parameters
        ----------
        args: Any
            Ignored
        kwargs: Any
            Ignored

        Raises
        ------
        NotImplementedError
            Always
        """
        raise NotImplementedError("Postgres locks are not extended")

    def reacquire(self) -> bool:
        """
        Not supported, no caller needs it (D7: locks are not renewed)

        Raises
        ------
        NotImplementedError
            Always
        """
        raise NotImplementedError("Postgres locks are not reacquired")

    def __enter__(self) -> PostgresLock:
        if self.acquire():
            return self
        raise LockError("Unable to acquire lock within the time specified")

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> None:
        self.release()
