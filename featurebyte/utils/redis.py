"""
Redis utilities
"""

from __future__ import annotations

import asyncio
import functools
import time
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Optional

from redis import Redis
from redis.exceptions import LockNotOwnedError
from redis.lock import Lock

from featurebyte.utils.lease import RedisWithPostgresLocks
from featurebyte.utils.lease.db import get_lease_executor
from featurebyte.utils.lease.lock import POLL_START_SECONDS, next_poll_interval, poll_delay


@asynccontextmanager
async def acquire_lock(
    redis: Redis[Any],
    name: str,
    timeout: Optional[int] = None,
    blocking_timeout: Optional[int] = None,
) -> AsyncIterator[Lock]:
    """
    Asynchronously acquires a Redis lock, handling scenarios where the lock is not owned on release.

    This context manager attempts to acquire a lock with the specified `name` in Redis.
    If a `timeout` is provided, the lock will automatically release after the specified duration.
    The `blocking_timeout`, if given, sets the maximum time the method will attempt to acquire the
    lock before raising a `TimeoutError`.

    Parameters
    ----------
    redis: Redis[Any]
        Redis client instance.
    name: str
        Name of the lock.
    timeout: Optional[int]
        Maximum duration in seconds for which the lock should be held. If not specified, the lock
        will be held indefinitely until explicitly released.
    blocking_timeout: Optional[int]
        Maximum duration in seconds to wait for acquiring the lock. If not specified, the method
        will attempt to acquire the lock indefinitely.

    Yields
    ------
    Lock
        The acquired lock instance.

    Raises
    ------
    TimeoutError
        If the lock cannot be acquired within the specified `blocking_timeout`.
    """
    now = time.time()

    lock = redis.lock(name, timeout=timeout)
    lock_acquired = False

    async def _call(func: Any, **kwargs: Any) -> Any:
        # Postgres statements run on the lease module's own executor, never on the event loop or
        # asyncio's default executor. Redis calls are made inline, as before.
        if isinstance(redis, RedisWithPostgresLocks):
            return await asyncio.get_running_loop().run_in_executor(
                get_lease_executor(), functools.partial(func, **kwargs)
            )
        return func(**kwargs)

    # Redis polls every 0.1 s as before. Each Postgres poll is a statement, so it backs off to 1 s
    is_postgres = isinstance(redis, RedisWithPostgresLocks)
    interval = POLL_START_SECONDS
    while blocking_timeout is None or time.time() - now < blocking_timeout:
        if await _call(lock.acquire, blocking=False):
            lock_acquired = True
            break
        if is_postgres:
            delay = poll_delay(interval)
            if blocking_timeout is not None:
                delay = min(delay, max(blocking_timeout - (time.time() - now), 0))
            await asyncio.sleep(delay)
            interval = next_poll_interval(interval)
        else:
            await asyncio.sleep(0.1)

    if not lock_acquired:
        raise TimeoutError(f"Failed to acquire lock after {time.time() - now}s")

    try:
        yield lock
    finally:
        if await _call(lock.owned):
            try:
                await _call(lock.release)
            except LockNotOwnedError:
                # Lock may have expired before release
                pass
