"""
Backend selection: the default stays Redis, LOCK_BACKEND=postgres swaps only the locks
"""

import asyncio
from unittest.mock import Mock

import pytest

from featurebyte.utils.async_helper import (
    PostgresSemaphore,
    RedisFairCountingSemaphore,
    _make_semaphore,
    asyncio_gather,
)
from featurebyte.utils.lease import (
    PostgresLock,
    RedisWithPostgresLocks,
)
from featurebyte.utils.lease.config import get_lock_backend
from featurebyte.utils.redis import acquire_lock
from featurebyte.worker import get_redis


def test_get_redis__default_is_plain_redis(monkeypatch, mock_redis):
    """Without the flag get_redis keeps calling Redis.from_url through the module-level name"""
    monkeypatch.delenv("LOCK_BACKEND", raising=False)
    assert get_redis("redis://somewhere") is mock_redis
    assert not isinstance(mock_redis, RedisWithPostgresLocks)


def test_get_redis__explicit_redis_is_plain_redis(monkeypatch, mock_redis):
    """LOCK_BACKEND=redis is the same as unset"""
    monkeypatch.setenv("LOCK_BACKEND", "redis")
    assert get_redis("redis://somewhere") is mock_redis


def test_get_redis__postgres_returns_shim(monkeypatch):
    """LOCK_BACKEND=postgres returns RedisWithPostgresLocks, which is still a Redis client"""
    from redis import Redis

    monkeypatch.setenv("LOCK_BACKEND", "postgres")
    client = get_redis("redis://somewhere:6379")
    assert isinstance(client, RedisWithPostgresLocks)
    assert isinstance(client, Redis)
    # building the client opens no connection and needs no Postgres settings yet
    monkeypatch.delenv("LOCK_POSTGRES_URI", raising=False)
    with pytest.raises(ValueError, match="LOCK_POSTGRES_URI"):
        client.lock("name")


def test_get_lock_backend__invalid_value():
    """An unknown backend is an error, not a silent fallback"""
    with pytest.raises(ValueError, match="LOCK_BACKEND"):
        get_lock_backend({"LOCK_BACKEND": "etcd"})
    assert get_lock_backend({}) == "redis"
    assert get_lock_backend({"LOCK_BACKEND": " Postgres "}) == "postgres"


def test_shim_lock_is_postgres_lock(database):
    """lock() returns a PostgresLock with the arguments of Redis.lock"""
    client = RedisWithPostgresLocks()
    client.lease_database = database
    lock = client.lock("name", timeout=5, sleep=0.2, blocking=False, blocking_timeout=1)
    assert isinstance(lock, PostgresLock)
    assert (lock.name, lock.timeout, lock.blocking, lock.blocking_timeout) == ("name", 5, False, 1)


def test_make_semaphore__selection(database):
    """The Postgres client gets PostgresSemaphore, anything else the Redis one"""
    shim = RedisWithPostgresLocks()
    shim.lease_database = database
    assert isinstance(_make_semaphore(shim, "k", 3), PostgresSemaphore)
    assert isinstance(_make_semaphore(Mock(), "k", 3), RedisFairCountingSemaphore)


@pytest.mark.asyncio
async def test_asyncio_gather__postgres_backend(database):
    """asyncio_gather keeps its signature and runs the coroutines through the Postgres semaphore"""
    shim = RedisWithPostgresLocks()
    shim.lease_database = database
    running = 0
    high_water = 0

    async def work(value):
        nonlocal running, high_water
        running += 1
        high_water = max(high_water, running)
        await asyncio.sleep(0.05)
        running -= 1
        return value

    results = await asyncio_gather(
        *[work(i) for i in range(6)], redis=shim, concurrency_key="store", max_concurrency=2
    )
    assert results == list(range(6))
    assert high_water == 2


@pytest.mark.asyncio
async def test_acquire_lock__postgres_backend(database):
    """acquire_lock works through the Postgres shim, is exclusive and releases on exit"""
    shim = RedisWithPostgresLocks()
    shim.lease_database = database
    async with acquire_lock(shim, "wiring", timeout=30):
        with pytest.raises(TimeoutError):
            async with acquire_lock(shim, "wiring", timeout=30, blocking_timeout=0.5):
                pass  # pragma: no cover
    async with acquire_lock(shim, "wiring", timeout=30, blocking_timeout=1):
        pass


@pytest.mark.asyncio
async def test_acquire_lock__default_backend_unchanged():
    """With a plain Redis client the lock calls are made as before (keyword blocking=False)"""
    redis = Mock()
    redis.lock.return_value.acquire.return_value = True
    redis.lock.return_value.owned.return_value = True
    async with acquire_lock(redis, "name", timeout=10):
        pass
    redis.lock.assert_called_once_with("name", timeout=10)
    redis.lock.return_value.acquire.assert_called_once_with(blocking=False)
    redis.lock.return_value.release.assert_called_once_with()


@pytest.mark.asyncio
async def test_acquire_lock__postgres_backs_off_while_waiting(database, monkeypatch):
    """A waiter on a busy lock slows its polling down, so it sends far fewer than 10 statements/s"""
    shim = RedisWithPostgresLocks()
    shim.lease_database = database
    attempts = 0
    original = PostgresLock.acquire

    def counting_acquire(self, *args, **kwargs):
        nonlocal attempts
        attempts += 1
        return original(self, *args, **kwargs)

    monkeypatch.setattr(PostgresLock, "acquire", counting_acquire)
    holder = PostgresLock(database, "backoff", timeout=60)
    assert holder.acquire(blocking=False)
    attempts = 0
    try:
        with pytest.raises(TimeoutError):
            async with acquire_lock(shim, "backoff", timeout=30, blocking_timeout=3):
                pass  # pragma: no cover
    finally:
        holder.release()
    # a flat 0.1 s poll would make about 30 attempts in 3 s
    assert 3 <= attempts <= 12
