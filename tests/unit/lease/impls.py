"""
The two semaphore implementations behind one factory, so the same contract tests run on both
"""

import os
from typing import Any

from featurebyte.utils.async_helper import RedisFairCountingSemaphore
from featurebyte.utils.lease import LeaseDatabase, LeaseSettings, PostgresSemaphore


def make_semaphore(impl: str, context: dict[str, Any], key: str, limit: int, timeout: float) -> Any:
    """
    Build a semaphore of the requested implementation

    `context` holds `redis` (a client) and `database` (a LeaseDatabase); the child processes of the
    kill tests rebuild both from the environment with `context_from_env`.
    """
    if impl == "redis":
        return RedisFairCountingSemaphore(
            redis=context["redis"], key=key, limit=limit, timeout=int(timeout)
        )
    return PostgresSemaphore(database=context["database"], key=key, limit=limit, timeout=timeout)


def context_from_env(impl: str) -> dict[str, Any]:
    """
    Rebuild the context in a child process from LEASE_TEST_* variables
    """
    if impl == "redis":
        import redis

        return {"redis": redis.Redis.from_url(os.environ["LEASE_TEST_REDIS_URI"])}
    settings = LeaseSettings(
        uri=os.environ["LEASE_TEST_POSTGRES_URI"], schema=os.environ["LEASE_TEST_SCHEMA"]
    )
    return {"database": LeaseDatabase(settings)}
