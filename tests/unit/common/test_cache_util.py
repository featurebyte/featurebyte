"""
Tests for async_cache module
"""

import pytest
from cachetools import LRUCache

from featurebyte.common.cache_util import async_cached, get_or_compute


@pytest.mark.asyncio
async def test_async_cached__hit_and_miss():
    """Test results are cached by key"""
    calls = []

    @async_cached(cache=LRUCache(maxsize=10), key=lambda a, b=0: a)
    async def func(a, b=0):
        calls.append((a, b))
        return a + b

    assert await func(1, b=1) == 2
    assert await func(1, b=5) == 2  # b is excluded from key, cache hit
    assert await func(2) == 2
    assert calls == [(1, 1), (2, 0)]


@pytest.mark.asyncio
async def test_async_cached__value_too_large():
    """Test result is still returned when the cache rejects the value"""

    class _Cache(dict):
        def __setitem__(self, key, value):
            raise ValueError("too large")

    @async_cached(cache=_Cache())
    async def func():
        return 1

    assert await func() == 1


def test_get_or_compute():
    """Test value is computed once per key"""
    cache = LRUCache(maxsize=10)
    calls = []

    def compute():
        calls.append(1)
        return "value"

    assert get_or_compute(cache, "k", compute) == "value"
    assert get_or_compute(cache, "k", compute) == "value"
    assert len(calls) == 1
