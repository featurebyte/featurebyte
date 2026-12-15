"""
Tests for async_cache module
"""

import operator

import pytest
from cachetools import LRUCache
from pydantic import BaseModel, PrivateAttr

from featurebyte.common.cache_util import async_cached, cached_method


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


class _Obj(BaseModel):
    """Pydantic model using the decorator under @property, as the SDK classes do"""

    value: int
    _cache: LRUCache = PrivateAttr(default_factory=lambda: LRUCache(maxsize=10))
    _calls: list = PrivateAttr(default_factory=list)

    @property
    @cached_method(cache=operator.attrgetter("_cache"), key=lambda obj: obj.value)
    def doubled(self):
        self._calls.append(1)
        return self.value * 2

    @cached_method(cache=operator.attrgetter("_cache"), key=lambda obj, extra=0: (obj.value, extra))
    def add(self, extra=0):
        self._calls.append(1)
        return self.value + extra

    @cached_method(cache=lambda obj: None)
    def uncached(self):
        self._calls.append(1)
        return 1


def test_cached_method__property_on_pydantic_model():
    """Test cached_method can be stacked under @property on a pydantic model"""
    obj = _Obj(value=2)
    assert obj.doubled == 4
    assert obj.doubled == 4
    assert len(obj._calls) == 1


def test_cached_method__arguments_in_key():
    """Test call arguments are passed to the key function"""
    obj = _Obj(value=2)
    assert obj.add(1) == 3
    assert obj.add(1) == 3
    assert obj.add(extra=2) == 4
    assert len(obj._calls) == 2


def test_cached_method__no_cache():
    """Test caching is skipped when the cache getter returns None"""
    obj = _Obj(value=2)
    obj.uncached()
    obj.uncached()
    assert len(obj._calls) == 2
