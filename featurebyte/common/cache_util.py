"""
Helpers for memoizing results in cachetools-compatible caches
"""

import functools
from typing import Any, Callable, Coroutine, MutableMapping, ParamSpec, TypeVar

from cachetools import keys

T = TypeVar("T")
P = ParamSpec("P")
AsyncFunc = Callable[P, Coroutine[Any, Any, T]]


def async_cached(
    cache: MutableMapping[Any, Any],
    key: Callable[..., Any] = keys.hashkey,
) -> Callable[[AsyncFunc[P, T]], AsyncFunc[P, T]]:
    """
    Decorator to memoize the result of a coroutine function in the given cache.

    Concurrent calls with the same key are not deduplicated: each runs the wrapped coroutine and the
    last result is stored.

    Parameters
    ----------
    cache: MutableMapping[Any, Any]
        Cache used to store results
    key: Callable[..., Any]
        Function computing the cache key from the call arguments

    Returns
    -------
    Callable[[AsyncFunc[P, T]], AsyncFunc[P, T]]
    """

    def decorator(func: AsyncFunc[P, T]) -> AsyncFunc[P, T]:
        @functools.wraps(func)
        async def wrapper(*args: P.args, **kwargs: P.kwargs) -> T:
            cache_key = key(*args, **kwargs)
            try:
                return cache[cache_key]  # type: ignore[no-any-return]
            except KeyError:
                pass

            value = await func(*args, **kwargs)
            try:
                cache[cache_key] = value
            except ValueError:
                pass  # value too large for the cache
            return value

        return wrapper

    return decorator


def get_or_compute(
    cache: MutableMapping[Any, Any],
    key: Any,
    compute: Callable[[], T],
) -> T:
    """
    Return the cached value for the key, computing and storing it on a miss.

    This is used instead of cachetools' `cachedmethod` on pydantic models, because its descriptor
    stores state in the instance `__dict__` under the method's name, which does not work with
    pydantic's handling of underscore-prefixed class attributes.

    Parameters
    ----------
    cache: MutableMapping[Any, Any]
        Cache used to store results
    key: Any
        Cache key
    compute: Callable[[], T]
        Function computing the value on a cache miss

    Returns
    -------
    T
    """
    try:
        return cache[key]  # type: ignore[no-any-return]
    except KeyError:
        pass

    value = compute()
    try:
        cache[key] = value
    except ValueError:
        pass  # value too large for the cache
    return value
