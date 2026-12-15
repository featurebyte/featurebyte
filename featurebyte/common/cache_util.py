"""
Helpers for memoizing results in cachetools-compatible caches
"""

import functools
from typing import Any, Callable, Coroutine, MutableMapping, Optional, ParamSpec, TypeVar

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


def cached_method(
    cache: Callable[[Any], Optional[MutableMapping[Any, Any]]],
    key: Callable[..., Any] = keys.hashkey,
) -> Callable[[Callable[P, T]], Callable[P, T]]:
    """
    Decorator to memoize the result of a method in a per-instance cache.

    This mirrors `cachetools.cachedmethod` but returns a plain function, so that it can be placed
    under `@property` and used on pydantic models. cachetools 8 returns a descriptor that rejects
    being wrapped by `@property` and stores state in the instance `__dict__` under the method's name,
    which is incompatible with both.

    Parameters
    ----------
    cache: Callable[[Any], Optional[MutableMapping[Any, Any]]]
        Function returning the cache to use for an instance. Caching is skipped if it returns None
    key: Callable[..., Any]
        Function computing the cache key from the instance and call arguments

    Returns
    -------
    Callable[[Callable[P, T]], Callable[P, T]]
    """

    def decorator(method: Callable[P, T]) -> Callable[P, T]:
        @functools.wraps(method)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> T:
            instance_cache = cache(args[0])
            if instance_cache is None:
                return method(*args, **kwargs)

            cache_key = key(*args, **kwargs)
            try:
                return instance_cache[cache_key]  # type: ignore[no-any-return]
            except KeyError:
                pass

            value = method(*args, **kwargs)
            try:
                instance_cache[cache_key] = value
            except ValueError:
                pass  # value too large for the cache
            return value

        return wrapper

    return decorator
