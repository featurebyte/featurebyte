"""
Semaphore contract tests, run against both the Redis and the Postgres implementation.

Known, accepted differences (D4): the Postgres semaphore has no FIFO ordering and polls about every
1 s instead of 0.1 s. Neither shows as a failing test, so there is no ordering assertion here.
"""

import asyncio
import signal
import time
import uuid

import pytest

from tests.unit.lease.conftest import REDIS_URI
from tests.unit.lease.helpers import spawn, wait_ready
from tests.unit.lease.impls import make_semaphore


@pytest.fixture(name="impl", params=["redis", "postgres"])
def impl_fixture(request):
    """Semaphore implementation under test"""
    return request.param


@pytest.fixture(name="context")
def context_fixture(impl, redis_client, database):
    """Clients for the implementation under test (both are requested so each is available)"""
    return {"redis": redis_client, "database": database}


@pytest.fixture(name="key")
def key_fixture():
    """A unique key per test"""
    return f"test-{uuid.uuid4().hex}"


@pytest.mark.asyncio
async def test_limit_is_never_exceeded(impl, context, key):
    """With limit=3 and 30 contenders, the number inside never exceeds 3 (high-water mark)"""
    inside = 0
    high_water = 0
    entered = 0

    async def contender():
        nonlocal inside, high_water, entered
        async with make_semaphore(impl, context, key, 3, 120):
            inside += 1
            entered += 1
            high_water = max(high_water, inside)
            await asyncio.sleep(0.05)
            inside -= 1

    await asyncio.gather(*[contender() for _ in range(30)])
    assert entered == 30
    assert high_water == 3


@pytest.mark.asyncio
async def test_second_enter_raises_runtime_error(impl, context, key):
    """Entering a semaphore that is already entered raises RuntimeError"""
    semaphore = make_semaphore(impl, context, key, 2, 10)
    async with semaphore:
        with pytest.raises(RuntimeError):
            await semaphore.__aenter__()


@pytest.mark.asyncio
async def test_timeout_raises_timeout_error(impl, context, key):
    """With every slot held, a waiter raises TimeoutError after its timeout"""
    async with make_semaphore(impl, context, key, 1, 10):
        start = time.monotonic()
        with pytest.raises(TimeoutError, match="Failed to acquire semaphore after"):
            async with make_semaphore(impl, context, key, 1, 2):
                pass  # pragma: no cover
        assert 1.5 <= time.monotonic() - start < 6


@pytest.mark.asyncio
async def test_lowered_limit(impl, context, key):
    """A caller with a lowered limit is blocked while the slots below it are held"""
    holders = [make_semaphore(impl, context, key, 3, 10) for _ in range(3)]
    for holder in holders:
        await holder.__aenter__()
    with pytest.raises(TimeoutError):
        async with make_semaphore(impl, context, key, 2, 2):
            pass  # pragma: no cover
    for holder in holders:
        await holder.__aexit__(None, None, None)
    async with make_semaphore(impl, context, key, 2, 5):
        pass


@pytest.mark.asyncio
@pytest.mark.timeout(120)
async def test_killed_holder_slot_is_reclaimed(impl, context, key, settings):
    """The slot of a SIGKILLed holder comes back within about 45 s"""
    proc = spawn(settings, REDIS_URI, mode="hold_semaphore", impl=impl, key=key, limit=1)
    try:
        wait_ready(proc)
        with pytest.raises(TimeoutError):
            async with make_semaphore(impl, context, key, 1, 2):
                pass  # pragma: no cover
        proc.send_signal(signal.SIGKILL)
        proc.wait()
        killed_at = time.monotonic()
        async with make_semaphore(impl, context, key, 1, 45):
            pass
        assert time.monotonic() - killed_at < 45
    finally:
        proc.kill()
        proc.communicate()
