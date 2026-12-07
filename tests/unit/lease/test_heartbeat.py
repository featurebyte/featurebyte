"""
Heartbeat under load, Postgres only: the Redis implementation refreshes with an asyncio task, so
these scenarios are expected to fail or be flaky there (that is the reason for the redesign).
"""

import asyncio
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from featurebyte.utils.lease import LeaseDatabase, LeaseSettings, PostgresSemaphore


def _owned_rows(database, key):
    with database.engine.connect() as conn:
        rows = conn.execute(database.statements.locked.bindparams(key=key, slot=0)).all()
    return rows


@pytest.mark.asyncio
@pytest.mark.timeout(300)
async def test_slots_survive_saturated_executor_and_pool(settings):
    """
    Saturate the default executor and the SQLAlchemy pool, hold 3 slots for more than three lease
    periods (over 90 s): no slot is lost and the high-water mark never exceeds the limit.
    """
    database = LeaseDatabase(
        LeaseSettings(uri=settings.uri, schema=settings.schema, pool_size=2, max_overflow=1)
    )
    key = "heartbeat-load"
    release = threading.Event()
    loop = asyncio.get_running_loop()
    # more blocking sleeps than the default executor has threads, like running warehouse queries
    loop.set_default_executor(ThreadPoolExecutor(max_workers=4))
    blockers = [loop.run_in_executor(None, release.wait, 200) for _ in range(8)]

    inside = 0
    high_water = 0
    holders = [PostgresSemaphore(database, key, 3, 30) for _ in range(3)]
    for holder in holders:
        await holder.__aenter__()
        inside += 1
        high_water = max(high_water, inside)

    async def waiter():
        nonlocal inside, high_water
        async with PostgresSemaphore(database, key, 3, 200):
            inside += 1  # pragma: no cover
            high_water = max(high_water, inside)  # pragma: no cover

    # more polling waiters than pool_size + max_overflow
    waiters = [asyncio.create_task(waiter()) for _ in range(20)]
    try:
        await asyncio.sleep(95)
        assert not any(holder.lost for holder in holders)
        assert high_water <= 3
        with database.engine.connect() as conn:
            live = conn.execute(
                database.statements.owned.bindparams(key=f"sem:{key}", slot=0, owner="x")
            ).all()
            assert live == []
            held = conn.execute(
                __import__("sqlalchemy").text(
                    f"SELECT count(*) FROM {database.statements.table} "
                    "WHERE key = :key AND expires_at > clock_timestamp()"
                ),
                {"key": f"sem:{key}"},
            ).scalar()
        assert held == 3
    finally:
        for task in waiters:
            task.cancel()
        await asyncio.gather(*waiters, return_exceptions=True)
        for holder in holders:
            await holder.__aexit__(None, None, None)
        release.set()
        await asyncio.gather(*blockers)
        database.heartbeat.stop()
        database.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.timeout(200)
async def test_slots_survive_blocked_event_loop(database):
    """Blocking the event loop for 40 s (longer than the 30 s lease) loses no slot"""
    semaphore = PostgresSemaphore(database, "heartbeat-blocked", 1, 10)
    async with semaphore:
        renewals_before = database.heartbeat.renewal_statements
        time.sleep(40)  # a synchronous sleep, the event loop is blocked
        assert not semaphore.lost
        assert database.heartbeat.renewal_statements >= renewals_before + 2
        other = PostgresSemaphore(database, "heartbeat-blocked", 1, 2)
        with pytest.raises(TimeoutError):
            await other.__aenter__()
