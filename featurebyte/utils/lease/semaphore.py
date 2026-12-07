"""
Counting semaphore on the Postgres lease table, the replacement for RedisFairCountingSemaphore.

A semaphore of `limit` slots is `limit` rows (slots 0..limit-1) under the key `sem:<key>`.

Differences from the Redis version (decision D4: FIFO fairness is not required)
-------------------------------------------------------------------------------
- No FIFO ordering. Waiters try the slots in random order, so a freed slot goes to whichever
  waiter polls first.
- Poll latency. The Redis semaphore polls every 0.1 s, this one about every 1 s (with +-50% jitter,
  because asyncio.gather starts every coroutine in phase) to keep the statement rate down. A freed
  slot can wait up to one interval to be taken, which lowers throughput for very short queries.
  Do not fix this by polling faster: with ~100 waiters the statement rate grows with
  waiters / interval.
- Slots are leased for 30 s and renewed every 15 s by one heartbeat thread per process on its own
  connection (see heartbeat.py). A killed holder's slot is free again within 30 s.
- A lowered `limit` needs no cleanup: rows in slots at or above it simply expire.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
import uuid
from types import TracebackType
from typing import Any, Optional, Type

from featurebyte.utils.lease.db import LeaseDatabase, get_lease_executor
from featurebyte.utils.lease.heartbeat import HeldLease

logger = logging.getLogger(__name__)

SEMAPHORE_PREFIX = "sem:"
POLL_INTERVAL_SECONDS = 1.0


class PostgresSemaphore:
    """
    Async context manager holding one of `limit` slots for the key
    """

    def __init__(self, database: LeaseDatabase, key: str, limit: int, timeout: float = 10):
        """
        Initialize the semaphore

        Parameters
        ----------
        database: LeaseDatabase
            Lease database
        key: str
            Semaphore key
        limit: int
            Number of slots
        timeout: float
            Seconds to wait for a slot (not how long a slot may be held)
        """
        self._database = database
        self._key = f"{SEMAPHORE_PREFIX}{key}"
        self._limit = limit
        self._timeout = timeout
        self._owner: Optional[str] = None
        self._slot: Optional[int] = None
        self._held: Optional[HeldLease] = None
        self.wait_seconds: Optional[float] = None

    @property
    def lost(self) -> bool:
        """
        Whether the heartbeat found that the slot expired or was taken over. The holder's query is
        not cancelled, as with the Redis version.

        Returns
        -------
        bool
        """
        return self._held is not None and self._held.lost.is_set()

    def _try_slot(self, owner: str, slot: int, lease: float) -> bool:
        rows = self._database.execute(
            self._database.statements.acquire,
            {"key": self._key, "slot": slot, "owner": owner, "lease": lease},
        )
        return bool(rows)

    async def _run(self, func: Any, *args: Any) -> Any:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(get_lease_executor(), func, *args)

    async def __aenter__(self) -> PostgresSemaphore:
        """
        Acquire a slot, polling until one is free or the timeout passes

        Returns
        -------
        PostgresSemaphore

        Raises
        ------
        RuntimeError
            If the semaphore is already acquired
        TimeoutError
            If no slot is free within the timeout
        """
        if self._owner:
            raise RuntimeError("Semaphore already acquired")
        owner = uuid.uuid4().hex
        heartbeat = self._database.heartbeat
        lease = float(heartbeat.lease_seconds)
        start = time.monotonic()
        while True:
            slots = random.sample(range(self._limit), self._limit)
            for slot in slots:
                if await self._run(self._try_slot, owner, slot, lease):
                    self._owner = owner
                    self._slot = slot
                    self._held = heartbeat.register(owner, self._key, slot)
                    self.wait_seconds = time.monotonic() - start
                    logger.debug(
                        "Semaphore %s slot %s acquired after %.2fs",
                        self._key,
                        slot,
                        self.wait_seconds,
                    )
                    return self
            elapsed = time.monotonic() - start
            if elapsed >= self._timeout:
                raise TimeoutError(f"Failed to acquire semaphore after {elapsed}s")
            delay = POLL_INTERVAL_SECONDS * random.uniform(0.5, 1.5)
            await asyncio.sleep(min(delay, max(self._timeout - elapsed, 0)))

    async def __aexit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> None:
        """
        Release the slot. A database error is logged: the slot expires within the lease.

        Parameters
        ----------
        exc_type: Optional[Type[BaseException]]
            Exception type
        exc_value: Optional[BaseException]
            Exception
        traceback: Optional[TracebackType]
            Traceback
        """
        owner, slot = self._owner, self._slot
        if owner is None or slot is None:
            return
        self._database.heartbeat.unregister(owner)
        self._owner = None
        self._slot = None
        try:
            await self._run(
                self._database.execute,
                self._database.statements.release,
                {"key": self._key, "slot": slot, "owner": owner},
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "Failed to release semaphore %s slot %s, it expires on its own: %s",
                self._key,
                slot,
                exc,
            )
