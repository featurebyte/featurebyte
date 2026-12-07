"""
Renewal of the semaphore leases a process holds: one daemon thread on its own connection.

An asyncio task would stop whenever the event loop is blocked, and a task on the default executor
would queue behind running warehouse queries. A thread with a dedicated connection depends on
neither.
"""

from __future__ import annotations

import atexit
import logging
import threading
import time
from typing import TYPE_CHECKING, Dict, Optional

from sqlalchemy import Connection

if TYPE_CHECKING:
    from featurebyte.utils.lease.db import LeaseDatabase

logger = logging.getLogger(__name__)

LEASE_SECONDS = 30
RENEW_INTERVAL_SECONDS = 15
RECONNECT_BACKOFF_SECONDS = (0.5, 1, 2, 5)


class HeldLease:
    """
    A lease registered for renewal
    """

    def __init__(self, key: str, slot: int):
        self.key = key
        self.slot = slot
        self.lost = threading.Event()


class LeaseHeartbeat:
    """
    Renews every registered lease of this process in one statement every renew interval.
    """

    def __init__(
        self,
        database: LeaseDatabase,
        lease_seconds: float = LEASE_SECONDS,
        interval_seconds: float = RENEW_INTERVAL_SECONDS,
    ):
        self._database = database
        self._lease_seconds = lease_seconds
        self._interval_seconds = interval_seconds
        self._held: Dict[str, HeldLease] = {}
        self._mutex = threading.Lock()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._conn: Optional[Connection] = None
        self._last_success = time.monotonic()
        self.renewal_statements = 0

    @property
    def lease_seconds(self) -> float:
        """
        Lease duration written at acquire and on every renewal

        Returns
        -------
        float
        """
        return self._lease_seconds

    def register(self, owner: str, key: str, slot: int) -> HeldLease:
        """
        Start renewing a lease. Starts the thread on the first lease.

        Parameters
        ----------
        owner: str
            Owner token of the lease
        key: str
            Lease key
        slot: int
            Lease slot

        Returns
        -------
        HeldLease
            Handle whose `lost` event is set when the lease can no longer be renewed
        """
        held = HeldLease(key, slot)
        with self._mutex:
            self._held[owner] = held
            self._last_success = time.monotonic() if len(self._held) == 1 else self._last_success
            if self._thread is None or not self._thread.is_alive():
                self._stop.clear()
                self._thread = threading.Thread(
                    target=self._run, name="lease-heartbeat", daemon=True
                )
                self._thread.start()
                atexit.register(self.stop)
        return held

    def unregister(self, owner: str) -> None:
        """
        Stop renewing a lease

        Parameters
        ----------
        owner: str
            Owner token of the lease
        """
        with self._mutex:
            self._held.pop(owner, None)

    def stop(self) -> None:
        """
        Stop the thread and close its connection
        """
        self._stop.set()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=2)
        self._close()

    def _close(self) -> None:
        conn, self._conn = self._conn, None
        if conn is not None:
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass

    def _run(self) -> None:
        while not self._stop.wait(self._interval_seconds):
            self.renew_once()

    def renew_once(self) -> None:
        """
        Renew all registered leases once, marking the ones that were lost
        """
        with self._mutex:
            owners = list(self._held)
        if not owners:
            return
        try:
            if self._conn is None:
                self._conn = self._connect_with_backoff()
            result = self._conn.execute(
                self._database.statements.renew_many,
                {"lease": float(self._lease_seconds), "owners": owners},
            )
            renewed = {row[0] for row in result}
            self.renewal_statements += 1
            self._last_success = time.monotonic()
        except Exception as exc:  # noqa: BLE001
            self._close()
            if time.monotonic() - self._last_success > self._lease_seconds:
                logger.warning("Lease renewal keeps failing, leases are lost: %s", exc)
                self._mark_lost(owners)
            else:
                logger.warning("Lease renewal failed, will retry: %s", exc)
            return
        self._mark_lost([owner for owner in owners if owner not in renewed])

    def _connect_with_backoff(self) -> Connection:
        error: Optional[Exception] = None
        for delay in (0, *RECONNECT_BACKOFF_SECONDS):
            if delay and self._stop.wait(delay):
                break
            try:
                return self._database.open_dedicated_connection()
            except Exception as exc:  # noqa: BLE001
                error = exc
        raise error or RuntimeError("heartbeat stopped")

    def _mark_lost(self, owners: list[str]) -> None:
        for owner in owners:
            with self._mutex:
                held = self._held.pop(owner, None)
            if held is not None:
                held.lost.set()
                logger.warning(
                    "Lease %s slot %s was lost (expired or taken over); the holder keeps running",
                    held.key,
                    held.slot,
                )
