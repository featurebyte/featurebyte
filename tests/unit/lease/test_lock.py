"""
Contract tests of PostgresLock against a real Postgres
"""

import signal
import threading
import time

import pytest
from redis.exceptions import LockError, LockNotOwnedError
from sqlalchemy.exc import DBAPIError

from featurebyte.utils.lease import LeaseDatabase, LeaseSettings, PostgresLock
from tests.unit.lease.conftest import REDIS_URI
from tests.unit.lease.helpers import spawn, wait_ready


def test_mutual_exclusion__threads(database):
    """20 threads contend for one lock, the unprotected counter never races"""
    counter = {"value": 0}

    def work():
        lock = PostgresLock(database, "threads", timeout=30)
        for _ in range(3):
            with lock:
                value = counter["value"]
                time.sleep(0.002)
                counter["value"] = value + 1

    threads = [threading.Thread(target=work) for _ in range(20)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert counter["value"] == 60


def test_mutual_exclusion__processes(database, settings, tmp_path):
    """4 processes contend for one lock, the file counter never races"""
    path = tmp_path / "counter"
    path.write_text("0")
    procs = [
        spawn(settings, REDIS_URI, mode="counter", name="procs", iterations=10, path=str(path))
        for _ in range(4)
    ]
    for proc in procs:
        _, err = proc.communicate(timeout=120)
        assert proc.returncode == 0, err
    assert int(path.read_text()) == 40


def test_expiry__killed_holder(database, settings):
    """A lock with timeout=2 held by a process that is SIGKILLed becomes acquirable after expiry"""
    proc = spawn(settings, REDIS_URI, mode="hold_lock", name="killed", timeout=2)
    wait_ready(proc)
    lock = PostgresLock(database, "killed", timeout=30)
    assert lock.acquire(blocking=False) is False
    proc.send_signal(signal.SIGKILL)
    proc.wait()
    start = time.monotonic()
    assert lock.acquire(blocking_timeout=10)
    assert time.monotonic() - start < 5


def test_fixed_expiry__live_holder_is_not_renewed(database, settings):
    """Parity (D7): a live holder loses a timeout=5 lock at about 5 s, there is no renewal"""
    proc = spawn(settings, REDIS_URI, mode="hold_lock", name="fixed", timeout=5)
    try:
        wait_ready(proc)
        start = time.monotonic()
        lock = PostgresLock(database, "fixed", timeout=30)
        assert lock.acquire(blocking_timeout=15)
        elapsed = time.monotonic() - start
        assert 3.5 <= elapsed <= 7.5, elapsed
    finally:
        proc.kill()
        proc.communicate()


def test_no_expiry__never_taken_over_while_held(database, settings):
    """A timeout=None lock is never taken over while held"""
    proc = spawn(settings, REDIS_URI, mode="hold_lock", name="forever", timeout=None)
    try:
        wait_ready(proc)
        lock = PostgresLock(database, "forever", timeout=30)
        assert lock.acquire(blocking_timeout=7) is False
        assert lock.locked()
    finally:
        proc.kill()
        proc.communicate()


def test_owner_safety__late_release_does_not_delete_new_holder(database):
    """A late release() from an expired holder raises and leaves the new holder's row alone"""
    first = PostgresLock(database, "owner", timeout=1)
    assert first.acquire()
    time.sleep(1.5)
    second = PostgresLock(database, "owner", timeout=30)
    assert second.acquire(blocking=False)
    assert first.owned() is False
    with pytest.raises(LockNotOwnedError) as exc:
        first.release()
    assert "Cannot release a lock that's no longer owned" in str(exc.value)
    assert second.owned()
    second.release()


def test_owner_safety__release_after_expiry_without_new_holder_raises(database):
    """Like Redis, releasing an expired lock raises even when nobody else took it over"""
    lock = PostgresLock(database, "expired-alone", timeout=1)
    assert lock.acquire()
    time.sleep(1.5)
    with pytest.raises(LockNotOwnedError):
        lock.release()
    # the stale row is gone, so the name is free again
    again = PostgresLock(database, "expired-alone", timeout=30)
    assert again.acquire(blocking=False)
    again.release()


def test_parity__non_blocking_and_blocking_timeout(database):
    """blocking=False and blocking_timeout return False when busy, `with` raises LockError"""
    holder = PostgresLock(database, "parity", timeout=30)
    assert holder.acquire()
    other = PostgresLock(database, "parity", timeout=30)
    assert other.acquire(blocking=False) is False
    start = time.monotonic()
    assert other.acquire(blocking_timeout=1) is False
    assert 0.9 <= time.monotonic() - start < 3
    with pytest.raises(LockError):
        with PostgresLock(database, "parity", timeout=30, blocking_timeout=0.5):
            pass  # pragma: no cover
    holder.release()
    assert other.acquire(blocking=False)
    other.release()


def test_not_reentrant__same_object_and_same_thread(database):
    """A second acquire of the same name in the same thread is blocked"""
    lock = PostgresLock(database, "reentrant", timeout=30)
    assert lock.acquire()
    assert lock.acquire(blocking=False) is False
    assert PostgresLock(database, "reentrant", timeout=30).acquire(blocking=False) is False
    # the failed acquire did not take the lock over: it is still ours
    assert lock.owned()
    lock.release()


def test_release_and_unsupported_calls(database):
    """release() of an unlocked lock raises, extend and reacquire are not supported"""
    lock = PostgresLock(database, "misc", timeout=30)
    with pytest.raises(LockError):
        lock.release()
    with pytest.raises(NotImplementedError):
        lock.extend(10)
    with pytest.raises(NotImplementedError):
        lock.reacquire()


def test_failure__database_stopped(settings, tcp_proxy_factory):
    """With Postgres gone, acquire raises (fail closed) and owned() returns False"""
    proxy = tcp_proxy_factory("localhost", 35432)
    uri = settings.uri.replace("localhost:35432", f"localhost:{proxy.port}")
    database = LeaseDatabase(LeaseSettings(uri=uri, schema=settings.schema))
    lock = PostgresLock(database, "failure", timeout=30)
    assert lock.acquire(blocking=False)
    proxy.cut()
    assert lock.owned() is False
    with pytest.raises(DBAPIError):
        PostgresLock(database, "failure-other", timeout=30).acquire(blocking=False)
    # release does not raise on a database error, it logs and leaves the row to expire
    lock.release()
    database.engine.dispose()


def test_clock__pod_clock_does_not_change_expiry(database, monkeypatch):
    """Expiry uses the database clock: skewing the pod clock changes nothing"""
    lock = PostgresLock(database, "clock", timeout=60)
    assert lock.acquire()
    real_time = time.time
    monkeypatch.setattr(time, "time", lambda: real_time() + 86400 * 365)
    other = PostgresLock(database, "clock", timeout=60)
    assert other.acquire(blocking=False) is False
    assert lock.owned()
    lock.release()
