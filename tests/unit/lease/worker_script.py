"""
Child process used by the lease tests (run as a script, never collected as a test)
"""

import asyncio
import json
import os
import sys
import time

from featurebyte.utils.lease import LeaseDatabase, LeaseSettings, PostgresLock
from tests.unit.lease.impls import context_from_env, make_semaphore


def _database() -> LeaseDatabase:
    return LeaseDatabase(
        LeaseSettings(
            uri=os.environ["LEASE_TEST_POSTGRES_URI"], schema=os.environ["LEASE_TEST_SCHEMA"]
        )
    )


def main() -> None:
    """
    Entry point: argv[1] is a JSON object with the mode and its arguments
    """
    args = json.loads(sys.argv[1])
    mode = args["mode"]
    if mode == "counter":
        lock = PostgresLock(_database(), args["name"], timeout=30)
        for _ in range(args["iterations"]):
            with lock:
                with open(args["path"]) as file:
                    value = int(file.read() or 0)
                time.sleep(0.002)
                with open(args["path"], "w") as file:
                    file.write(str(value + 1))
    elif mode == "hold_lock":
        lock = PostgresLock(_database(), args["name"], timeout=args["timeout"])
        assert lock.acquire(blocking=False)
        print("ready", flush=True)
        time.sleep(600)
    elif mode == "hold_semaphore":

        async def hold() -> None:
            context = context_from_env(args["impl"])
            async with make_semaphore(args["impl"], context, args["key"], args["limit"], 30):
                print("ready", flush=True)
                await asyncio.sleep(600)

        asyncio.run(hold())


if __name__ == "__main__":
    main()
