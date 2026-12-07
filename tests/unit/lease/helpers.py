"""
Helpers to run child processes in the lease tests
"""

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

from featurebyte.utils.lease import LeaseSettings

REPO_ROOT = Path(__file__).resolve().parents[3]
SCRIPT = Path(__file__).with_name("worker_script.py")


def spawn(settings: LeaseSettings, redis_uri: str, **args: Any) -> subprocess.Popen[str]:
    """
    Start a child process that runs worker_script.py with the given arguments
    """
    env = {
        **os.environ,
        "PYTHONPATH": str(REPO_ROOT),
        "LEASE_TEST_POSTGRES_URI": settings.uri,
        "LEASE_TEST_SCHEMA": settings.schema,
        "LEASE_TEST_REDIS_URI": redis_uri,
    }
    return subprocess.Popen(
        [sys.executable, str(SCRIPT), json.dumps(args)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
        cwd=REPO_ROOT,
    )


def wait_ready(proc: "subprocess.Popen[str]") -> None:
    """
    Wait for the child to print "ready", fail with its stderr if it exits first
    """
    assert proc.stdout is not None
    line = proc.stdout.readline()
    if line.strip() != "ready":
        proc.kill()
        _, err = proc.communicate()
        raise AssertionError(f"child did not become ready: {line!r} {err}")
