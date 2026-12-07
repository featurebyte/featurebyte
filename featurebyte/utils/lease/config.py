"""
Settings for the Postgres lease provider, read from the environment
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from typing import Mapping, Optional

_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")

DEFAULT_SCHEMA = "featurebyte"

LOCK_BACKEND_REDIS = "redis"
LOCK_BACKEND_POSTGRES = "postgres"


def get_lock_backend(environ: Optional[Mapping[str, str]] = None) -> str:
    """
    Get the backend of locks and the concurrency semaphore from LOCK_BACKEND (redis or postgres).

    The default is redis. Every process must use the same backend: a Redis lock and a Postgres lock
    with the same name do not exclude each other, and the API pods take locks too, not only the
    workers. Changing LOCK_BACKEND in either direction, rollback included, is a cutover: stop or
    drain all workers, then restart the API and worker pods together with the new value. A rolling
    update that leaves both values running at once is not allowed.

    Parameters
    ----------
    environ: Optional[Mapping[str, str]]
        Environment to read, defaults to os.environ

    Returns
    -------
    str
        "redis" or "postgres"

    Raises
    ------
    ValueError
        If LOCK_BACKEND has another value
    """
    env = os.environ if environ is None else environ
    backend = env.get("LOCK_BACKEND", LOCK_BACKEND_REDIS).strip().lower() or LOCK_BACKEND_REDIS
    if backend not in {LOCK_BACKEND_REDIS, LOCK_BACKEND_POSTGRES}:
        raise ValueError(f"LOCK_BACKEND must be 'redis' or 'postgres', got {backend!r}")
    return backend


def validate_identifier(value: str) -> str:
    """
    Validate that a value is safe to use as an unquoted SQL identifier

    Parameters
    ----------
    value: str
        Candidate identifier (for example a schema name)

    Returns
    -------
    str
        The same value

    Raises
    ------
    ValueError
        If the value is not a plain identifier
    """
    if not _IDENTIFIER_PATTERN.match(value):
        raise ValueError(f"Invalid SQL identifier: {value!r}")
    return value


@dataclass(frozen=True)
class LeaseSettings:
    """
    Connection settings for the Postgres lease provider

    Secrets (the password in the URI, the TLS key path) are read from the environment only. There
    is no default URI and no default password.
    """

    uri: str
    schema: str = DEFAULT_SCHEMA
    ssl_ca: Optional[str] = None
    ssl_cert: Optional[str] = None
    ssl_key: Optional[str] = None
    pool_size: int = 5
    max_overflow: int = 10
    pool_recycle: int = 1200

    def __post_init__(self) -> None:
        validate_identifier(self.schema)

    @classmethod
    def from_env(cls, environ: Optional[Mapping[str, str]] = None) -> LeaseSettings:
        """
        Build settings from environment variables

        Reads LOCK_POSTGRES_URI (a SQLAlchemy URL such as postgresql+psycopg://user@host:5432/db),
        LOCK_POSTGRES_SCHEMA, LOCK_POSTGRES_SSL_CA, LOCK_POSTGRES_SSL_CERT and
        LOCK_POSTGRES_SSL_KEY.

        Parameters
        ----------
        environ: Optional[Mapping[str, str]]
            Environment to read, defaults to os.environ

        Returns
        -------
        LeaseSettings

        Raises
        ------
        ValueError
            If LOCK_POSTGRES_URI is not set
        """
        env = os.environ if environ is None else environ
        uri = env.get("LOCK_POSTGRES_URI")
        if not uri:
            raise ValueError("LOCK_POSTGRES_URI must be set to use the Postgres lock backend")
        return cls(
            uri=uri,
            schema=env.get("LOCK_POSTGRES_SCHEMA", DEFAULT_SCHEMA),
            ssl_ca=env.get("LOCK_POSTGRES_SSL_CA") or None,
            ssl_cert=env.get("LOCK_POSTGRES_SSL_CERT") or None,
            ssl_key=env.get("LOCK_POSTGRES_SSL_KEY") or None,
        )
