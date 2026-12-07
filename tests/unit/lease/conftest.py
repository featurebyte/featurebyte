"""
Fixtures for the lease tests: they run against a real Postgres (the `postgres` service of
docker/docker-compose.yml, started by `task test-setup`) and, for the semaphore, a real Redis.
"""

import os
import socket
import threading
import uuid
from typing import Iterator

import pytest
import redis as redis_lib
from sqlalchemy import create_engine, text

from featurebyte.utils.lease import LeaseDatabase, LeaseSettings

# Throwaway local container without a password (see docker/docker-compose.yml)
POSTGRES_URI = os.environ.get(
    "LEASE_TEST_POSTGRES_URI", "postgresql+psycopg://postgres@localhost:35432/postgres"
)
REDIS_URI = os.environ.get("LEASE_TEST_REDIS_URI", "redis://localhost:36379")


def _unavailable(message: str) -> None:
    """
    In CI a missing service is a failure, locally the tests are skipped
    """
    if os.environ.get("CI"):
        pytest.fail(message)
    pytest.skip(message)


@pytest.fixture(name="postgres_uri", scope="session")
def postgres_uri_fixture() -> str:
    """
    URI of the test Postgres, skips (fails in CI) when it is not reachable
    """
    engine = create_engine(POSTGRES_URI, connect_args={"connect_timeout": 3})
    try:
        with engine.connect() as conn:
            conn.execute(text("select 1"))
    except Exception as exc:  # noqa: BLE001
        _unavailable(f"Postgres is not reachable at {POSTGRES_URI}: {exc}")
    finally:
        engine.dispose()
    return POSTGRES_URI


@pytest.fixture(name="lease_schema", scope="session")
def lease_schema_fixture(postgres_uri: str) -> Iterator[str]:
    """
    A schema private to this test worker, dropped at the end
    """
    schema = f"lease_test_{uuid.uuid4().hex[:12]}"
    yield schema
    engine = create_engine(postgres_uri, isolation_level="AUTOCOMMIT")
    with engine.connect() as conn:
        conn.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
    engine.dispose()


@pytest.fixture(name="settings")
def settings_fixture(postgres_uri: str, lease_schema: str) -> LeaseSettings:
    """
    Lease settings for the test schema
    """
    return LeaseSettings(uri=postgres_uri, schema=lease_schema)


@pytest.fixture(name="database")
def database_fixture(settings: LeaseSettings) -> Iterator[LeaseDatabase]:
    """
    A lease database with an empty table
    """
    database = LeaseDatabase(settings)
    database.ensure_schema()
    with database.engine.connect() as conn:
        conn.execute(text(f"TRUNCATE {database.statements.table}"))
    yield database
    database.heartbeat.stop()
    database.engine.dispose()


@pytest.fixture(name="redis_client")
def redis_client_fixture() -> Iterator["redis_lib.Redis[bytes]"]:
    """
    A real Redis client (the autouse mock only patches featurebyte.worker.Redis)
    """
    client = redis_lib.Redis.from_url(REDIS_URI)
    try:
        client.ping()
    except Exception as exc:  # noqa: BLE001
        _unavailable(f"Redis is not reachable at {REDIS_URI}: {exc}")
    yield client
    client.close()


class TcpProxy:
    """
    A TCP forwarder that can be cut, to simulate Postgres going away mid-test
    """

    def __init__(self, target_host: str, target_port: int):
        self._target = (target_host, target_port)
        self._server = socket.socket()
        self._server.bind(("127.0.0.1", 0))
        self._server.listen()
        self.port = self._server.getsockname()[1]
        self._sockets: list[socket.socket] = []
        self._closed = False
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while not self._closed:
            try:
                client, _ = self._server.accept()
                upstream = socket.create_connection(self._target)
            except OSError:
                return
            self._sockets += [client, upstream]
            for src, dst in ((client, upstream), (upstream, client)):
                threading.Thread(target=self._pipe, args=(src, dst), daemon=True).start()

    @staticmethod
    def _pipe(src: socket.socket, dst: socket.socket) -> None:
        try:
            while data := src.recv(65536):
                dst.sendall(data)
        except OSError:
            pass
        finally:
            for sock in (src, dst):
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def cut(self) -> None:
        """
        Stop accepting and drop every open connection
        """
        self._closed = True
        self._server.close()
        for sock in self._sockets:
            try:
                sock.shutdown(socket.SHUT_RDWR)
                sock.close()
            except OSError:
                pass


@pytest.fixture(name="tcp_proxy_factory")
def tcp_proxy_factory_fixture():
    """
    Factory of TCP proxies, all cut at teardown
    """
    proxies = []

    def _make(host: str, port: int) -> TcpProxy:
        proxy = TcpProxy(host, port)
        proxies.append(proxy)
        return proxy

    yield _make
    for proxy in proxies:
        proxy.cut()
