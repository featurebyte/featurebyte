"""
SQL statements of the lease table. Every name is schema-qualified, values are bind parameters.
"""

from __future__ import annotations

from sqlalchemy import TextClause, text

from featurebyte.utils.lease.config import validate_identifier

TABLE_NAME = "lock_leases"


class Statements:
    """
    The statements used by locks, semaphores and the heartbeat, for one schema
    """

    def __init__(self, schema: str):
        self.schema = validate_identifier(schema)
        table = f"{self.schema}.{TABLE_NAME}"
        self.table = table

        # Slot acquisition. A returned row means the slot is ours, no row means it is busy.
        self.acquire: TextClause = text(
            f"""
            INSERT INTO {table} AS l (key, slot, owner, expires_at)
            VALUES (:key, :slot, :owner, clock_timestamp() + make_interval(secs => :lease))
            ON CONFLICT (key, slot) DO UPDATE
              SET owner = EXCLUDED.owner, expires_at = EXCLUDED.expires_at
              WHERE l.expires_at < clock_timestamp() OR l.owner = EXCLUDED.owner
            RETURNING slot
            """
        )
        self.acquire_no_expiry: TextClause = text(
            f"""
            INSERT INTO {table} AS l (key, slot, owner, expires_at)
            VALUES (:key, :slot, :owner, 'infinity')
            ON CONFLICT (key, slot) DO UPDATE
              SET owner = EXCLUDED.owner, expires_at = EXCLUDED.expires_at
              WHERE l.expires_at < clock_timestamp() OR l.owner = EXCLUDED.owner
            RETURNING slot
            """
        )
        self.release: TextClause = text(
            f"""
            DELETE FROM {table}
            WHERE key = :key AND slot = :slot AND owner = :owner
            RETURNING expires_at > clock_timestamp() AS live
            """
        )
        self.owned: TextClause = text(
            f"""
            SELECT 1 FROM {table}
            WHERE key = :key AND slot = :slot AND owner = :owner AND expires_at > clock_timestamp()
            """
        )
        self.locked: TextClause = text(
            f"""
            SELECT 1 FROM {table}
            WHERE key = :key AND slot = :slot AND expires_at > clock_timestamp()
            """
        )
        # Renew every lease of this process in one statement, returns the owners still held
        self.renew_many: TextClause = text(
            f"""
            UPDATE {table}
            SET expires_at = clock_timestamp() + make_interval(secs => :lease)
            WHERE owner = ANY(:owners)
            RETURNING owner
            """
        )
        self.sweep: TextClause = text(
            f"DELETE FROM {table} WHERE expires_at < clock_timestamp() - interval '1 day'"
        )

        # Bootstrap
        self.schema_exists: TextClause = text(
            "SELECT 1 FROM information_schema.schemata WHERE schema_name = :schema"
        )
        self.table_exists: TextClause = text("SELECT to_regclass(:table_name) IS NOT NULL")
        self.bootstrap_lock: TextClause = text("SELECT pg_advisory_xact_lock(hashtext(:name))")
        self.create_schema: str = f"CREATE SCHEMA IF NOT EXISTS {self.schema}"
        self.create_table: str = f"""
            CREATE TABLE IF NOT EXISTS {table} (
              key        text        NOT NULL,
              slot       integer     NOT NULL,
              owner      text        NOT NULL,
              expires_at timestamptz NOT NULL,
              PRIMARY KEY (key, slot)
            )
            """
        self.create_index: str = (
            f"CREATE INDEX IF NOT EXISTS lock_leases_expires_at_idx ON {table} (expires_at)"
        )
