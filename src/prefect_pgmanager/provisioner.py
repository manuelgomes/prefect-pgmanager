"""
Provisioner: creates a per-workflow database if it does not already exist.

Uses the admin DSN to connect to the *postgres* maintenance database and
issues CREATE DATABASE … IF NOT EXISTS (via autocommit, since DDL cannot
run inside a transaction in PostgreSQL).
"""

from __future__ import annotations

import logging
import re

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

logger = logging.getLogger(__name__)

# Safe DB name: only lowercase letters, digits, underscores, max 63 chars
_SAFE_NAME_RE = re.compile(r"^[a-z][a-z0-9_]{0,62}$")


def _to_db_name(workflow_name: str) -> str:
    """
    Derive a safe, deterministic PostgreSQL database name from a workflow name.

    Rules applied:
    - Lowercased
    - Non-alphanumeric characters replaced with underscores
    - Leading digits prefixed with ``wf_``
    - Truncated to 63 characters (PostgreSQL identifier limit)
    """
    name = workflow_name.lower()
    name = re.sub(r"[^a-z0-9]", "_", name)
    name = re.sub(r"_+", "_", name).strip("_")
    if name and name[0].isdigit():
        name = "wf_" + name
    if not name:
        raise ValueError(f"Cannot derive a valid DB name from workflow name: {workflow_name!r}")
    return name[:63]


def _make_async_admin_dsn(dsn: str) -> str:
    """
    Ensure the admin DSN uses an async driver (asyncpg).

    Replaces ``postgresql://`` or ``postgresql+psycopg2://`` with
    ``postgresql+asyncpg://``.
    """
    dsn = re.sub(
        r"^postgresql(\+[^:]+)?://",
        "postgresql+asyncpg://",
        dsn,
    )
    # Always connect to the maintenance db for CREATE DATABASE
    # Strip any path component and replace with /postgres
    dsn = re.sub(r"/[^/?]*(\?|$)", r"/postgres\1", dsn)
    return dsn


class Provisioner:
    """Creates the workflow database if it does not yet exist."""

    def __init__(self, admin_dsn: str, db_prefix: str | None = None):
        self._admin_dsn = _make_async_admin_dsn(admin_dsn)
        self._db_prefix = db_prefix or ""

    def db_name_for(self, workflow_name: str) -> str:
        raw = _to_db_name(workflow_name)
        if self._db_prefix:
            prefix = _to_db_name(self._db_prefix)
            raw = f"{prefix}_{raw}"
        return raw[:63]

    async def ensure_database(self, db_name: str) -> None:
        """
        Create *db_name* if it does not already exist.

        Uses autocommit because CREATE DATABASE cannot run in a transaction.
        """
        if not _SAFE_NAME_RE.match(db_name):
            raise ValueError(
                f"Derived database name {db_name!r} is not a safe PostgreSQL identifier. "
                "Override workflow_name or db_prefix to produce a valid name."
            )

        engine = create_async_engine(self._admin_dsn, isolation_level="AUTOCOMMIT")
        try:
            async with engine.connect() as conn:
                result = await conn.execute(
                    text("SELECT 1 FROM pg_database WHERE datname = :name"),
                    {"name": db_name},
                )
                exists = result.scalar() is not None

                if not exists:
                    logger.info("Creating database %r", db_name)
                    # Identifier quoting — db_name is already validated above
                    await conn.execute(text(f'CREATE DATABASE "{db_name}"'))
                else:
                    logger.debug("Database %r already exists, skipping CREATE", db_name)
        finally:
            await engine.dispose()
