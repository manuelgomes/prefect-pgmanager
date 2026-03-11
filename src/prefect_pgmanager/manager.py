"""
WorkflowDBManager: the primary entry-point for prefect-pgmanager.

Typical usage inside a Prefect flow::

    from prefect_pgmanager import WorkflowDBManager, AdminCredentials
    from prefect import flow

    manager = WorkflowDBManager(
        admin_credentials=AdminCredentials(),          # reads PG_ADMIN_DSN
        migrations_dir="./migrations",
        db_host="localhost",
        db_port=5432,
        db_user="workflow_user",
        db_password="secret",
    )

    @flow
    async def my_flow():
        async with manager.acquire() as db:
            async with db.engine.begin() as conn:
                await conn.execute(text("INSERT INTO events ..."))
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    async_sessionmaker,
    create_async_engine,
)

from .config import AdminCredentials
from .migrations import MigrationRunner
from .provisioner import Provisioner

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# What the workflow receives
# ---------------------------------------------------------------------------


@dataclass
class WorkflowDB:
    """
    Handle returned to the workflow code after the database is ready.

    Attributes
    ----------
    db_name:
        The actual PostgreSQL database name (derived from workflow name).
    dsn:
        Async DSN (postgresql+asyncpg://...) for the workflow database.
    engine:
        A live ``AsyncEngine`` connected to the workflow database.
        Use ``engine.begin()`` for transactional work or
        ``engine.connect()`` for explicit connection management.
    session_factory:
        An ``async_sessionmaker`` bound to the engine.  Call it to get
        an ``AsyncSession``::

            async with db.session_factory() as session:
                result = await session.execute(select(MyModel))
    """

    db_name: str
    dsn: str
    engine: AsyncEngine
    session_factory: async_sessionmaker


# ---------------------------------------------------------------------------
# Manager
# ---------------------------------------------------------------------------


class WorkflowDBManager:
    """
    Manages per-workflow PostgreSQL databases in a Prefect environment.

    For each workflow name, this manager will:
    1. Resolve the admin DSN (from env var, Prefect Block, or explicit value).
    2. Create the workflow database if it does not exist (idempotent).
    3. Run Alembic migrations to ``head`` (idempotent).
    4. Return a :class:`WorkflowDB` with a ready-to-use ``AsyncEngine``.

    Parameters
    ----------
    admin_credentials:
        How to obtain the superuser/admin DSN.  See :class:`AdminCredentials`.
    migrations_dir:
        Path to the Alembic migrations directory (contains ``alembic.ini``
        and ``versions/``).  Pass ``None`` to skip migrations entirely.
    db_host:
        Hostname of the PostgreSQL server for the workflow database.
    db_port:
        Port of the PostgreSQL server.  Defaults to 5432.
    db_user:
        Username for the per-workflow database connection.
    db_password:
        Password for the per-workflow database connection.
    db_prefix:
        Optional prefix for all database names, e.g. ``"prod"`` →
        ``prod_my_workflow``.  Useful to namespace DBs per environment.
    workflow_name:
        Override the workflow name used to derive the database name.
        If ``None``, the name is read from the Prefect runtime context
        (``prefect.runtime.flow_run.flow_name``) at acquire-time.
    engine_kwargs:
        Extra keyword arguments forwarded to ``create_async_engine``.
    """

    def __init__(
        self,
        admin_credentials: AdminCredentials,
        *,
        db_host: str,
        db_user: str,
        db_password: str,
        migrations_dir: str | Path | None = None,
        db_port: int = 5432,
        db_prefix: str | None = None,
        workflow_name: str | None = None,
        engine_kwargs: dict | None = None,
    ):
        self._credentials = admin_credentials
        self._db_host = db_host
        self._db_port = db_port
        self._db_user = db_user
        self._db_password = db_password
        self._db_prefix = db_prefix
        self._workflow_name_override = workflow_name
        self._engine_kwargs = engine_kwargs or {}

        self._migration_runner: MigrationRunner | None = None
        if migrations_dir is not None:
            self._migration_runner = MigrationRunner(migrations_dir)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @asynccontextmanager
    async def acquire(
        self,
        workflow_name: str | None = None,
    ) -> AsyncIterator[WorkflowDB]:
        """
        Async context manager that provisions, migrates, and yields a
        :class:`WorkflowDB`.

        The engine is disposed when the context exits.

        Parameters
        ----------
        workflow_name:
            Override the workflow name for this call only.  Falls back to
            the constructor override, then to the Prefect runtime context.

        Example
        -------
        ::

            async with manager.acquire() as db:
                async with db.engine.begin() as conn:
                    await conn.execute(text("SELECT 1"))
        """
        name = workflow_name or self._workflow_name_override or self._get_prefect_flow_name()
        if not name:
            raise RuntimeError(
                "Cannot determine workflow name: not running inside a Prefect flow run "
                "and no workflow_name was provided."
            )

        admin_dsn = await self._credentials.resolve()
        provisioner = Provisioner(admin_dsn, db_prefix=self._db_prefix)
        db_name = provisioner.db_name_for(name)

        # 1. Ensure the database exists
        await provisioner.ensure_database(db_name)

        # 2. Build the workflow DSN
        dsn = self._build_workflow_dsn(db_name)

        # 3. Apply migrations (sync Alembic, run in thread executor)
        if self._migration_runner is not None:
            await asyncio.get_running_loop().run_in_executor(
                None, self._migration_runner.upgrade, dsn
            )

        # 4. Create engine and yield
        engine = create_async_engine(dsn, **self._engine_kwargs)
        session_factory = async_sessionmaker(engine, expire_on_commit=False)
        try:
            yield WorkflowDB(
                db_name=db_name,
                dsn=dsn,
                engine=engine,
                session_factory=session_factory,
            )
        finally:
            await engine.dispose()

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _build_workflow_dsn(self, db_name: str) -> str:
        return (
            f"postgresql+asyncpg://{self._db_user}:{self._db_password}"
            f"@{self._db_host}:{self._db_port}/{db_name}"
        )

    @staticmethod
    def _get_prefect_flow_name() -> str | None:
        """Read the current flow name from Prefect's runtime context."""
        try:
            from prefect.runtime import flow_run  # type: ignore

            return flow_run.flow_name or None
        except Exception:
            return None
