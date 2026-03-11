"""
Integration tests for prefect-pgmanager.

Requires Docker (used via testcontainers).
Run with: pytest tests/test_integration.py -v

These tests spin up a real PostgreSQL container and exercise the full
provision → migrate → query lifecycle.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from sqlalchemy import text

# testcontainers is an optional dev dependency
pytest.importorskip("testcontainers")

from testcontainers.postgres import PostgresContainer  # type: ignore

from prefect_pgmanager import AdminCredentials, WorkflowDBManager

# Path to a minimal Alembic migrations dir shipped alongside this test
MIGRATIONS_DIR = Path(__file__).parent / "migrations_fixture"


@pytest.fixture(scope="session")
def pg_container():
    with PostgresContainer("postgres:16") as pg:
        yield pg


@pytest.fixture
def admin_dsn(pg_container):
    return pg_container.get_connection_url().replace("postgresql+psycopg2://", "postgresql://")


@pytest.fixture
def manager(pg_container, admin_dsn, tmp_path):
    # Build a minimal migrations dir with one revision
    _build_fixture_migrations(tmp_path)

    host = pg_container.get_container_host_ip()
    port = int(pg_container.get_exposed_port(5432))

    return WorkflowDBManager(
        admin_credentials=AdminCredentials(dsn=admin_dsn),
        db_host=host,
        db_port=port,
        db_user=pg_container.username,
        db_password=pg_container.password,
        migrations_dir=tmp_path,
    )


def _build_fixture_migrations(path: Path):
    """Create a minimal Alembic environment for integration tests."""
    versions = path / "versions"
    versions.mkdir(parents=True, exist_ok=True)

    env_py = path / "env.py"
    env_py.write_text(
        """
from alembic import context
from sqlalchemy import engine_from_config, pool

config = context.config

def run_migrations_online():
    connectable = engine_from_config(
        config.get_section(config.config_ini_section),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    with connectable.connect() as connection:
        context.configure(connection=connection, target_metadata=None)
        with context.begin_transaction():
            context.run_migrations()

run_migrations_online()
"""
    )

    script_mako = path / "script.py.mako"
    script_mako.write_text(
        """\"\"\"${message}

Revision ID: ${up_revision}
Revises: ${down_revision | comma,n}
\"\"\"
from alembic import op
import sqlalchemy as sa

revision = ${repr(up_revision)}
down_revision = ${repr(down_revision)}
branch_labels = ${repr(branch_labels)}
depends_on = ${repr(depends_on)}

def upgrade():
    ${upgrades if upgrades else "pass"}

def downgrade():
    ${downgrades if downgrades else "pass"}
"""
    )

    # One concrete migration: create an "events" table
    rev = versions / "0001_create_events.py"
    rev.write_text(
        """
from alembic import op
import sqlalchemy as sa

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

def upgrade():
    op.create_table(
        "events",
        sa.Column("id", sa.Integer, primary_key=True),
        sa.Column("name", sa.String(255), nullable=False),
    )

def downgrade():
    op.drop_table("events")
"""
    )

    ini = path / "alembic.ini"
    ini.write_text(
        f"""
[alembic]
script_location = {path}
sqlalchemy.url = placeholder
"""
    )


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_database_created(manager):
    async with manager.acquire(workflow_name="integration_test") as db:
        assert db.db_name == "integration_test"
        async with db.engine.connect() as conn:
            result = await conn.execute(text("SELECT current_database()"))
            assert result.scalar() == "integration_test"


@pytest.mark.asyncio
async def test_migrations_applied(manager):
    async with manager.acquire(workflow_name="migration_test") as db:
        async with db.engine.connect() as conn:
            # The "events" table should exist after migrations
            result = await conn.execute(text("SELECT to_regclass('public.events')"))
            assert result.scalar() is not None


@pytest.mark.asyncio
async def test_idempotent_second_acquire(manager):
    """Calling acquire() twice on the same workflow name must not error."""
    for _ in range(2):
        async with manager.acquire(workflow_name="idempotent_test") as db:
            async with db.engine.connect() as conn:
                await conn.execute(text("SELECT 1"))


@pytest.mark.asyncio
async def test_session_factory(manager):
    async with manager.acquire(workflow_name="session_test") as db:
        async with db.session_factory() as session:
            result = await session.execute(text("SELECT 1"))
            assert result.scalar() == 1


@pytest.mark.asyncio
async def test_two_workflows_isolated(manager):
    """Different workflow names must produce different databases."""
    async with manager.acquire(workflow_name="workflow_a") as db_a:
        async with manager.acquire(workflow_name="workflow_b") as db_b:
            assert db_a.db_name != db_b.db_name
