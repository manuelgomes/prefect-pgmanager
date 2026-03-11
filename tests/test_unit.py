"""
Tests for prefect-pgmanager.

Fast unit tests (no real Postgres needed) — integration tests that spin up
a real DB via testcontainers are in test_integration.py.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from prefect_pgmanager.config import AdminCredentials
from prefect_pgmanager.migrations import _make_sync_dsn
from prefect_pgmanager.provisioner import (
    Provisioner,
    _make_async_admin_dsn,
    _to_db_name,
)

# ---------------------------------------------------------------------------
# _to_db_name
# ---------------------------------------------------------------------------


class TestToDbName:
    def test_simple(self):
        assert _to_db_name("my_workflow") == "my_workflow"

    def test_spaces_become_underscores(self):
        assert _to_db_name("My Workflow") == "my_workflow"

    def test_hyphens_become_underscores(self):
        assert _to_db_name("my-workflow") == "my_workflow"

    def test_uppercase_lowercased(self):
        assert _to_db_name("MyFlow") == "myflow"

    def test_leading_digit_prefixed(self):
        assert _to_db_name("1flow").startswith("wf_")

    def test_truncates_at_63(self):
        long = "a" * 100
        assert len(_to_db_name(long)) <= 63

    def test_collapses_repeated_underscores(self):
        assert "__" not in _to_db_name("my--workflow")

    def test_special_chars(self):
        name = _to_db_name("flow: ingest & transform")
        assert all(c.isalnum() or c == "_" for c in name)

    def test_empty_raises(self):
        with pytest.raises(ValueError):
            _to_db_name("!@#$%")


# ---------------------------------------------------------------------------
# DSN rewriting
# ---------------------------------------------------------------------------


class TestDsnRewriting:
    def test_async_dsn_replaces_scheme(self):
        dsn = _make_async_admin_dsn("postgresql://admin:pw@host/mydb")
        assert dsn.startswith("postgresql+asyncpg://")

    def test_async_dsn_forces_postgres_db(self):
        dsn = _make_async_admin_dsn("postgresql://admin:pw@host/mydb")
        assert dsn.endswith("/postgres")

    def test_psycopg2_scheme_replaced(self):
        dsn = _make_async_admin_dsn("postgresql+psycopg2://admin:pw@host/mydb")
        assert dsn.startswith("postgresql+asyncpg://")

    def test_sync_dsn_replaces_asyncpg(self):
        dsn = _make_sync_dsn("postgresql+asyncpg://user:pw@host/db")
        assert dsn.startswith("postgresql+psycopg2://")

    def test_sync_dsn_plain_scheme(self):
        dsn = _make_sync_dsn("postgresql://user:pw@host/db")
        assert dsn.startswith("postgresql+psycopg2://")


# ---------------------------------------------------------------------------
# Provisioner.db_name_for
# ---------------------------------------------------------------------------


class TestProvisioner:
    def test_db_name_no_prefix(self):
        p = Provisioner("postgresql://admin:pw@localhost/postgres")
        assert p.db_name_for("my_flow") == "my_flow"

    def test_db_name_with_prefix(self):
        p = Provisioner("postgresql://admin:pw@localhost/postgres", db_prefix="prod")
        assert p.db_name_for("my_flow") == "prod_my_flow"

    def test_db_name_truncated_with_prefix(self):
        p = Provisioner("postgresql://admin:pw@localhost/postgres", db_prefix="prod")
        name = p.db_name_for("a" * 60)
        assert len(name) <= 63


# ---------------------------------------------------------------------------
# AdminCredentials resolution
# ---------------------------------------------------------------------------


class TestAdminCredentials:
    @pytest.mark.asyncio
    async def test_explicit_dsn_wins(self):
        creds = AdminCredentials(dsn="postgresql://admin:pw@host/postgres")
        assert await creds.resolve() == "postgresql://admin:pw@host/postgres"

    @pytest.mark.asyncio
    async def test_env_var_fallback(self, monkeypatch):
        monkeypatch.setenv("PG_ADMIN_DSN", "postgresql://env:pw@host/postgres")
        creds = AdminCredentials()
        assert await creds.resolve() == "postgresql://env:pw@host/postgres"

    @pytest.mark.asyncio
    async def test_custom_env_var(self, monkeypatch):
        monkeypatch.setenv("MY_ADMIN_DSN", "postgresql://custom:pw@host/postgres")
        creds = AdminCredentials(env_var="MY_ADMIN_DSN")
        assert await creds.resolve() == "postgresql://custom:pw@host/postgres"

    @pytest.mark.asyncio
    async def test_raises_when_nothing_set(self, monkeypatch):
        monkeypatch.delenv("PG_ADMIN_DSN", raising=False)
        creds = AdminCredentials()
        with pytest.raises(RuntimeError, match="Cannot resolve admin DSN"):
            await creds.resolve()

    @pytest.mark.asyncio
    async def test_explicit_dsn_beats_env(self, monkeypatch):
        monkeypatch.setenv("PG_ADMIN_DSN", "postgresql://env:pw@host/postgres")
        creds = AdminCredentials(dsn="postgresql://explicit:pw@host/postgres")
        assert (await creds.resolve()).startswith("postgresql://explicit")


# ---------------------------------------------------------------------------
# WorkflowDBManager (mocked DB)
# ---------------------------------------------------------------------------


class TestWorkflowDBManager:
    @pytest.mark.asyncio
    async def test_acquire_calls_provision_and_migrate(self):
        """acquire() should provision the DB and run migrations."""
        from prefect_pgmanager.config import AdminCredentials
        from prefect_pgmanager.manager import WorkflowDBManager

        manager = WorkflowDBManager(
            admin_credentials=AdminCredentials(dsn="postgresql://admin:pw@localhost/postgres"),
            db_host="localhost",
            db_user="wf",
            db_password="pw",
            migrations_dir=None,  # skip migrations in this unit test
        )

        mock_engine = AsyncMock()
        mock_engine.dispose = AsyncMock()

        with (
            patch("prefect_pgmanager.manager.Provisioner") as MockProvisioner,
            patch(
                "prefect_pgmanager.manager.create_async_engine",
                return_value=mock_engine,
            ),
            patch("prefect_pgmanager.manager.async_sessionmaker"),
        ):
            mock_prov = MagicMock()
            mock_prov.db_name_for.return_value = "my_flow"
            mock_prov.ensure_database = AsyncMock()
            MockProvisioner.return_value = mock_prov

            async with manager.acquire(workflow_name="my_flow") as db:
                assert db.db_name == "my_flow"
                mock_prov.ensure_database.assert_awaited_once_with("my_flow")

            mock_engine.dispose.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_acquire_raises_without_workflow_name(self):
        from prefect_pgmanager.manager import WorkflowDBManager

        manager = WorkflowDBManager(
            admin_credentials=AdminCredentials(dsn="postgresql://a:b@host/postgres"),
            db_host="localhost",
            db_user="u",
            db_password="p",
        )

        with patch(
            "prefect_pgmanager.manager.WorkflowDBManager._get_prefect_flow_name",
            return_value=None,
        ):
            with pytest.raises(RuntimeError, match="Cannot determine workflow name"):
                async with manager.acquire():
                    pass


# ---------------------------------------------------------------------------
# workflow_db context accessor
# ---------------------------------------------------------------------------


class TestWorkflowDbAccessor:
    def test_get_raises_outside_context(self):
        from prefect_pgmanager.context import workflow_db

        with pytest.raises(RuntimeError, match="workflow_db.get()"):
            workflow_db.get()

    def test_get_or_none_returns_none_outside_context(self):
        from prefect_pgmanager.context import workflow_db

        assert workflow_db.get_or_none() is None

    def test_set_and_get(self):
        from prefect_pgmanager.context import workflow_db

        fake_db = MagicMock()
        with workflow_db.set(fake_db):
            assert workflow_db.get() is fake_db

    def test_context_restored_after_exit(self):
        from prefect_pgmanager.context import workflow_db

        fake_db = MagicMock()
        with workflow_db.set(fake_db):
            pass
        assert workflow_db.get_or_none() is None
