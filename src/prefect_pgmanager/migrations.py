"""
MigrationRunner: applies Alembic migrations to a workflow database.

Migrations are applied synchronously (Alembic's env.py is sync) but called
from async context via ``asyncio.get_event_loop().run_in_executor``.

Design constraints:
- The caller supplies a *migrations directory* — the folder that contains
  ``alembic.ini`` OR a bare ``versions/`` folder with an ``env.py``.
- The runner rewrites ``sqlalchemy.url`` at runtime so the same migration
  set can target any database.
- Migration application is idempotent: running on an already-migrated DB
  is a no-op thanks to Alembic's version tracking (``alembic_version`` table).
"""

from __future__ import annotations

import logging
import re
from pathlib import Path
from urllib.parse import urlparse, urlunparse

logger = logging.getLogger(__name__)


def _make_sync_dsn(dsn: str) -> str:
    """Convert async DSN (asyncpg) to a sync psycopg2 DSN for Alembic."""
    return re.sub(
        r"^postgresql(\+[^:]+)?://",
        "postgresql+psycopg2://",
        dsn,
    )


class MigrationRunner:
    """
    Applies Alembic migrations from *migrations_dir* to the target database.

    Parameters
    ----------
    migrations_dir:
        Path to the directory containing ``alembic.ini`` and ``versions/``.
        If ``alembic.ini`` is absent, the runner synthesises a minimal
        in-memory config pointing at ``versions/`` inside *migrations_dir*.
    """

    def __init__(self, migrations_dir: str | Path):
        self.migrations_dir = Path(migrations_dir).resolve()
        if not self.migrations_dir.is_dir():
            raise FileNotFoundError(
                f"migrations_dir does not exist or is not a directory: {self.migrations_dir}"
            )

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def upgrade(self, target_dsn: str, revision: str = "head") -> None:
        """
        Run ``alembic upgrade <revision>`` against *target_dsn*.

        This is a **synchronous** method — call it from a thread executor
        when inside an async context (the manager handles this).
        """
        cfg = self._build_config(target_dsn)
        from alembic import command  # type: ignore

        parsed = urlparse(target_dsn)
        safe_netloc = parsed.hostname
        if parsed.port:
            safe_netloc = f"{safe_netloc}:{parsed.port}"
        safe_dsn = urlunparse(parsed._replace(netloc=f"***:***@{safe_netloc}"))
        logger.info(
            "Applying Alembic migrations (revision=%r) to %s",
            revision,
            safe_dsn,
        )
        command.upgrade(cfg, revision)
        logger.info("Migrations complete")

    def current(self, target_dsn: str) -> str:
        """Return the current revision string for *target_dsn*."""
        from io import StringIO

        from alembic import command

        cfg = self._build_config(target_dsn)
        buf = StringIO()
        cfg.stdout = buf  # type: ignore[attr-defined]
        command.current(cfg)
        return buf.getvalue().strip()

    # ------------------------------------------------------------------
    # Config construction
    # ------------------------------------------------------------------

    def _build_config(self, target_dsn: str):
        """Return an Alembic Config object pointing at *target_dsn*."""
        from alembic.config import Config  # type: ignore

        ini_path = self.migrations_dir / "alembic.ini"

        if ini_path.exists():
            cfg = Config(str(ini_path))
        else:
            # Synthesise a minimal config — useful when the caller just
            # ships a versions/ folder without an alembic.ini.
            cfg = Config()
            cfg.set_main_option("script_location", str(self.migrations_dir))

        # Always override the URL so the same migrations target the right DB
        sync_dsn = _make_sync_dsn(target_dsn)
        cfg.set_main_option("sqlalchemy.url", sync_dsn)

        return cfg
