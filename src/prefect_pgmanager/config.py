"""
AdminCredentials: Flexible source for the admin DSN used to CREATE DATABASE.

Resolution order (first non-None wins):
  1. Explicit dsn= argument
  2. Prefect Block (block_name= argument, type SqlAlchemyConnector or Secret)
  3. Environment variable (env_var=, default "PG_ADMIN_DSN")
"""

from __future__ import annotations

import os
from dataclasses import dataclass

_UNSET = object()


@dataclass
class AdminCredentials:
    """
    Encapsulates how to obtain the admin (superuser) DSN.

    Parameters
    ----------
    dsn:
        Explicit postgres DSN, e.g. ``postgresql://admin:pass@host/postgres``.
        Takes priority over all other sources.
    block_name:
        Name of a Prefect Block to load.  Supports:
        - ``SqlAlchemyConnector`` (prefect-sqlalchemy) — uses
          ``block.connection_info.dict()`` to reconstruct the DSN.
        - ``Secret`` (prefect) — the secret value is used as the raw DSN.
    env_var:
        Name of the environment variable that holds the admin DSN.
        Defaults to ``"PG_ADMIN_DSN"``.
    """

    dsn: str | None = None
    block_name: str | None = None
    env_var: str = "PG_ADMIN_DSN"

    # ------------------------------------------------------------------
    # Resolution
    # ------------------------------------------------------------------

    async def resolve(self) -> str:
        """Return the admin DSN, raising if none can be found."""
        if self.dsn:
            return self.dsn

        if self.block_name:
            resolved = await self._from_block(self.block_name)
            if resolved:
                return resolved

        env_val = os.environ.get(self.env_var)
        if env_val:
            return env_val

        raise RuntimeError(
            f"Cannot resolve admin DSN: no explicit dsn, block '{self.block_name}' "
            f"did not yield a value, and env var '{self.env_var}' is unset."
        )

    async def _from_block(self, block_name: str) -> str | None:
        """
        Load a Prefect block by name and extract a DSN from it.

        Tries SqlAlchemyConnector first, then Secret.
        """
        try:
            # prefect-sqlalchemy connector
            from prefect_sqlalchemy import SqlAlchemyConnector  # type: ignore

            block = await SqlAlchemyConnector.load(block_name)
            return block.connection_info.get_secret_value()  # returns DSN string
        except Exception:
            pass

        try:
            from prefect.blocks.system import Secret  # type: ignore

            block = await Secret.load(block_name)
            return block.get()
        except Exception:
            pass

        return None
