"""
workflow_db: a lightweight context-variable accessor for WorkflowDB.

Allows tasks deeper in the call stack to access the WorkflowDB without
threading it through every function signature.

Usage
-----
In the flow::

    from prefect_pgmanager import workflow_db

    @flow
    async def my_flow():
        async with manager.acquire() as db:
            with workflow_db.set(db):
                await my_task()

In a task (or any function)::

    from prefect_pgmanager import workflow_db

    @task
    async def my_task():
        db = workflow_db.get()
        async with db.engine.begin() as conn:
            await conn.execute(text("SELECT 1"))
"""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .manager import WorkflowDB

_db_var: ContextVar[WorkflowDB | None] = ContextVar("workflow_db", default=None)


class _WorkflowDBAccessor:
    """Thin wrapper around a ContextVar for ergonomic use."""

    @contextmanager
    def set(self, db: WorkflowDB):
        """
        Context manager that places *db* in the context variable for the
        duration of the block, then restores the previous value.

        ::

            with workflow_db.set(db):
                await some_task()
        """
        token = _db_var.set(db)
        try:
            yield db
        finally:
            _db_var.reset(token)

    def get(self) -> WorkflowDB:
        """
        Return the current :class:`WorkflowDB`, raising if none is set.

        Raises
        ------
        RuntimeError
            If called outside a ``workflow_db.set(...)`` block.
        """
        db = _db_var.get()
        if db is None:
            raise RuntimeError(
                "workflow_db.get() called outside a workflow_db.set(...) context. "
                "Wrap your flow body with: `with workflow_db.set(db): ...`"
            )
        return db

    def get_or_none(self) -> WorkflowDB | None:
        """Return the current :class:`WorkflowDB` or ``None`` if unset."""
        return _db_var.get()


workflow_db = _WorkflowDBAccessor()
