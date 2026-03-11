# prefect-pgmanager

Per-workflow PostgreSQL database provisioning and Alembic migrations for Prefect
flows.

Each workflow gets its own isolated database, provisioned and migrated
automatically on every flow run.

## Installation

```bash
pip install prefect-pgmanager
# With Prefect Block support:
pip install "prefect-pgmanager[prefect]"
```

## Quickstart

```python
from prefect import flow, task
from prefect_pgmanager import WorkflowDBManager, AdminCredentials, workflow_db
from sqlalchemy import text

manager = WorkflowDBManager(
    admin_credentials=AdminCredentials(),          # reads PG_ADMIN_DSN env var
    migrations_dir="./migrations",                 # your Alembic directory
    db_host="localhost",
    db_user="workflow_user",
    db_password="secret",
)

@task
async def insert_event(name: str):
    db = workflow_db.get()
    async with db.engine.begin() as conn:
        await conn.execute(text("INSERT INTO events (name) VALUES (:name)"), {"name": name})

@flow
async def my_flow():
    async with manager.acquire() as db:          # provisions + migrates
        with workflow_db.set(db):                # makes db available to tasks
            await insert_event("started")
```

## Admin credentials

The admin (superuser) DSN — used only to `CREATE DATABASE` — is resolved from
the first available source:

| Priority | Source               | How to configure                                              |
|----------|----------------------|---------------------------------------------------------------|
| 1        | Explicit DSN         | `AdminCredentials(dsn="postgresql://admin:pw@host/postgres")` |
| 2        | Prefect Block        | `AdminCredentials(block_name="my-pg-block")`                  |
| 3        | Environment variable | `PG_ADMIN_DSN=postgresql://...` (default var name)            |
| 3        | Custom env var       | `AdminCredentials(env_var="MY_ADMIN_DSN")`                    |

### Using a Prefect Block

```python
# SqlAlchemyConnector block (prefect-sqlalchemy)
AdminCredentials(block_name="prod-postgres-admin")

# Or a plain Secret block containing the DSN string
AdminCredentials(block_name="pg-admin-dsn-secret")
```

## Database naming

Databases are named deterministically from the workflow (flow) name:

| Flow name     | Database name    |
|---------------|------------------|
| `my_flow`     | `my_flow`        |
| `My Flow`     | `my_flow`        |
| `ingest-data` | `ingest_data`    |
| `1_bad_start` | `wf_1_bad_start` |

Add a prefix to namespace by environment:

```python
WorkflowDBManager(
    ...,
    db_prefix="prod",  # → prod_my_flow
)
```

Names are truncated to PostgreSQL's 63-character identifier limit.

## Migrations

`prefect-pgmanager` uses **Alembic** to manage database schemas. It looks for a
directory containing your migration scripts (by default `./migrations`).

### 1. Initialize Migrations

If you don't have migrations yet, initialize them in your workflow project:

```bash
# Install alembic if you haven't
pip install alembic

# Initialize alembic
alembic init migrations
```

### 2. Configure for Auto-Discovery

The library is designed to work with standard Alembic setups. You don't need to
change `alembic.ini` because the `WorkflowDBManager` dynamically overrides the
`sqlalchemy.url` to point to the specific workflow database at runtime.

However, you should update `migrations/env.py` to use your application's
`Base.metadata` for autogenerate support:

```python
# migrations/env.py
from my_app.models import Base
target_metadata = Base.metadata
```

### 3. Create a New Migration

To create a migration manually or via autogenerate:

```bash
# Point to a temporary local/dev database for generation
export ALEMBIC_CONFIG=alembic.ini
export SQLALCHEMY_URL="postgresql://user:pass@localhost/dev_db"

alembic revision --autogenerate -m "add users table"
```

### 4. How it Runs in Prefect

When `manager.acquire()` is called inside your flow:

1.  It checks if the database exists (and creates it if not).
2.  It runs `alembic upgrade head` using the `migrations_dir` you provided.
3.  It returns the `WorkflowDB` object with a ready-to-use engine.

If you want to skip migrations for a specific manager, pass
`migrations_dir=None`.

The library calls `alembic upgrade head` on every flow run. Because Alembic
tracks applied revisions in the `alembic_version` table, this is fully
idempotent — already-applied migrations are skipped.

### Directory layout

```
migrations/
├── alembic.ini          # standard Alembic config (sqlalchemy.url is overridden at runtime)
├── env.py
├── script.py.mako
└── versions/
    ├── 0001_initial.py
    └── 0002_add_users.py
```

The `sqlalchemy.url` in `alembic.ini` is always overridden at runtime, so you
can leave it as a placeholder.

### Skipping migrations

Pass `migrations_dir=None` to provision only, with no migration step.

## WorkflowDB handle

`manager.acquire()` yields a `WorkflowDB` with:

| Attribute         | Type                 | Description                          |
|-------------------|----------------------|--------------------------------------|
| `db_name`         | `str`                | Actual PostgreSQL database name      |
| `dsn`             | `str`                | Async DSN (`postgresql+asyncpg://...`) |
| `engine`          | `AsyncEngine`        | Ready-to-use SQLAlchemy async engine |
| `session_factory` | `async_sessionmaker` | Bound session factory                |

```python
# Transactional insert
async with db.engine.begin() as conn:
    await conn.execute(text("INSERT INTO events (name) VALUES ('ok')"))

# ORM session
async with db.session_factory() as session:
    result = await session.execute(select(Event))
    events = result.scalars().all()
```

## workflow_db context accessor

Pass the `WorkflowDB` through the call stack without threading it manually:

```python
@flow
async def my_flow():
    async with manager.acquire() as db:
        with workflow_db.set(db):
            await task_a()
            await task_b()

@task
async def task_a():
    db = workflow_db.get()   # retrieves db from context
    ...
```

## Engine customisation

Pass extra kwargs to `create_async_engine` via `engine_kwargs`:

```python
WorkflowDBManager(
    ...,
    engine_kwargs={
        "pool_size": 5,
        "max_overflow": 10,
        "pool_timeout": 30,
    },
)
```

## Running tests

```bash
# Unit tests (no Docker required)
pytest tests/test_unit.py -v

# Integration tests (requires Docker)
pytest tests/test_integration.py -v
```
