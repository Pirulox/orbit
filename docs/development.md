# Development

ORBIT needs [uv](https://docs.astral.sh/uv/), Python 3.12 or later and PostgreSQL. It is tested with PostgreSQL 18.

## Setup

1. Create a role and two databases, as a PostgreSQL administrator:

   ```sql
   CREATE ROLE orbit LOGIN PASSWORD 'change-me';
   CREATE DATABASE orbit_dev OWNER orbit;
   CREATE DATABASE orbit_test OWNER orbit;
   ```

2. Copy `.env.example` to `.env` and set the password. Git ignores `.env`.

3. Install the dependencies and create the schema:

   ```
   uv sync
   uv run --env-file .env python -m orbit.db.migrate
   ```

## Tests

```
uv run --env-file .env pytest
```

The tests erase the database in `ORBIT_TEST_DATABASE_URL`, and refuse to run if its name does not end in `_test`. Do not run two test sessions against the same database at once.

## Migrations

Migrations are numbered SQL files in `src/orbit/db/migrations`. Never edit one that has been released: add a new file. ORBIT refuses to run if an applied migration has changed.

## PostgreSQL on Windows without administrator rights

Extract the [official binaries](https://www.enterprisedb.com/download-postgresql-binaries), create a cluster with `initdb`, and start it with `pg_ctl`. It does not run as a service, so it must be started again after a reboot. With the binaries in `%LOCALAPPDATA%\Programs\PostgreSQL\18` and the data in `data-18`, in PowerShell:

```powershell
$pg = "$env:LOCALAPPDATA\Programs\PostgreSQL"
& "$pg\18\pgsql\bin\pg_ctl.exe" -D "$pg\data-18" -l "$pg\data-18\server.log" start
```

Use `stop` instead of `start` to shut it down.
