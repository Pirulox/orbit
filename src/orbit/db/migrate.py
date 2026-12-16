"""Apply the numbered SQL migrations in ``orbit/db/migrations``.

Usage: ``python -m orbit.db.migrate`` with ``ORBIT_DATABASE_URL`` set.
"""

import hashlib
import os
import re
import sys
from dataclasses import dataclass
from importlib.resources import files

import psycopg

# Arbitrary constant identifying the lock that serializes migration runs.
_LOCK_ID = 7_024_801_001
_FILE_NAME = re.compile(r"(\d{4})_[a-z0-9_]+\.sql")


class MigrationError(Exception):
    """The migrations cannot be applied safely to this database."""


@dataclass(frozen=True)
class Migration:
    version: int
    name: str
    sql: str

    @property
    def checksum(self) -> str:
        return hashlib.sha256(self.sql.encode()).hexdigest()


def load_migrations() -> list[Migration]:
    """Read the bundled migrations, which must be numbered 1, 2, 3..."""
    migrations = []
    for file in files("orbit.db").joinpath("migrations").iterdir():
        if not file.name.endswith(".sql"):
            continue
        match = _FILE_NAME.fullmatch(file.name)
        if match is None:
            raise MigrationError(f"invalid migration file name: {file.name}")
        # Text mode normalizes line endings, so checksums match on every OS.
        sql = file.read_text(encoding="utf-8")
        migrations.append(Migration(int(match[1]), file.name, sql))
    migrations.sort(key=lambda m: m.version)
    if [m.version for m in migrations] != list(range(1, len(migrations) + 1)):
        raise MigrationError("migration numbers must be consecutive, starting at 1")
    return migrations


def migrate(database_url: str, migrations: list[Migration] | None = None) -> list[str]:
    """Apply pending migrations and return their names.

    Everything runs in one transaction: either all pending migrations are
    applied or none are. Concurrent runs wait for each other.
    """
    if migrations is None:
        migrations = load_migrations()
    with psycopg.connect(database_url) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (_LOCK_ID,))
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version    integer PRIMARY KEY,
                name       text NOT NULL,
                checksum   text NOT NULL,
                applied_at timestamptz NOT NULL DEFAULT now()
            )
            """
        )
        applied = conn.execute(
            "SELECT version, checksum FROM schema_migrations ORDER BY version"
        ).fetchall()
        if len(applied) > len(migrations):
            raise MigrationError("the database is newer than this version of ORBIT")
        for (version, checksum), migration in zip(applied, migrations):
            if (version, checksum) != (migration.version, migration.checksum):
                raise MigrationError(f"{migration.name} changed after being applied")
        pending = migrations[len(applied):]
        for migration in pending:
            conn.execute(migration.sql)
            conn.execute(
                "INSERT INTO schema_migrations (version, name, checksum)"
                " VALUES (%s, %s, %s)",
                (migration.version, migration.name, migration.checksum),
            )
    return [m.name for m in pending]


def main() -> int:
    database_url = os.environ.get("ORBIT_DATABASE_URL")
    if not database_url:
        print("ORBIT_DATABASE_URL is not set", file=sys.stderr)
        return 2
    try:
        names = migrate(database_url)
    except (MigrationError, psycopg.Error) as error:
        print(f"Migration failed: {error}", file=sys.stderr)
        return 1
    for name in names:
        print(f"Applied {name}")
    if not names:
        print("Database is up to date")
    return 0


if __name__ == "__main__":
    sys.exit(main())
