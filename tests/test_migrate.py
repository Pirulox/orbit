from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest

from orbit.db.migrate import Migration, MigrationError, load_migrations, migrate


def table_exists(url: str, name: str) -> bool:
    with psycopg.connect(url) as conn:
        return conn.execute("SELECT to_regclass(%s)", (name,)).fetchone()[0] is not None


def test_applies_once(empty_database_url):
    assert migrate(empty_database_url) == [m.name for m in load_migrations()]
    assert migrate(empty_database_url) == []
    assert table_exists(empty_database_url, "tasks")


def test_concurrent_runs_apply_once(empty_database_url):
    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(migrate, [empty_database_url] * 8))
    assert sorted(map(len, results)) == [0] * 7 + [len(load_migrations())]


def test_failure_applies_nothing(empty_database_url):
    good = Migration(1, "0001_good.sql", "CREATE TABLE good (id int)")
    bad = Migration(2, "0002_bad.sql", "CREATE TABLE bad (id int); SELECT 1/0")
    with pytest.raises(psycopg.errors.DivisionByZero):
        migrate(empty_database_url, [good, bad])
    assert not table_exists(empty_database_url, "good")
    assert not table_exists(empty_database_url, "bad")


def test_rejects_edited_migration(empty_database_url):
    migrate(empty_database_url, [Migration(1, "0001_a.sql", "SELECT 1")])
    with pytest.raises(MigrationError, match="changed after being applied"):
        migrate(empty_database_url, [Migration(1, "0001_a.sql", "SELECT 2")])


def test_rejects_newer_database(empty_database_url):
    migrate(empty_database_url, [Migration(1, "0001_a.sql", "SELECT 1")])
    with pytest.raises(MigrationError, match="newer"):
        migrate(empty_database_url, [])
