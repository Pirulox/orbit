import os

import psycopg
import pytest

from orbit.db.migrate import migrate


@pytest.fixture
def empty_database_url() -> str:
    """URL of the test database, erased before each test that uses it."""
    url = os.environ.get("ORBIT_TEST_DATABASE_URL")
    if not url:
        # Fail instead of skipping: a run without a database proves nothing.
        pytest.fail("ORBIT_TEST_DATABASE_URL is not set; see docs/development.md")
    with psycopg.connect(url) as conn:
        if not conn.info.dbname.endswith("_test"):
            pytest.fail("refusing to erase a database whose name does not end in _test")
        conn.execute("DROP SCHEMA public CASCADE")
        conn.execute("CREATE SCHEMA public")
    return url


@pytest.fixture
def conn(empty_database_url):
    """Autocommit connection to a fully migrated database."""
    migrate(empty_database_url)
    with psycopg.connect(empty_database_url, autocommit=True) as connection:
        yield connection
