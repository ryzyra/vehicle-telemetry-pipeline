from __future__ import annotations

import os
import shutil
import tempfile
import uuid

import pytest


@pytest.fixture(scope="session")
def pg_server():
    """PostgreSQL for the database tests: ``VTP_TEST_PG_URL`` if set (CI), else embedded pgserver."""
    pytest.importorskip("psycopg")
    if url := os.environ.get("VTP_TEST_PG_URL"):
        yield url
        return
    pgserver = pytest.importorskip("pgserver")
    # Deliberately not under pytest's tmp_path: when run as an administrator, initdb on Windows
    # drops to a restricted token that cannot read pytest's temp root, and on Linux the Unix
    # socket path inside the data directory must stay short.
    root = tempfile.mkdtemp(prefix="vtp-pg-")
    server = pgserver.get_server(root, cleanup_mode="stop")
    yield server.get_uri()
    server.cleanup()
    shutil.rmtree(root, ignore_errors=True)


@pytest.fixture
def pg_url(pg_server):
    """A fresh, empty database per test."""
    import psycopg
    from psycopg.conninfo import make_conninfo

    name = f"t_{uuid.uuid4().hex[:12]}"
    with psycopg.connect(pg_server, autocommit=True) as conn:
        conn.execute(f"CREATE DATABASE {name}")
    # pgserver uses a Unix socket on Linux (``...?host=/tmp/...``), so don't edit the URI as a string.
    return make_conninfo(pg_server, dbname=name)
