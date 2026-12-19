"""The Grafana dashboard is generated from code; check it is up to date and that every panel's SQL runs."""

from __future__ import annotations

import importlib.util
import json
import re
import time
from pathlib import Path

import pytest

from vtp import load_dbc
from vtp.decoder import TelemetryDecoder
from vtp.gateway import Batcher
from vtp.simulator import Fault, Simulator

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("build_dashboard", ROOT / "deploy" / "grafana" / "build_dashboard.py")
build_dashboard = importlib.util.module_from_spec(spec)
spec.loader.exec_module(build_dashboard)


def _panel_sql() -> dict[str, str]:
    dashboard = json.loads(build_dashboard.OUT.read_text(encoding="utf-8"))
    return {p["title"]: t["rawSql"] for p in dashboard["panels"] for t in p.get("targets", [])}


def _expand_grafana_macros(sql: str, vehicles: str = "'EV-T'", bucket: str | None = None) -> str:
    """Approximate Grafana's PostgreSQL macros with plain SQL so queries can run without Grafana.

    ``bucket`` (e.g. ``'5 seconds'``) uses TimescaleDB's ``time_bucket``, as Grafana does when the
    datasource has ``timescaledb: true``.
    """
    group = (
        rf"time_bucket('{bucket}', \1) AS time" if bucket else r"to_timestamp(floor(extract(epoch FROM \1))) AS time"
    )
    sql = re.sub(r"\$__timeGroupAlias\((\w+), \$__interval\)", group, sql)
    sql = re.sub(r"\$__timeFilter\((\w+)\)", r"\1 > now() - interval '1 day'", sql)
    sql = sql.replace("$vehicle", vehicles)
    assert "$" not in sql, f"unexpanded macro in: {sql}"
    return sql


def test_committed_dashboard_matches_generator():
    assert build_dashboard.OUT.read_text(encoding="utf-8") == build_dashboard.render(), (
        "fleet.json is stale: run python deploy/grafana/build_dashboard.py"
    )


@pytest.fixture
def populated_db(pg_url):
    from vtp.ingest import TelemetryStore

    db = load_dbc()
    decoder, batcher = TelemetryDecoder(db), Batcher("EV-T")
    sim = Simulator(db, seed=1, faults=[Fault.parse("battery_overheat@0"), Fault.parse("bms_dropout@5-6")])
    batches = [b for f in sim.frames(90, t0=time.time() - 90) for r in decoder.process(f) if (b := batcher.add(r))]
    store = TelemetryStore(pg_url)
    for seq, batch in enumerate(batches, start=1):
        store.write_batch({"seq": seq, **batch}, payload_bytes=len(json.dumps(batch)))
    store.set_status("EV-T", "online")
    store.close()
    return pg_url


def test_every_panel_query_runs_and_returns_data(populated_db):
    import psycopg

    results = {}
    with psycopg.connect(populated_db) as conn:
        for title, sql in _panel_sql().items():
            results[title] = conn.execute(_expand_grafana_macros(sql)).fetchall()

    assert results["Vehicles online"] == [(1,)]
    assert results["Batches lost"] == [(0,)]
    assert results["Active DTCs"] == [(1,)]
    assert len(results) == len(build_dashboard.STATS) + len(build_dashboard.SIGNALS) + 4, "duplicate panel titles"
    for title, rows in results.items():
        assert rows, f"panel {title!r} returned no rows"


def test_active_dtc_panel_lists_code_and_description(populated_db):
    import psycopg

    sql = _expand_grafana_macros(build_dashboard.ACTIVE_DTCS)
    with psycopg.connect(populated_db) as conn:
        rows = conn.execute(sql).fetchall()
    assert [(vehicle, dtc, desc) for vehicle, dtc, desc, _ in rows] == [
        ("EV-T", "P0A7E", "Hybrid/EV Battery Pack Over Temperature")
    ]
