"""End-to-end test of the Docker Compose stack: 3 vehicles -> Mosquitto -> ingest -> TimescaleDB -> Grafana.

Run against a live stack (CI does this in the ``stack`` job)::

    docker compose up -d --build
    VTP_STACK_TEST=1 pytest -m stack -v
"""

from __future__ import annotations

import base64
import json
import os
import subprocess
import time
import urllib.request
from collections.abc import Callable

import pytest

pytestmark = [
    pytest.mark.stack,
    pytest.mark.skipif(os.environ.get("VTP_STACK_TEST") != "1", reason="set VTP_STACK_TEST=1 with the stack running"),
]

DB_URL = os.environ.get("VTP_DB_URL", "postgresql://vtp:vtp@localhost:5432/telemetry")
GRAFANA = os.environ.get("VTP_GRAFANA_URL", "http://localhost:3000")
VEHICLES = ("EV-001", "EV-002", "EV-003")


def _query(sql: str, *params) -> list[tuple]:
    import psycopg

    with psycopg.connect(DB_URL, connect_timeout=5) as conn:
        return conn.execute(sql, params).fetchall()


def _wait_for(what: str, check: Callable[[], bool], timeout: float = 120.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if check():
                return
        except Exception:  # noqa: BLE001 - DB may still be starting / tables not created yet
            pass
        time.sleep(1.0)
    pytest.fail(f"timed out after {timeout:.0f}s waiting for {what}")


def _seq_stats() -> dict[str, tuple[int, int, int]]:
    rows = _query("SELECT vehicle_id, min(seq), max(seq), count(*) FROM batches GROUP BY 1")
    return {v: (lo, hi, n) for v, lo, hi, n in rows}


def _compose(*args: str) -> None:
    subprocess.run(["docker", "compose", *args], check=True, timeout=120)


def _grafana(path: str, admin: bool = False) -> dict:
    req = urllib.request.Request(GRAFANA + path)
    if admin:
        req.add_header("Authorization", "Basic " + base64.b64encode(b"admin:admin").decode())
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read())


@pytest.fixture(scope="module", autouse=True)
def stack_running():
    _wait_for(
        "every vehicle to deliver batches",
        lambda: all(_seq_stats().get(v, (0, 0, 0))[2] >= 5 for v in VEHICLES),
    )


def test_timescale_hypertables_are_used():
    tables = {r[0] for r in _query("SELECT hypertable_name FROM timescaledb_information.hypertables")}
    assert {"signals", "events"} <= tables


def test_broker_and_ingest_outages_lose_nothing():
    before = _seq_stats()

    # Broker down: gateways buffer in their SQLite outboxes.
    _compose("stop", "mosquitto")
    time.sleep(8)
    _compose("start", "mosquitto")
    # Ingest crash/restart: its persistent MQTT session queues QoS 1 messages for it.
    _compose("restart", "ingest")

    _wait_for(
        "vehicles to catch up after the outages",
        lambda: all(_seq_stats()[v][1] >= before[v][1] + 15 for v in VEHICLES),
    )
    for vehicle, (lo, hi, n) in _seq_stats().items():
        assert lo == 1, vehicle
        assert n == hi, f"{vehicle}: {hi - n} batch(es) missing out of {hi}"


def test_fault_injection_reaches_the_database():
    def ev003_kinds() -> set[str]:
        return {r[0] for r in _query("SELECT DISTINCT kind FROM events WHERE vehicle_id = 'EV-003'")}

    # Faults are scheduled up to 60 s of simulated (= wall) time after the gateway starts.
    _wait_for("EV-003 fault events", lambda: {"timeout", "recovered", "checksum_error"} <= ev003_kinds(), 150)
    _wait_for(
        "EV-002 battery over-temperature DTC",
        lambda: _query("SELECT 1 FROM events WHERE vehicle_id = 'EV-002' AND kind = 'dtc_set' LIMIT 1"),
        150,
    )


def test_dashboard_sql_runs_on_timescaledb():
    from test_dashboard import _expand_grafana_macros, _panel_sql

    vehicles = ", ".join(f"'{v}'" for v in VEHICLES)
    for title, sql in _panel_sql().items():
        try:
            _query(_expand_grafana_macros(sql, vehicles=vehicles, bucket="5 seconds"))
        except Exception as exc:
            pytest.fail(f"panel {title!r} failed on TimescaleDB: {exc}")


def test_grafana_provisioned_dashboard_and_datasource():
    assert _grafana("/api/health")["database"] == "ok"
    dashboard = _grafana("/api/dashboards/uid/vtp-fleet")["dashboard"]
    assert dashboard["title"]
    health = _grafana("/api/datasources/uid/vtp-timescaledb/health", admin=True)
    assert health["status"] == "OK", health
