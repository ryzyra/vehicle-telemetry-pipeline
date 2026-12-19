"""Generate the Grafana fleet dashboard (``dashboards/fleet.json``) from code.

Run ``python deploy/grafana/build_dashboard.py`` after editing. ``tests/test_dashboard.py`` fails
if the committed JSON is stale, and it executes every panel's SQL against a real database.
"""

from __future__ import annotations

import json
from pathlib import Path

OUT = Path(__file__).parent / "dashboards" / "fleet.json"
DS = {"type": "grafana-postgresql-datasource", "uid": "vtp-timescaledb"}

ACTIVE_DTCS = """
SELECT vehicle_id AS vehicle, split_part(detail, ' ', 1) AS dtc,
       substr(detail, strpos(detail, ' ') + 1) AS description, time AS set_at
FROM (
    SELECT DISTINCT ON (vehicle_id, split_part(detail, ' ', 1)) vehicle_id, kind, detail, time
    FROM events
    WHERE kind IN ('dtc_set', 'dtc_cleared') AND vehicle_id IN ($vehicle)
    ORDER BY vehicle_id, split_part(detail, ' ', 1), time DESC
) latest
WHERE kind = 'dtc_set'
ORDER BY set_at DESC
"""

# Each anomaly alert, plus the first time the ECU set the matching DTC while the alert was open:
# the alert's head start over the vehicle's own diagnostics.
ALERTS_WITH_LEAD = """
SELECT a.*, extract(epoch FROM d.time - a.raised_at) AS lead_s
FROM alerts a
LEFT JOIN LATERAL (
    SELECT e.time FROM events e
    WHERE e.vehicle_id = a.vehicle_id AND e.kind = 'dtc_set' AND split_part(e.detail, ' ', 1) = a.dtc
      AND e.time >= a.raised_at AND (a.cleared_at IS NULL OR e.time <= a.cleared_at)
    ORDER BY e.time LIMIT 1
) d ON true
WHERE a.vehicle_id IN ($vehicle)
"""

ALERTS_TABLE = f"""
SELECT raised_at AS raised, vehicle_id AS vehicle, rule, severity,
       CASE WHEN cleared_at IS NULL THEN 'OPEN' ELSE 'cleared' END AS state,
       lead_s AS "warning before DTC", dtc AS "DTC", detail
FROM ({ALERTS_WITH_LEAD}) a
WHERE $__timeFilter(raised_at) OR cleared_at IS NULL
ORDER BY cleared_at IS NULL DESC, raised_at DESC LIMIT 200
"""

ALERT_STATS = [
    (
        "Open anomaly alerts",
        "SELECT count(*) FROM alerts WHERE cleared_at IS NULL AND vehicle_id IN ($vehicle)",
        "none",
        [(0, "green"), (1, "red")],
    ),
    (
        "Median warning before DTC",
        f"SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY lead_s) FROM ({ALERTS_WITH_LEAD}) a"
        " WHERE lead_s IS NOT NULL AND $__timeFilter(raised_at)",
        "s",
        [(0, "blue")],
    ),
]

ANNOTATIONS = [
    (
        "Anomaly alerts",
        "orange",
        # timeend must never be NULL: Grafana drops the remaining annotations after a NULL one.
        # An open alert is drawn as a point at raised_at; a cleared one as a region.
        "SELECT raised_at AS time, coalesce(cleared_at, raised_at) AS timeend, vehicle_id || ' ' || rule || ' ('"
        " || severity || CASE WHEN cleared_at IS NULL THEN ', open' ELSE ', cleared' END || '): ' || detail AS text,"
        " vehicle_id AS tags\nFROM alerts\n"
        "WHERE raised_at < $__timeTo() AND coalesce(cleared_at, now()) > $__timeFrom() AND vehicle_id IN ($vehicle)\n"
        "ORDER BY 1",
    ),
    (
        "DTCs set by the vehicle",
        "red",
        "SELECT time, vehicle_id || ' DTC ' || detail AS text, vehicle_id AS tags\nFROM events\n"
        "WHERE kind = 'dtc_set' AND $__timeFilter(time) AND vehicle_id IN ($vehicle)\nORDER BY 1",
    ),
]

STATS = [
    ("Vehicles online", "SELECT count(*) FROM vehicles WHERE status = 'online'", "none", [(0, "red"), (1, "green")]),
    ("Active DTCs", f"SELECT count(*) FROM ({ACTIVE_DTCS}) d", "none", [(0, "green"), (1, "red")]),
    (
        "Batches ingested / s",
        "SELECT count(*) / 60.0 FROM batches WHERE received_at > now() - interval '1 minute'",
        "none",
        [(0, "blue")],
    ),
    (
        "Ingest latency p95",
        "SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM received_at - end_time))"
        " FROM batches WHERE received_at > now() - interval '5 minutes'",
        "s",
        [(0, "green"), (2, "orange"), (10, "red")],
    ),
    (
        "Batches lost",
        "SELECT coalesce(sum(max_seq - min_seq + 1 - n), 0) FROM ("
        "SELECT max(seq) AS max_seq, min(seq) AS min_seq, count(*) AS n FROM batches GROUP BY vehicle_id) g",
        "none",
        [(0, "green"), (1, "red")],
    ),
    (
        "CAN frames -> samples sent",
        "SELECT 100.0 * sum(samples) / nullif(sum(frames_in), 0) FROM batches WHERE $__timeFilter(end_time)",
        "percent",
        [(0, "purple")],
    ),
]

# (title, signal, unit, red threshold or None)
SIGNALS = [
    ("Vehicle speed", "VehicleSpeed", "velocitykmh", None),
    ("State of charge", "StateOfCharge", "percent", None),
    ("Pack current (+ discharge / - regen)", "PackCurrent", "amp", None),
    ("Motor torque", "MotorTorque", "suffix: Nm", None),
    ("Battery cell temperature (max)", "CellTempMax", "celsius", 60),
    ("Motor temperature", "MotorTemp", "celsius", 150),
]


def signal_sql(signal: str) -> str:
    return (
        "SELECT $__timeGroupAlias(time, $__interval), vehicle_id AS metric, avg(value) AS value\n"
        "FROM signals\n"
        f"WHERE $__timeFilter(time) AND signal = '{signal}' AND vehicle_id IN ($vehicle)\n"
        "GROUP BY 1, 2 ORDER BY 1"
    )


def target(sql: str, fmt: str) -> dict:
    return {"refId": "A", "datasource": DS, "editorMode": "code", "format": fmt, "rawQuery": True, "rawSql": sql}


def thresholds(steps: list[tuple[float | None, str]]) -> dict:
    return {
        "mode": "absolute",
        "steps": [{"color": color, "value": None if i == 0 else value} for i, (value, color) in enumerate(steps)],
    }


def build() -> dict:
    panels: list[dict] = []
    next_id = iter(range(1, 100))

    def add(panel: dict, x: int, y: int, w: int, h: int) -> None:
        panels.append({"id": next(next_id), "datasource": DS, "gridPos": {"x": x, "y": y, "w": w, "h": h}, **panel})

    def row(title: str, y: int) -> None:
        panels.append(
            {"id": next(next_id), "type": "row", "title": title, "collapsed": False, "panels": [],
             "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}}
        )  # fmt: skip

    def stat(title: str, sql: str, unit: str, steps: list, x: int, y: int) -> None:
        add(
            {
                "type": "stat",
                "title": title,
                "targets": [target(sql, "table")],
                "fieldConfig": {
                    "defaults": {
                        "unit": unit,
                        "decimals": 1 if unit in ("s", "percent") else 0,
                        "noValue": "-",
                        "thresholds": thresholds(steps),
                    },
                    "overrides": [],
                },
                "options": {
                    "colorMode": "background",
                    "graphMode": "none",
                    "textMode": "value",
                    "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                },
            },  # fmt: skip
            x=x,
            y=y,
            w=4,
            h=4,
        )

    for i, (title, sql, unit, steps) in enumerate(STATS):
        stat(title, sql, unit, steps, x=i * 4, y=0)

    row("Anomaly detection: model-based early warning, before the vehicle sets a DTC", 4)
    for i, (title, sql, unit, steps) in enumerate(ALERT_STATS):
        stat(title, sql, unit, steps, x=0, y=5 + i * 4)
    add(
        {
            "type": "table",
            "title": "Anomaly alerts",
            "targets": [target(ALERTS_TABLE, "table")],
            "fieldConfig": {
                "defaults": {},
                "overrides": [
                    {
                        "matcher": {"id": "byName", "options": "warning before DTC"},
                        "properties": [
                            {"id": "unit", "value": "suffix: s"},
                            {"id": "decimals", "value": 0},
                            {"id": "noValue", "value": "-"},
                        ],
                    },
                    {
                        "matcher": {"id": "byName", "options": "severity"},
                        "properties": [
                            {"id": "custom.cellOptions", "value": {"type": "color-text"}},
                            {
                                "id": "mappings",
                                "value": [
                                    {
                                        "type": "value",
                                        "options": {
                                            "critical": {"color": "red", "index": 0},
                                            "warning": {"color": "orange", "index": 1},
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "matcher": {"id": "byName", "options": "state"},
                        "properties": [
                            {"id": "custom.cellOptions", "value": {"type": "color-text"}},
                            {
                                "id": "mappings",
                                "value": [
                                    {
                                        "type": "value",
                                        "options": {
                                            "OPEN": {"color": "red", "index": 0},
                                            "cleared": {"color": "green", "index": 1},
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "matcher": {"id": "byName", "options": "detail"},
                        "properties": [{"id": "custom.width", "value": 760}],
                    },
                ],
            },  # fmt: skip
            "options": {"showHeader": True},
        },
        x=4,
        y=5,
        w=20,
        h=8,
    )

    row("Vehicle signals", 13)
    for i, (title, signal, unit, red) in enumerate(SIGNALS):
        steps = [(None, "transparent")] + ([(red, "red")] if red is not None else [])
        add(
            {
                "type": "timeseries",
                "title": title,
                "targets": [target(signal_sql(signal), "time_series")],
                "fieldConfig": {
                    "defaults": {
                        "unit": unit,
                        "thresholds": thresholds(steps),
                        "custom": {
                            "lineWidth": 1,
                            "fillOpacity": 5,
                            "showPoints": "never",
                            "spanNulls": False,
                            "thresholdsStyle": {"mode": "dashed" if red is not None else "off"},
                        },
                    },
                    "overrides": [],
                },  # fmt: skip
                "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
            },
            x=(i % 2) * 12,
            y=14 + (i // 2) * 8,
            w=12,
            h=8,
        )

    row("Diagnostics", 38)
    add(
        {"type": "table", "title": "Active diagnostic trouble codes", "targets": [target(ACTIVE_DTCS, "table")],
         "fieldConfig": {"defaults": {}, "overrides": []}, "options": {"showHeader": True}},
        x=0, y=39, w=9, h=9,
    )  # fmt: skip
    add(
        {
            "type": "table",
            "title": "Bus events (E2E errors, timeouts, DTCs)",
            "targets": [
                target(
                    "SELECT time, vehicle_id AS vehicle, kind, message, detail FROM events\n"
                    "WHERE $__timeFilter(time) AND vehicle_id IN ($vehicle)\nORDER BY time DESC LIMIT 500",
                    "table",
                )
            ],
            "fieldConfig": {"defaults": {}, "overrides": []},
            "options": {"showHeader": True, "sortBy": [{"displayName": "time", "desc": True}]},
        },
        x=9,
        y=39,
        w=15,
        h=9,
    )

    row("Pipeline health", 48)
    add(
        {
            "type": "timeseries",
            "title": "Ingest latency (vehicle window close -> committed in DB)",
            "targets": [
                target(
                    "SELECT $__timeGroupAlias(received_at, $__interval), vehicle_id AS metric,\n"
                    "       max(extract(epoch FROM received_at - end_time)) AS value\n"
                    "FROM batches WHERE $__timeFilter(received_at) AND vehicle_id IN ($vehicle)\n"
                    "GROUP BY 1, 2 ORDER BY 1",
                    "time_series",
                )
            ],
            "fieldConfig": {"defaults": {"unit": "s", "custom": {"showPoints": "never"}}, "overrides": []},
            "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
        },
        x=0,
        y=49,
        w=12,
        h=8,
    )
    add(
        {
            "type": "timeseries",
            "title": "Uplink payload (bytes per batch)",
            "targets": [
                target(
                    "SELECT $__timeGroupAlias(end_time, $__interval), vehicle_id AS metric,\n"
                    "       avg(payload_bytes) AS value\n"
                    "FROM batches WHERE $__timeFilter(end_time) AND vehicle_id IN ($vehicle)\nGROUP BY 1, 2 ORDER BY 1",
                    "time_series",
                )
            ],
            "fieldConfig": {"defaults": {"unit": "bytes", "custom": {"showPoints": "never"}}, "overrides": []},
            "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
        },
        x=12,
        y=49,
        w=12,
        h=8,
    )

    return {
        "uid": "vtp-fleet",
        "title": "EV Fleet Telemetry",
        "tags": ["vtp", "can", "telemetry"],
        "timezone": "browser",
        "schemaVersion": 39,
        "version": 1,
        "editable": True,
        "refresh": "5s",
        "time": {"from": "now-15m", "to": "now"},
        "timepicker": {"refresh_intervals": ["1s", "5s", "10s", "30s", "1m"]},
        "templating": {
            "list": [
                {
                    "name": "vehicle",
                    "label": "Vehicle",
                    "type": "query",
                    "datasource": DS,
                    "query": "SELECT vehicle_id FROM vehicles ORDER BY 1",
                    "definition": "SELECT vehicle_id FROM vehicles ORDER BY 1",
                    "refresh": 2,
                    "multi": True,
                    "includeAll": True,
                    "current": {"selected": True, "text": ["All"], "value": ["$__all"]},
                }
            ]
        },
        "annotations": {
            "list": [
                {
                    "name": name,
                    "datasource": DS,
                    "enable": True,
                    "iconColor": color,
                    "target": {**target(sql, "table"), "refId": "Anno"},
                }
                for name, color, sql in ANNOTATIONS
            ]
        },
        "panels": panels,
    }


def render() -> str:
    return json.dumps(build(), indent=2) + "\n"


if __name__ == "__main__":
    OUT.write_text(render(), encoding="utf-8")
    print(f"wrote {OUT}")
