"""Cloud anomaly-detection service: MQTT telemetry batches -> alerts table + ``vtp/{id}/alerts/{rule}``.

The service runs independently of ingest, with its own persistent MQTT session, so a slow or
crashed detector never holds up storage, and the reverse is also true.

Exactly-once *effects* on top of at-least-once delivery:

* Each batch's alert changes and the vehicle's last processed ``seq`` (its offset) are
  committed in one database transaction, and only then is the MQTT message acked. A crash
  at any point either loses nothing, because the broker redelivers, or repeats nothing,
  because a redelivered ``seq`` at or below the stored offset is skipped.
* On restart the service reloads offsets and still-open alerts. A fault that began before
  the restart is cleared by the same alert row, rather than being raised a second time.
* Alert state is also published retained per ``(vehicle, rule)``, so an MQTT subscriber
  (a phone app, a pager bridge) always sees the current state. The state of open alerts is
  republished at startup, which covers a crash between commit and publish.
"""

from __future__ import annotations

import contextlib
import json
import os
import sys
import threading
import time
from datetime import datetime, timezone

from vtp.anomaly import Alert, AnomalyDetector, format_alert
from vtp.gateway import parse_mqtt_url

SCHEMA = """
CREATE TABLE IF NOT EXISTS alerts (
    vehicle_id  text             NOT NULL,
    rule        text             NOT NULL,
    raised_at   timestamptz      NOT NULL,
    severity    text             NOT NULL,
    cleared_at  timestamptz,
    updated_at  timestamptz      NOT NULL,
    value       double precision NOT NULL,
    detail      text             NOT NULL,
    dtc         text,
    PRIMARY KEY (vehicle_id, rule, raised_at)
);
CREATE UNIQUE INDEX IF NOT EXISTS alerts_one_open_per_rule ON alerts (vehicle_id, rule) WHERE cleared_at IS NULL;
CREATE TABLE IF NOT EXISTS detector_offsets (
    vehicle_id text        PRIMARY KEY,
    seq        bigint      NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
"""


def ensure_schema(conn) -> None:
    """Create the alert tables. Ingest and detect both call this at startup; the advisory lock
    stops their concurrent CREATE ... IF NOT EXISTS from colliding."""
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(7316)")
        conn.execute(SCHEMA)


def _ts(epoch: float | None) -> datetime | None:
    return None if epoch is None else datetime.fromtimestamp(epoch, tz=timezone.utc)


def alerts_topic(vehicle_id: str, rule: str) -> str:
    return f"vtp/{vehicle_id}/alerts/{rule}"


class AlertStore:
    def __init__(self, conninfo: str, connect_timeout_s: float = 60.0):
        import psycopg

        deadline = time.monotonic() + connect_timeout_s
        while True:
            try:
                self.conn = psycopg.connect(conninfo, autocommit=True)
                break
            except psycopg.OperationalError:
                if time.monotonic() > deadline:
                    raise
                time.sleep(1)
        ensure_schema(self.conn)

    def offsets(self) -> dict[str, int]:
        return dict(self.conn.execute("SELECT vehicle_id, seq FROM detector_offsets").fetchall())

    def open_alerts(self) -> list[Alert]:
        rows = self.conn.execute(
            "SELECT vehicle_id, rule, severity, extract(epoch FROM raised_at), value, detail, dtc,"
            " extract(epoch FROM updated_at) FROM alerts WHERE cleared_at IS NULL ORDER BY raised_at"
        ).fetchall()
        return [
            Alert(vid, rule, sev, float(raised), value, detail, dtc, updated_at=float(updated))
            for vid, rule, sev, raised, value, detail, dtc, updated in rows
        ]

    def commit(self, vehicle_id: str, seq: int | None, changes: list[Alert]) -> None:
        """Upsert alert changes and advance the vehicle's offset atomically."""
        with self.conn.transaction():
            for a in changes:
                self.conn.execute(
                    "INSERT INTO alerts (vehicle_id, rule, raised_at, severity, cleared_at, updated_at, value, detail,"
                    " dtc) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)"
                    " ON CONFLICT (vehicle_id, rule, raised_at) DO UPDATE SET severity = EXCLUDED.severity,"
                    " cleared_at = EXCLUDED.cleared_at, updated_at = EXCLUDED.updated_at, value = EXCLUDED.value,"
                    " detail = EXCLUDED.detail",
                    (a.vehicle_id, a.rule, _ts(a.raised_at), a.severity, _ts(a.cleared_at), _ts(a.updated_at),
                     a.value, a.detail, a.dtc),
                )  # fmt: skip
            if seq is not None:
                self.conn.execute(
                    "INSERT INTO detector_offsets (vehicle_id, seq) VALUES (%s, %s) ON CONFLICT (vehicle_id)"
                    " DO UPDATE SET seq = EXCLUDED.seq, updated_at = now() WHERE detector_offsets.seq < EXCLUDED.seq",
                    (vehicle_id, seq),
                )

    def close(self) -> None:
        self.conn.close()


class DetectorService:
    """Subscribes to every vehicle's telemetry and runs one :class:`AnomalyDetector` per vehicle."""

    def __init__(
        self,
        mqtt_url: str,
        store: AlertStore,
        client_id: str = "vtp-detect",
        verbose: bool = True,
        ready_file: str | None = None,
    ):
        import paho.mqtt.client as mqtt

        self.host, self.port = parse_mqtt_url(mqtt_url)
        self.store = store
        self.verbose = verbose
        self.ready_file = ready_file
        self.subscribed = threading.Event()
        if ready_file:
            with contextlib.suppress(FileNotFoundError):
                os.remove(ready_file)
        self._offsets = store.offsets()
        self._restored: dict[str, list[Alert]] = {}
        for alert in store.open_alerts():
            self._restored.setdefault(alert.vehicle_id, []).append(alert)
        self.detectors: dict[str, AnomalyDetector] = {}
        self.processed = self.duplicates = self.alert_changes = self.rejected = 0
        self._last_report = 0.0
        self.client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2, client_id=client_id, clean_session=False, manual_ack=True
        )
        self.client.reconnect_delay_set(min_delay=1, max_delay=10)
        self.client.on_connect = self._on_connect
        self.client.on_subscribe = self._on_subscribe
        self.client.on_message = self._on_message

    def _say(self, text: str) -> None:
        if self.verbose:
            print(f"[detect] {text}", file=sys.stderr, flush=True)

    def detector(self, vehicle_id: str) -> AnomalyDetector:
        det = self.detectors.get(vehicle_id)
        if det is None:
            det = self.detectors[vehicle_id] = AnomalyDetector(
                vehicle_id, last_seq=self._offsets.get(vehicle_id), open_alerts=self._restored.pop(vehicle_id, [])
            )
        return det

    def _publish(self, alert: Alert) -> None:
        self.client.publish(alerts_topic(alert.vehicle_id, alert.rule), json.dumps(alert.to_dict()), qos=1, retain=True)

    def _on_connect(self, client, userdata, flags, reason_code, properties) -> None:
        if reason_code.is_failure:
            self._say(f"broker refused connection: {reason_code}")
            return
        client.subscribe([("vtp/+/telemetry", 1)])
        still_open = [a for alerts in self._restored.values() for a in alerts]
        still_open += [a for det in self.detectors.values() for a in det.open_alerts]
        for alert in still_open:
            self._publish(alert)
        self._say(
            f"connected to mqtt://{self.host}:{self.port}; resuming {len(self._offsets)} vehicle offsets, "
            f"{len(still_open)} open alerts"
        )

    def _on_subscribe(self, client, userdata, mid, reason_codes, properties) -> None:
        if any(rc.is_failure for rc in reason_codes):
            self._say(f"subscription refused: {reason_codes}")
            return
        if self.ready_file:
            with open(self.ready_file, "w") as f:
                f.write(f"{os.getpid()}\n")
        self.subscribed.set()

    def _on_message(self, client, userdata, msg) -> None:
        _, vehicle_id, kind = (msg.topic.split("/", 2) + ["", ""])[:3]
        try:
            if kind != "telemetry":
                raise ValueError(f"unexpected topic {msg.topic!r}")
            batch = json.loads(msg.payload)
            changes = self.detector(vehicle_id).process_batch(batch)
        except (ValueError, KeyError, TypeError, AttributeError) as exc:
            # A poison message must not crash-loop the service (and block every vehicle behind it).
            self.rejected += 1
            self._say(f"skipping malformed message on {msg.topic}: {exc!r}"[:200])
            client.ack(msg.mid, msg.qos)
            return
        if changes is None:
            self.duplicates += 1
        else:
            self.store.commit(vehicle_id, batch.get("seq"), changes)
            self.processed += 1
            self.alert_changes += len(changes)
            for alert in changes:
                self._publish(alert)
                self._say(format_alert(alert, lambda ts: datetime.fromtimestamp(ts).strftime("%H:%M:%S")))
        client.ack(msg.mid, msg.qos)
        now = time.monotonic()
        if now - self._last_report >= 30:
            self._last_report = now
            open_now = sum(len(d.open_alerts) for d in self.detectors.values())
            self._say(
                f"{self.processed:,} batches analysed for {len(self.detectors)} vehicles, "
                f"{open_now} alerts open, {self.duplicates} duplicates skipped"
            )

    def connect(self) -> DetectorService:
        self.client.connect_async(self.host, self.port, keepalive=15)
        return self

    def start(self) -> DetectorService:
        self.connect().client.loop_start()
        return self

    def stop(self) -> None:
        self.client.disconnect()
        self.client.loop_stop()

    def run_forever(self) -> None:
        self.connect().client.loop_forever(retry_first_connection=True)
