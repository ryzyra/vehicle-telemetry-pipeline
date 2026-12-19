"""Cloud ingest: MQTT telemetry batches -> PostgreSQL / TimescaleDB.

Delivery is at-least-once end to end: the gateway retries until the broker acks, and this
service acks the broker only after the database commit (manual MQTT acks plus a persistent
session). Duplicates are therefore possible, so every batch is written in one transaction
guarded by a ``(vehicle_id, seq)`` primary key. A redelivered batch is a no-op, which gives
effectively-once storage.
"""

from __future__ import annotations

import contextlib
import json
import os
import sys
import threading
import time
from datetime import datetime, timezone

from vtp.detect import ensure_schema as ensure_alert_schema
from vtp.gateway import parse_mqtt_url

SCHEMA = """
CREATE TABLE IF NOT EXISTS batches (
    vehicle_id    text        NOT NULL,
    seq           bigint      NOT NULL,
    start_time    timestamptz NOT NULL,
    end_time      timestamptz NOT NULL,
    received_at   timestamptz NOT NULL DEFAULT now(),
    frames_in     integer     NOT NULL,
    samples       integer     NOT NULL,
    events        integer     NOT NULL,
    payload_bytes integer     NOT NULL,
    PRIMARY KEY (vehicle_id, seq)
);
CREATE TABLE IF NOT EXISTS signals (
    time       timestamptz      NOT NULL,
    vehicle_id text             NOT NULL,
    message    text             NOT NULL,
    signal     text             NOT NULL,
    value      double precision,
    text_value text
);
CREATE INDEX IF NOT EXISTS signals_vehicle_signal_time ON signals (vehicle_id, signal, time DESC);
CREATE TABLE IF NOT EXISTS events (
    time       timestamptz NOT NULL,
    vehicle_id text        NOT NULL,
    kind       text        NOT NULL,
    message    text,
    detail     text        NOT NULL
);
CREATE INDEX IF NOT EXISTS events_vehicle_time ON events (vehicle_id, time DESC);
CREATE TABLE IF NOT EXISTS vehicles (
    vehicle_id text        PRIMARY KEY,
    status     text        NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
"""

TIMESCALE = """
CREATE EXTENSION IF NOT EXISTS timescaledb;
SELECT create_hypertable('signals', 'time', chunk_time_interval => INTERVAL '1 hour', if_not_exists => TRUE);
SELECT create_hypertable('events', 'time', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
ALTER TABLE signals SET (timescaledb.compress, timescaledb.compress_segmentby = 'vehicle_id, signal');
SELECT add_compression_policy('signals', INTERVAL '1 day', if_not_exists => TRUE);
"""


def _ts(epoch: float) -> datetime:
    return datetime.fromtimestamp(epoch, tz=timezone.utc)


class TelemetryStore:
    """Idempotent writer for telemetry batches. Uses TimescaleDB hypertables when the extension exists."""

    def __init__(self, conninfo: str, connect_timeout_s: float = 60.0):
        import psycopg

        deadline = time.monotonic() + connect_timeout_s
        while True:
            try:
                self.conn = psycopg.connect(conninfo, autocommit=True)
                break
            except psycopg.OperationalError:
                # The database container usually starts after us; keep retrying until the deadline.
                if time.monotonic() > deadline:
                    raise
                time.sleep(1)
        self.conn.execute(SCHEMA)
        # The dashboard also reads the detector's alert tables; create them even if detect isn't running yet.
        ensure_alert_schema(self.conn)
        available = self.conn.execute("SELECT 1 FROM pg_available_extensions WHERE name = 'timescaledb'").fetchone()
        self.timescale = available is not None
        if self.timescale:
            self.conn.execute(TIMESCALE)

    def write_batch(self, batch: dict, payload_bytes: int = 0) -> bool:
        """Store one batch atomically. Returns False if this ``(vehicle_id, seq)`` was already stored."""
        vid, seq = batch["vehicle_id"], batch["seq"]
        samples, events = batch["samples"], batch["events"]
        with self.conn.transaction():
            cur = self.conn.execute(
                "INSERT INTO batches (vehicle_id, seq, start_time, end_time, frames_in, samples, events, payload_bytes)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
                (vid, seq, _ts(batch["start"]), _ts(batch["end"]), batch["frames_in"], len(samples), len(events),
                 payload_bytes),
            )  # fmt: skip
            if cur.rowcount == 0:
                return False
            with (
                self.conn.cursor() as c,
                c.copy("COPY signals (time, vehicle_id, message, signal, value, text_value) FROM STDIN") as copy,
            ):
                for sample in samples:
                    t, msg = _ts(sample["ts"]), sample["msg"]
                    for name, val in sample["signals"].items():
                        if isinstance(val, (int, float)) and not isinstance(val, bool):
                            copy.write_row((t, vid, msg, name, val, None))
                        else:
                            copy.write_row((t, vid, msg, name, None, val))
            if events:
                with self.conn.cursor() as c:
                    c.executemany(
                        "INSERT INTO events (time, vehicle_id, kind, message, detail) VALUES (%s, %s, %s, %s, %s)",
                        [(_ts(e["ts"]), vid, e["kind"], e["msg"], e["detail"]) for e in events],
                    )
        return True

    def set_status(self, vehicle_id: str, status: str) -> None:
        self.conn.execute(
            "INSERT INTO vehicles (vehicle_id, status) VALUES (%s, %s)"
            " ON CONFLICT (vehicle_id) DO UPDATE SET status = EXCLUDED.status, updated_at = now()",
            (vehicle_id, status),
        )

    def close(self) -> None:
        self.conn.close()


class Ingestor:
    """Subscribes to every vehicle's telemetry and writes it to a :class:`TelemetryStore`.

    An MQTT broker discards messages that no subscription matches, so on a cold start nothing
    published before ingest's first SUBACK can be recovered. ``subscribed`` (and ``ready_file``,
    used as a container health check) lets deployments hold the gateways back until then. After
    that, the persistent session queues everything for us, even while ingest is down.
    """

    def __init__(
        self,
        mqtt_url: str,
        store: TelemetryStore,
        client_id: str = "vtp-ingest",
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
        self.written = self.duplicates = self.rows = 0
        self._last_report = 0.0
        # Persistent session + manual acks: the broker keeps (and redelivers) anything we have not
        # committed, even across an ingest restart.
        self.client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2, client_id=client_id, clean_session=False, manual_ack=True
        )
        self.client.reconnect_delay_set(min_delay=1, max_delay=10)
        self.client.on_connect = self._on_connect
        self.client.on_subscribe = self._on_subscribe
        self.client.on_message = self._on_message

    def _say(self, text: str) -> None:
        if self.verbose:
            print(f"[ingest] {text}", file=sys.stderr, flush=True)

    def _on_connect(self, client, userdata, flags, reason_code, properties) -> None:
        if reason_code.is_failure:
            self._say(f"broker refused connection: {reason_code}")
            return
        client.subscribe([("vtp/+/telemetry", 1), ("vtp/+/status", 1)])
        backend = "TimescaleDB" if self.store.timescale else "PostgreSQL"
        self._say(f"connected to mqtt://{self.host}:{self.port}, storing to {backend}")

    def _on_subscribe(self, client, userdata, mid, reason_codes, properties) -> None:
        if any(rc.is_failure for rc in reason_codes):
            self._say(f"subscription refused: {reason_codes}")
            return
        if self.ready_file:
            with open(self.ready_file, "w") as f:
                f.write(f"{os.getpid()}\n")
        self.subscribed.set()

    def _on_message(self, client, userdata, msg) -> None:
        _, vehicle_id, kind = msg.topic.split("/", 2)
        if kind == "status":
            self.store.set_status(vehicle_id, msg.payload.decode())
        else:
            batch = json.loads(msg.payload)
            if self.store.write_batch(batch, len(msg.payload)):
                self.written += 1
                self.rows += sum(len(s["signals"]) for s in batch["samples"]) + len(batch["events"])
            else:
                self.duplicates += 1
        client.ack(msg.mid, msg.qos)
        now = time.monotonic()
        if now - self._last_report >= 10:
            self._last_report = now
            self._say(f"{self.written:,} batches ({self.rows:,} rows) stored, {self.duplicates} duplicates skipped")

    def connect(self) -> Ingestor:
        self.client.connect_async(self.host, self.port, keepalive=15)
        return self

    def start(self) -> Ingestor:
        self.connect().client.loop_start()
        return self

    def stop(self) -> None:
        self.client.disconnect()
        self.client.loop_stop()

    def run_forever(self) -> None:
        self.connect().client.loop_forever(retry_first_connection=True)
