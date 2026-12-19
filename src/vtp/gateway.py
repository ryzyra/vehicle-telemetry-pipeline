"""Edge gateway: the in-vehicle telematics unit's path from decoded CAN data to the cloud.

Pipeline: ``DecodedFrame/BusEvent -> Batcher (downsample + window) -> Outbox (SQLite) -> MqttLink``.

Cellular links drop out constantly (tunnels, parking garages, rural areas), so every batch is
written to a durable on-disk outbox first and only deleted once the broker acknowledges it
(MQTT QoS 1). Each batch carries a per-vehicle sequence number so the cloud side can de-duplicate
redeliveries and prove that nothing was lost.
"""

from __future__ import annotations

import contextlib
import json
import sqlite3
import sys
import threading
import time
from dataclasses import dataclass, field
from urllib.parse import urlparse

from vtp.decoder import BusEvent, DecodedFrame

SCHEMA_VERSION = 1


def telemetry_topic(vehicle_id: str) -> str:
    return f"vtp/{vehicle_id}/telemetry"


def status_topic(vehicle_id: str) -> str:
    return f"vtp/{vehicle_id}/status"


class Batcher:
    """Downsamples decoded frames and groups them into fixed bus-time windows.

    Downsampling keeps at most one frame per message per ``sample_interval_s``. A 100 Hz
    message becomes 10 Hz at the default, while slower messages and all events pass through.
    That is how real telematics units fit CAN data into a cellular budget.
    """

    def __init__(self, vehicle_id: str, sample_interval_s: float = 0.1, batch_interval_s: float = 1.0):
        self.vehicle_id = vehicle_id
        self.sample_interval_s = sample_interval_s
        self.batch_interval_s = batch_interval_s
        self._last_kept: dict[str, float] = {}
        self._window_start: float | None = None
        self._samples: list[dict] = []
        self._events: list[dict] = []
        self._frames_in = 0
        self.frames_in_total = 0
        self.samples_out_total = 0

    def add(self, result: DecodedFrame | BusEvent) -> dict | None:
        """Add one decoder result; returns the previous batch if this result closed its window."""
        closed = self.poll(result.timestamp)
        if self._window_start is None:
            self._window_start = result.timestamp
        if isinstance(result, BusEvent):
            self._events.append(
                {"ts": round(result.timestamp, 6), "kind": result.kind, "msg": result.message, "detail": result.detail}
            )
            return closed
        self._frames_in += 1
        self.frames_in_total += 1
        last = self._last_kept.get(result.message)
        # Small tolerance so a 100 ms message isn't skipped because of timestamp jitter.
        if last is None or result.timestamp - last >= self.sample_interval_s * 0.95:
            self._last_kept[result.message] = result.timestamp
            self._samples.append({"ts": round(result.timestamp, 6), "msg": result.message, "signals": result.signals})
            self.samples_out_total += 1
        return closed

    def poll(self, now: float) -> dict | None:
        """Close the current window if ``now`` (bus time) is past its end."""
        if self._window_start is not None and now >= self._window_start + self.batch_interval_s:
            return self.flush(end=self._window_start + self.batch_interval_s)
        return None

    def flush(self, end: float | None = None) -> dict | None:
        if self._window_start is None:
            return None
        if not (self._samples or self._events):
            self._window_start = None
            return None
        batch = {
            "v": SCHEMA_VERSION,
            "vehicle_id": self.vehicle_id,
            "start": round(self._window_start, 6),
            "end": round(end if end is not None else self._window_start + self.batch_interval_s, 6),
            "frames_in": self._frames_in,
            "samples": self._samples,
            "events": self._events,
        }
        self._window_start, self._samples, self._events, self._frames_in = None, [], [], 0
        return batch


class Outbox:
    """Durable FIFO of batches awaiting broker acknowledgement (store-and-forward).

    ``AUTOINCREMENT`` guarantees sequence numbers are never reused, even after rows are deleted,
    so they double as the per-vehicle batch sequence number. When the outbox is full, the oldest
    batches are dropped and counted, so memory and disk stay bounded during a long outage.
    """

    def __init__(self, path: str = ":memory:", max_batches: int = 86_400):
        self.max_batches = max_batches
        self._lock = threading.Lock()
        self._db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute(
            "CREATE TABLE IF NOT EXISTS outbox (seq INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL)"
        )
        self._db.execute("CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL)")

    def put(self, batch: dict) -> int:
        body = json.dumps(batch, separators=(",", ":"))
        with self._lock:
            seq = self._db.execute("INSERT INTO outbox (body) VALUES (?)", (body,)).lastrowid
            overflow = self._count() - self.max_batches
            if overflow > 0:
                self._db.execute(
                    "DELETE FROM outbox WHERE seq IN (SELECT seq FROM outbox ORDER BY seq LIMIT ?)", (overflow,)
                )
                self._db.execute(
                    "INSERT INTO meta VALUES ('dropped', ?) ON CONFLICT(key) DO UPDATE SET value = value + ?",
                    (overflow, overflow),
                )
        return seq

    def peek(self, limit: int = 20) -> list[tuple[int, bytes]]:
        """Oldest pending batches as ``(seq, payload)``; the payload has ``seq`` spliced in first."""
        with self._lock:
            rows = self._db.execute("SELECT seq, body FROM outbox ORDER BY seq LIMIT ?", (limit,)).fetchall()
        return [(seq, f'{{"seq":{seq},{body[1:]}'.encode()) for seq, body in rows]

    def ack(self, seq: int) -> None:
        with self._lock:
            self._db.execute("DELETE FROM outbox WHERE seq = ?", (seq,))

    def pending(self) -> int:
        with self._lock:
            return self._count()

    @property
    def dropped(self) -> int:
        with self._lock:
            row = self._db.execute("SELECT value FROM meta WHERE key = 'dropped'").fetchone()
        return row[0] if row else 0

    def _count(self) -> int:
        return self._db.execute("SELECT count(*) FROM outbox").fetchone()[0]

    def close(self) -> None:
        with self._lock:
            self._db.close()


def parse_mqtt_url(url: str) -> tuple[str, int]:
    parsed = urlparse(url if "://" in url else f"mqtt://{url}")
    if parsed.scheme not in ("mqtt", "tcp"):
        raise ValueError(f"unsupported MQTT URL {url!r}; use mqtt://host:port")
    return parsed.hostname or "localhost", parsed.port or 1883


@dataclass
class LinkStats:
    sent: int = 0
    bytes_sent: int = 0
    connects: int = 0
    disconnects: int = 0
    last_ack_seq: int | None = None
    log: list[str] = field(default_factory=list)


class MqttLink:
    """Drains an :class:`Outbox` to an MQTT broker in order, with automatic reconnect.

    A background thread publishes the oldest pending batches with QoS 1 and deletes each one
    only after its PUBACK. Ordering is preserved because a batch is never acked out of order.
    The retained status topic plus a last-will message tell the cloud whether the vehicle is
    online, even after an ungraceful disconnect.
    """

    def __init__(self, url: str, vehicle_id: str, outbox: Outbox, ack_timeout_s: float = 10.0, verbose: bool = True):
        import paho.mqtt.client as mqtt

        self.host, self.port = parse_mqtt_url(url)
        self.vehicle_id = vehicle_id
        self.outbox = outbox
        self.ack_timeout_s = ack_timeout_s
        self.verbose = verbose
        self.stats = LinkStats()
        self._connected = threading.Event()
        self._stop = threading.Event()
        self._client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"vtp-gateway-{vehicle_id}")
        self._client.will_set(status_topic(vehicle_id), b"offline", qos=1, retain=True)
        self._client.reconnect_delay_set(min_delay=1, max_delay=10)
        self._client.on_connect = self._on_connect
        self._client.on_disconnect = self._on_disconnect
        self._thread = threading.Thread(target=self._drain, name=f"mqtt-{vehicle_id}", daemon=True)

    @property
    def connected(self) -> bool:
        return self._connected.is_set()

    def start(self) -> MqttLink:
        self._client.connect_async(self.host, self.port, keepalive=15)
        self._client.loop_start()
        self._thread.start()
        return self

    def stop(self, drain_timeout_s: float = 5.0) -> None:
        """Try to deliver what's pending, then disconnect. Anything left stays in the outbox."""
        deadline = time.monotonic() + drain_timeout_s
        while self.outbox.pending() and self.connected and time.monotonic() < deadline:
            time.sleep(0.05)
        self._stop.set()
        self._thread.join(timeout=self.ack_timeout_s + 1)
        if self.connected:
            self._client.publish(status_topic(self.vehicle_id), b"offline", qos=1, retain=True).wait_for_publish(2)
        self._client.disconnect()
        self._client.loop_stop()

    def _say(self, text: str) -> None:
        self.stats.log.append(text)
        if self.verbose:
            print(f"\n[gateway {self.vehicle_id}] {text}", file=sys.stderr)

    def _on_connect(self, client, userdata, flags, reason_code, properties) -> None:
        if reason_code.is_failure:
            self._say(f"broker refused connection: {reason_code}")
            return
        self.stats.connects += 1
        client.publish(status_topic(self.vehicle_id), b"online", qos=1, retain=True)
        self._connected.set()
        self._say(f"connected to mqtt://{self.host}:{self.port} ({self.outbox.pending()} batches pending)")

    def _on_disconnect(self, client, userdata, flags, reason_code, properties) -> None:
        if self._connected.is_set():
            self.stats.disconnects += 1
            self._say(f"disconnected ({reason_code}); buffering to outbox")
        self._connected.clear()

    def _drain(self) -> None:
        topic = telemetry_topic(self.vehicle_id)
        while not self._stop.is_set():
            if not self._connected.wait(timeout=0.2):
                continue
            pending = self.outbox.peek()
            if not pending:
                self._stop.wait(0.05)
                continue
            inflight = [(seq, payload, self._client.publish(topic, payload, qos=1)) for seq, payload in pending]
            for seq, payload, info in inflight:
                with contextlib.suppress(RuntimeError, ValueError):
                    info.wait_for_publish(timeout=self.ack_timeout_s)
                if not info.is_published():
                    # Link dropped mid-flight; unacked batches stay in the outbox for the next attempt.
                    self._stop.wait(0.5)
                    break
                self.outbox.ack(seq)
                self.stats.sent += 1
                self.stats.bytes_sent += len(payload)
                self.stats.last_ack_seq = seq
