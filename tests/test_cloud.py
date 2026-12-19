"""Stage 2 tests: gateway batching, store-and-forward, and idempotent ingest.

The end-to-end tests use real MQTT (an in-process amqtt broker) and real PostgreSQL (pgserver).
A TCP proxy between gateway and broker can be "cut" to simulate a cellular dropout without
disturbing the broker or the ingest service.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import socket
import threading
import time
import uuid

import pytest

from vtp import load_dbc
from vtp.decoder import BusEvent, TelemetryDecoder
from vtp.gateway import Batcher, MqttLink, Outbox, parse_mqtt_url
from vtp.simulator import Fault, Simulator


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_until(predicate, timeout: float = 30.0, what: str = "condition") -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        time.sleep(0.05)


def _batches(seconds: float, vehicle_id: str = "EV-T", faults=(), seed: int = 1) -> list[dict]:
    db = load_dbc()
    decoder = TelemetryDecoder(db)
    batcher = Batcher(vehicle_id)
    sim = Simulator(db, seed=seed, faults=[Fault.parse(f) for f in faults])
    out = [b for frame in sim.frames(seconds) for r in decoder.process(frame) if (b := batcher.add(r))]
    return [*out, batcher.flush()]


# --- unit tests (no network) ---------------------------------------------------------------


def test_batcher_downsamples_to_sample_rate_and_keeps_every_event():
    db = load_dbc()
    decoder = TelemetryDecoder(db)
    batcher = Batcher("EV-T", sample_interval_s=0.1, batch_interval_s=1.0)
    batches, events = [], []
    for frame in Simulator(db, seed=1, faults=[Fault.parse("bms_dropout@3-5")]).frames(10):
        for r in decoder.process(frame):
            if isinstance(r, BusEvent):
                events.append(r.kind)
            if batch := batcher.add(r):
                batches.append(batch)
    batches.append(batcher.flush())

    per_msg: dict[str, int] = {}
    for b in batches:
        for s in b["samples"]:
            per_msg[s["msg"]] = per_msg.get(s["msg"], 0) + 1
    # 100 Hz messages are cut to 10 Hz; 10 Hz and 1 Hz messages pass through unchanged.
    assert per_msg["VCU_VehicleDynamics"] == per_msg["MCU_MotorStatus"] == 100
    assert per_msg["BMS_PackStatus"] == per_msg["BMS_Thermal"] == 80
    assert per_msg["VCU_DiagStatus"] == 10
    assert sorted(e["kind"] for b in batches for e in b["events"]) == sorted(events)
    assert {"timeout", "recovered"} <= set(events)
    assert len(batches) == 10 and all(b["end"] - b["start"] == pytest.approx(1.0) for b in batches)
    assert sum(b["frames_in"] for b in batches) == batcher.frames_in_total == 2210 - 40


def test_outbox_survives_restart_never_reuses_seq_and_drops_oldest_when_full(tmp_path):
    path = str(tmp_path / "outbox.db")
    box = Outbox(path)
    assert [box.put({"n": i}) for i in range(3)] == [1, 2, 3]
    box.ack(1)
    box.ack(3)
    box.close()

    box = Outbox(path, max_batches=2)
    assert box.pending() == 1
    assert box.put({"n": 3}) == 4, "sequence numbers must never be reused"
    assert box.put({"n": 4}) == 5
    assert [seq for seq, _ in box.peek()] == [4, 5]
    assert box.dropped == 1
    seq, payload = box.peek(1)[0]
    assert json.loads(payload) == {"seq": 4, "n": 3}


def test_parse_mqtt_url():
    assert parse_mqtt_url("mqtt://broker:1884") == ("broker", 1884)
    assert parse_mqtt_url("localhost") == ("localhost", 1883)
    with pytest.raises(ValueError):
        parse_mqtt_url("http://broker")


# --- PostgreSQL ------------------------------------------------------------------------------


def _query(url: str, sql: str) -> list[tuple]:
    import psycopg

    with psycopg.connect(url) as conn:
        return conn.execute(sql).fetchall()


def test_store_writes_typed_signals_and_ignores_redelivered_batches(pg_url):
    from vtp.ingest import TelemetryStore

    batch = {"seq": 1, **_batches(1.0, faults=["bms_dropout@0.5"])[0]}
    store = TelemetryStore(pg_url)
    assert store.write_batch(batch, 1234) is True
    assert store.write_batch(batch, 1234) is False, "redelivery must be a no-op"
    store.close()

    n_values = sum(len(s["signals"]) for s in batch["samples"])
    assert _query(pg_url, "SELECT count(*) FROM signals") == [(n_values,)]
    assert _query(pg_url, "SELECT count(*), max(payload_bytes) FROM batches") == [(1, 1234)]
    gear = _query(pg_url, "SELECT DISTINCT value, text_value FROM signals WHERE signal = 'GearPosition'")
    assert gear == [(None, "P")] or gear == [(None, "D")]
    speed = _query(pg_url, "SELECT count(*) FROM signals WHERE signal = 'VehicleSpeed' AND value IS NOT NULL")
    assert speed == [(10,)]
    kinds = {k for (k,) in _query(pg_url, "SELECT kind FROM events")}
    assert kinds == {"timeout"}


# --- MQTT end to end ------------------------------------------------------------------------


class _Broker:
    """amqtt broker running on its own event loop thread."""

    def __init__(self, port: int):
        from amqtt.broker import Broker

        logging.getLogger("amqtt").setLevel(logging.ERROR)
        self.port = port
        self._loop = asyncio.new_event_loop()
        config = {
            "listeners": {"default": {"type": "tcp", "bind": f"127.0.0.1:{port}"}},
            "plugins": {"amqtt.plugins.authentication.AnonymousAuthPlugin": {"allow_anonymous": True}},
        }
        ready = threading.Event()

        async def start() -> None:
            # Built inside the running loop: on Python 3.10, asyncio primitives created outside it
            # bind to the main thread's loop and the broker's broadcast task then fails.
            self._broker = Broker(config, loop=self._loop)
            await self._broker.start()

        def run() -> None:
            asyncio.set_event_loop(self._loop)
            self._loop.run_until_complete(start())
            ready.set()
            self._loop.run_forever()

        threading.Thread(target=run, daemon=True).start()
        assert ready.wait(10), "broker did not start"

    def stop(self) -> None:
        asyncio.run_coroutine_threadsafe(self._broker.shutdown(), self._loop).result(10)
        self._loop.call_soon_threadsafe(self._loop.stop)


class _CuttableProxy:
    """TCP forwarder that can drop all connections and refuse new ones, like losing cellular coverage."""

    def __init__(self, upstream_port: int):
        self.upstream_port = upstream_port
        self.online = threading.Event()
        self.online.set()
        self._socks: list[socket.socket] = []
        self._lock = threading.Lock()
        self._listener = socket.create_server(("127.0.0.1", 0))
        self.port = self._listener.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while True:
            try:
                client, _ = self._listener.accept()
            except OSError:
                return
            if not self.online.is_set():
                client.close()
                continue
            upstream = socket.create_connection(("127.0.0.1", self.upstream_port))
            with self._lock:
                self._socks += [client, upstream]
            for src, dst in ((client, upstream), (upstream, client)):
                threading.Thread(target=self._pump, args=(src, dst), daemon=True).start()

    @staticmethod
    def _pump(src: socket.socket, dst: socket.socket) -> None:
        try:
            while data := src.recv(65536):
                dst.sendall(data)
        except OSError:
            pass
        finally:
            for s in (src, dst):
                with contextlib.suppress(OSError):
                    s.close()

    def cut(self) -> None:
        self.online.clear()
        with self._lock:
            for s in self._socks:
                with contextlib.suppress(OSError):
                    s.shutdown(socket.SHUT_RDWR)
                s.close()
            self._socks.clear()

    def restore(self) -> None:
        self.online.set()

    def close(self) -> None:
        self.cut()
        self._listener.close()


@pytest.fixture
def broker():
    pytest.importorskip("amqtt")
    pytest.importorskip("paho.mqtt")
    b = _Broker(_free_port())
    yield b
    b.stop()


@pytest.fixture
def ingest(broker, pg_url, tmp_path):
    from vtp.ingest import Ingestor, TelemetryStore

    store = TelemetryStore(pg_url)
    ready_file = tmp_path / "ingest-subscribed"
    ready_file.write_text("stale")  # left over from a previous run; must not count as ready
    ingestor = Ingestor(
        f"mqtt://127.0.0.1:{broker.port}", store, client_id=f"ingest-{uuid.uuid4().hex[:6]}", ready_file=str(ready_file)
    )
    ingestor.verbose = False
    assert not ready_file.exists()
    subscribed = ingestor.subscribed
    ingestor.start()
    assert subscribed.wait(10), "ingest did not subscribe"
    assert ready_file.exists()
    yield ingestor
    ingestor.stop()
    store.close()


def _stored_seqs(pg_url: str, vehicle_id: str = "EV-T") -> list[int]:
    return [s for (s,) in _query(pg_url, f"SELECT seq FROM batches WHERE vehicle_id = '{vehicle_id}' ORDER BY seq")]


def test_link_dropout_loses_nothing_and_stores_nothing_twice(broker, ingest, pg_url, tmp_path):
    proxy = _CuttableProxy(broker.port)
    outbox_path = str(tmp_path / "outbox.db")
    outbox = Outbox(outbox_path)
    link = MqttLink(f"mqtt://127.0.0.1:{proxy.port}", "EV-T", outbox, verbose=False).start()
    batches = _batches(30, faults=["corrupt_frames@12-14"])
    assert len(batches) == 30

    # 1) Connected: the first 10 seconds flow straight through.
    for b in batches[:10]:
        outbox.put(b)
    _wait_until(lambda: _stored_seqs(pg_url) == list(range(1, 11)), what="first 10 batches")

    # 2) Coverage lost: the next 10 seconds pile up in the outbox.
    proxy.cut()
    _wait_until(lambda: not link.connected, what="gateway to notice the dropout")
    for b in batches[10:20]:
        outbox.put(b)
    time.sleep(1.0)
    assert outbox.pending() == 10
    assert _stored_seqs(pg_url) == list(range(1, 11))

    # 3) Coverage back: the backlog drains in order.
    proxy.restore()
    _wait_until(lambda: _stored_seqs(pg_url) == list(range(1, 21)), what="backlog to drain")
    # The broker may forward a batch to ingest before the gateway has processed its PUBACK.
    _wait_until(lambda: outbox.pending() == 0, what="outbox to be acknowledged")
    assert (link.stats.connects, link.stats.disconnects) == (2, 1)

    # 4) Gateway restarts (e.g. ignition cycle) with data still buffered: the outbox file survives it.
    link.stop()
    outbox.close()
    outbox = Outbox(outbox_path)
    for b in batches[20:]:
        outbox.put(b)
    link = MqttLink(f"mqtt://127.0.0.1:{proxy.port}", "EV-T", outbox, verbose=False).start()
    _wait_until(lambda: _stored_seqs(pg_url) == list(range(1, 31)), what="post-restart batches")
    link.stop()
    outbox.close()
    proxy.close()

    expected_rows = sum(len(s["signals"]) for b in batches for s in b["samples"])
    assert _query(pg_url, "SELECT count(*) FROM signals") == [(expected_rows,)]
    assert {k for (k,) in _query(pg_url, "SELECT DISTINCT kind FROM events")} >= {"checksum_error", "counter_jump"}
    assert ingest.written == 30


def test_cli_gateway_streams_simulated_vehicle_into_database(broker, ingest, pg_url, tmp_path):
    from vtp.cli import main

    args = ["gateway", "--simulate", "--vehicle-id", "EV-CLI", "--duration", "5", "--time-scale", "0"]
    args += ["--mqtt", f"mqtt://127.0.0.1:{broker.port}", "--outbox", str(tmp_path / "o.db")]
    args += ["--fault", "battery_overheat@0", "--report-interval", "999"]
    assert main(args) == 0
    _wait_until(lambda: len(_stored_seqs(pg_url, "EV-CLI")) == 5, what="5 batches from the CLI gateway")
    assert _query(pg_url, "SELECT count(*) FROM signals WHERE vehicle_id = 'EV-CLI' AND signal = 'VehicleSpeed'") == [
        (50,)
    ]
    _wait_until(lambda: _query(pg_url, "SELECT status FROM vehicles") == [("offline",)], what="offline status")


def test_cli_gateway_simulator_stall_is_not_reported_as_bus_timeout(broker, ingest, pg_url, tmp_path, monkeypatch):
    """A starved simulator thread (e.g. host under load) must not look like ECUs going silent."""
    import vtp.cli
    from vtp.cli import main

    real_run = vtp.cli.run

    def stalling_run(sim, sinks, *args):
        sent = 0

        def send(frame):
            nonlocal sent
            sent += 1
            if sent == 200:
                time.sleep(0.3)
            sinks[0](frame)

        return real_run(sim, [send], *args)

    monkeypatch.setattr(vtp.cli, "run", stalling_run)
    args = ["gateway", "--simulate", "--vehicle-id", "EV-STALL", "--duration", "3", "--time-scale", "0"]
    args += ["--mqtt", f"mqtt://127.0.0.1:{broker.port}", "--outbox", str(tmp_path / "o.db")]
    args += ["--report-interval", "999"]
    assert main(args) == 0
    _wait_until(lambda: len(_stored_seqs(pg_url, "EV-STALL")) == 3, what="3 batches")
    assert _query(pg_url, "SELECT count(*) FROM events WHERE vehicle_id = 'EV-STALL'") == [(0,)]


# --- anomaly detection service ---------------------------------------------------------------


def _start_detector(broker, pg_url, client_id: str):
    from vtp.detect import AlertStore, DetectorService

    service = DetectorService(f"mqtt://127.0.0.1:{broker.port}", AlertStore(pg_url), client_id=client_id, verbose=False)
    service.start()
    assert service.subscribed.wait(10), "detector did not subscribe"
    return service


def _stop_detector(service) -> None:
    service.stop()
    service.store.close()


def _retained_alerts(broker, vehicle_id: str = "EV-T") -> dict[str, dict]:
    import paho.mqtt.client as mqtt

    got: dict[str, dict] = {}
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"viewer-{uuid.uuid4().hex[:6]}")
    client.on_message = lambda c, u, m: got.__setitem__(m.topic.rsplit("/", 1)[1], json.loads(m.payload))
    client.on_connect = lambda c, u, f, rc, p: c.subscribe(f"vtp/{vehicle_id}/alerts/#", qos=1)
    client.connect("127.0.0.1", broker.port)
    client.loop_start()
    time.sleep(1.0)
    client.loop_stop()
    client.disconnect()
    return got


def test_detector_service_commits_alerts_exactly_once_across_redelivery_and_restart(broker, pg_url, tmp_path):
    """Battery hotspot (stays open) and a BMS dropout (raised then cleared), with a detector
    restart mid-drive while the vehicle keeps sending."""
    import paho.mqtt.client as mqtt

    client_id = f"detect-{uuid.uuid4().hex[:6]}"
    service = _start_detector(broker, pg_url, client_id)
    outbox = Outbox(str(tmp_path / "outbox.db"))
    link = MqttLink(f"mqtt://127.0.0.1:{broker.port}", "EV-T", outbox, verbose=False).start()
    batches = _batches(60, faults=["battery_overheat@5", "bms_dropout@20-25"])
    offset = lambda: _query(pg_url, "SELECT seq FROM detector_offsets WHERE vehicle_id = 'EV-T'")  # noqa: E731

    for b in batches[:30]:
        outbox.put(b)
    _wait_until(lambda: offset() == [(30,)], what="detector to process 30 batches")
    alerts = _query(
        pg_url,
        "SELECT rule, severity, extract(epoch FROM raised_at), cleared_at IS NULL FROM alerts ORDER BY raised_at",
    )
    assert [(rule, is_open) for rule, _, _, is_open in alerts] == [("battery_hotspot", True), ("comm_loss", False)]
    assert 20 < alerts[1][2] < 22, "comm_loss raised ~1.4 s after the dropout began"
    retained = _retained_alerts(broker)
    assert retained["battery_hotspot"]["cleared_at"] is None
    assert retained["comm_loss"]["cleared_at"] is not None

    # Redelivery of an already-committed batch (e.g. ack lost) changes nothing.
    raw = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"replay-{uuid.uuid4().hex[:6]}")
    raw.connect("127.0.0.1", broker.port)
    raw.loop_start()
    raw.publish("vtp/EV-T/telemetry", json.dumps({"seq": 12, **batches[11]}), qos=1).wait_for_publish(5)
    _wait_until(lambda: service.duplicates == 1, what="duplicate to be skipped")
    # Poison messages are skipped and acked rather than crashing the service.
    raw.publish("vtp/EV-T/telemetry", b"not json", qos=1).wait_for_publish(5)
    raw.publish("vtp/EV-T/telemetry", b'{"seq": 31}', qos=1).wait_for_publish(5)
    _wait_until(lambda: service.rejected == 2, what="malformed messages to be rejected")
    assert offset() == [(30,)]
    raw.loop_stop()
    raw.disconnect()

    # Detector goes down; the vehicle keeps sending. Mosquitto queues these for the persistent
    # session; amqtt (the test broker) drops sessions on disconnect, so here they arrive as a gap.
    # Either way the open hotspot alert must carry on as the same row rather than being raised again.
    _stop_detector(service)
    for b in batches[30:45]:
        outbox.put(b)
    _wait_until(lambda: outbox.pending() == 0, what="gateway to deliver while detector is down")
    service = _start_detector(broker, pg_url, client_id)
    for b in batches[45:]:
        outbox.put(b)
    _wait_until(lambda: offset() == [(len(batches),)], what="detector to catch up")
    link.stop()
    outbox.close()

    rows = _query(
        pg_url,
        "SELECT rule, count(*), max(severity), max(extract(epoch FROM updated_at))"
        " FROM alerts GROUP BY rule ORDER BY 1",
    )
    assert [r[:3] for r in rows] == [("battery_hotspot", 1, "critical"), ("comm_loss", 1, "critical")]
    assert rows[0][3] >= 45, "the restored detector keeps updating the pre-restart alert"
    assert service.duplicates == 0
    assert service.processed in (len(batches) - 30, len(batches) - 45)
    _stop_detector(service)
