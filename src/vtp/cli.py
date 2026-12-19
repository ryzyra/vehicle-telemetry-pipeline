"""Command-line entry point: ``vtp simulate | decode | demo | gateway | ingest | detect | evaluate | bench``."""

from __future__ import annotations

import argparse
import json
import os
import signal
import statistics
import sys
import threading
import time
from collections.abc import Callable, Iterable
from datetime import datetime
from typing import IO

import can

from vtp import __version__, load_dbc
from vtp.bus import BUS_HELP, open_bus
from vtp.decoder import BusEvent, DecodedFrame, TelemetryDecoder
from vtp.simulator import FAULTS, Fault, Simulator, run


def _add_sim_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--duration", type=float, help="simulated seconds to run (default: forever)")
    p.add_argument("--time-scale", type=float, default=1.0, help="1 = real time, 10 = 10x faster, 0 = max speed")
    p.add_argument("--seed", type=int, default=0, help="random seed for the drive cycle")
    p.add_argument(
        "--fault",
        action="append",
        default=[],
        metavar="NAME[@START[-END]]",
        help=f"inject a fault, e.g. battery_overheat@20 or bms_dropout@10-15. One of: {', '.join(sorted(FAULTS))}",
    )
    p.add_argument("--corrupt-rate", type=float, default=0.02, help="frame corruption probability for corrupt_frames")


def _make_simulator(args: argparse.Namespace, db) -> Simulator:
    return Simulator(db, seed=args.seed, faults=[Fault.parse(f) for f in args.fault], corrupt_rate=args.corrupt_rate)


class _Output:
    """Routes decoder results to a JSONL stream, a dashboard, or plain event lines, and through
    the anomaly detector."""

    def __init__(self, jsonl: IO[str] | None, dashboard=None, print_events: bool = True, vehicle_id: str = "local"):
        from vtp.anomaly import AnomalyDetector

        self.jsonl = jsonl
        self.dashboard = dashboard
        self.print_events = print_events
        self.detector = AnomalyDetector(vehicle_id)

    def emit(self, results: Iterable[DecodedFrame | BusEvent]) -> None:
        from vtp.anomaly import format_alert

        for r in results:
            if self.jsonl:
                self.jsonl.write(json.dumps(r.to_dict()) + "\n")
            if isinstance(r, BusEvent):
                if self.dashboard:
                    self.dashboard.record(r)
                elif self.print_events:
                    print(f"[{_clock(r.timestamp)}] {r.kind:<15} {r.message or '':<22} {r.detail}", file=sys.stderr)
            for alert in self.detector.observe(r):
                if self.jsonl:
                    self.jsonl.write(json.dumps({"type": "alert", **alert.to_dict()}) + "\n")
                if self.dashboard:
                    self.dashboard.record_alert(alert)
                elif self.print_events:
                    print(f"[{_clock(alert.updated_at)}] ALERT {format_alert(alert, _clock)}", file=sys.stderr)
        if self.dashboard:
            self.dashboard.maybe_render()


def _clock(ts: float) -> str:
    return datetime.fromtimestamp(ts).strftime("%H:%M:%S.%f")[:-3]


def _open_jsonl(path: str | None) -> IO[str] | None:
    if path is None:
        return None
    # Line-buffered so a killed decoder never loses already-decoded records.
    return sys.stdout if path == "-" else open(path, "w", encoding="utf-8", buffering=1)


def _decode_live(
    bus: can.BusABC, decoder: TelemetryDecoder, out: _Output, sender_done: threading.Event | None = None
) -> None:
    """Decode until Ctrl+C, or until ``sender_done`` is set and the bus has drained."""
    last_frame_wall = time.time()
    while True:
        msg = bus.recv(timeout=0.1)
        if msg is not None:
            last_frame_wall = time.time()
            out.emit(decoder.process(msg))
        elif sender_done is not None and sender_done.is_set():
            return
        elif decoder.clock is not None:
            # Whole bus is silent: keep the clock moving so timeouts still fire.
            out.emit(decoder.check_timeouts(decoder.clock + time.time() - last_frame_wall))
        elif out.dashboard:
            out.dashboard.maybe_render()


def _print_summary(decoder: TelemetryDecoder) -> None:
    print(json.dumps(decoder.summary(), indent=2), file=sys.stderr)


def cmd_simulate(args: argparse.Namespace) -> int:
    db = load_dbc(args.dbc)
    sim = _make_simulator(args, db)
    sinks: list[Callable[[can.Message], None]] = []
    bus = logger = None
    if args.bus != "none":
        bus = open_bus(args.bus)
        sinks.append(bus.send)
    if args.log:
        logger = can.Logger(args.log)
        sinks.append(logger.on_message_received)
    if not sinks:
        print("nothing to do: pass --bus and/or --log", file=sys.stderr)
        return 2

    last_status = [-1]

    def status(frame: can.Message) -> None:
        second = int(sim.time_s)
        if args.quiet or second == last_status[0]:
            return
        last_status[0] = second
        s = sim.model.state
        faults = ",".join(sorted(sim.active_faults())) or "none"
        print(
            f"\rt={sim.time_s:7.1f}s  speed {s.speed_kph:6.1f} km/h  torque {s.motor_torque_nm:6.1f} Nm  "
            f"SOC {s.soc * 100:5.1f}%  cell max {s.cell_temp_max_c:5.1f}C  motor {s.motor_temp_c:5.1f}C  "
            f"faults: {faults}   ",
            end="",
            file=sys.stderr,
            flush=True,
        )

    sinks.append(status)
    where = " + ".join(x for x in (args.bus if bus else "", args.log or "") if x)
    print(f"simulating VCU/MCU/BMS -> {where} (time scale {args.time_scale or 'max'}), Ctrl+C to stop", file=sys.stderr)
    count = 0
    try:
        count = run(sim, sinks, args.duration, args.time_scale)
    except KeyboardInterrupt:
        pass
    finally:
        if logger:
            logger.stop()
        if bus:
            bus.shutdown()
    print(f"\nsent {count:,} frames" if count else "\nstopped", file=sys.stderr)
    return 0


def cmd_decode(args: argparse.Namespace) -> int:
    db = load_dbc(args.dbc)
    decoder = TelemetryDecoder(db, timeout_factor=args.timeout_factor)
    jsonl = _open_jsonl(args.jsonl)
    live = args.replay is None or args.realtime
    use_dashboard = live and not args.no_dashboard and args.jsonl != "-" and sys.stdout.isatty()

    dashboard = None
    if use_dashboard:
        from vtp.dashboard import Dashboard

        source = f"replay {args.replay}" if args.replay else args.bus
        dashboard = Dashboard(db, decoder, f"VTP decoder <- {source}")
    out = _Output(jsonl, dashboard, print_events=args.jsonl != "-")

    try:
        if args.replay:
            reader: Iterable[can.Message] = can.LogReader(args.replay)
            if args.realtime:
                reader = can.MessageSync(reader)
            for msg in reader:
                out.emit(decoder.process(msg))
        else:
            bus = open_bus(args.bus)
            try:
                _decode_live(bus, decoder, out)
            finally:
                bus.shutdown()
    except KeyboardInterrupt:
        pass
    finally:
        if dashboard:
            dashboard.close()
        if jsonl and jsonl is not sys.stdout:
            jsonl.close()
    _print_summary(decoder)
    return 0


def cmd_demo(args: argparse.Namespace) -> int:
    """Simulator and decoder in one process, connected through an in-process virtual CAN bus."""
    db = load_dbc(args.dbc)
    sim = _make_simulator(args, db)
    decoder = TelemetryDecoder(db)
    tx, rx = open_bus("virtual:vtp-demo"), open_bus("virtual:vtp-demo")
    done = threading.Event()

    def simulate() -> None:
        try:
            run(sim, [tx.send], args.duration, args.time_scale)
        finally:
            done.set()

    jsonl = _open_jsonl(args.jsonl)
    dashboard = None
    if sys.stdout.isatty() and args.jsonl != "-":
        from vtp.dashboard import Dashboard

        faults = ", ".join(args.fault) or "none"
        dashboard = Dashboard(db, decoder, f"VTP demo  (sim x{args.time_scale or 'max'}, faults: {faults})")
    out = _Output(jsonl, dashboard, print_events=args.jsonl != "-")

    threading.Thread(target=simulate, daemon=True).start()
    try:
        _decode_live(rx, decoder, out, sender_done=done)
        if dashboard:
            dashboard.refresh_s = 0
            dashboard.maybe_render()
    except KeyboardInterrupt:
        pass
    finally:
        if dashboard:
            dashboard.close()
        if jsonl and jsonl is not sys.stdout:
            jsonl.close()
        tx.shutdown()
        rx.shutdown()
    _print_summary(decoder)
    return 0


def cmd_gateway(args: argparse.Namespace) -> int:
    """Telematics unit: decode CAN, downsample, batch, and forward to MQTT with store-and-forward."""
    from vtp.gateway import Batcher, MqttLink, Outbox

    db = load_dbc(args.dbc)
    decoder = TelemetryDecoder(db)
    batcher = Batcher(args.vehicle_id, args.sample_interval, args.batch_interval)
    outbox = Outbox(args.outbox, max_batches=args.max_buffered)
    link = MqttLink(args.mqtt, args.vehicle_id, outbox).start()

    done: threading.Event | None = None
    if args.simulate:
        sim = _make_simulator(args, db)
        tx, bus = open_bus(f"virtual:vtp-gw-{args.vehicle_id}"), open_bus(f"virtual:vtp-gw-{args.vehicle_id}")
        done = threading.Event()

        def simulate() -> None:
            try:
                run(sim, [tx.send], args.duration, args.time_scale)
            finally:
                done.set()

        threading.Thread(target=simulate, daemon=True).start()
        source = f"built-in simulator (faults: {', '.join(args.fault) or 'none'})"
    else:
        tx, bus = None, open_bus(args.bus)
        source = args.bus
    print(f"gateway {args.vehicle_id}: {source} -> {args.mqtt} (outbox {args.outbox})", file=sys.stderr, flush=True)

    def enqueue(batch: dict | None) -> None:
        if batch:
            outbox.put(batch)

    last_frame_wall = last_report = time.time()
    try:
        while True:
            msg = bus.recv(timeout=0.1)
            if msg is not None:
                last_frame_wall = time.time()
                for r in decoder.process(msg):
                    enqueue(batcher.add(r))
                continue
            if done is not None and done.is_set():
                break
            if done is None and decoder.clock is not None:
                # Real bus is silent: advance bus time so timeouts fire and the open window still closes.
                # (With --simulate the simulator's timestamps are the clock, so a quiet period only means
                # its thread was starved of CPU; extrapolating would report timeouts that never happened.)
                now = decoder.clock + time.time() - last_frame_wall
                for r in decoder.check_timeouts(now):
                    enqueue(batcher.add(r))
                enqueue(batcher.poll(now))
            if time.time() - last_report >= args.report_interval:
                last_report = time.time()
                print(
                    f"[gateway {args.vehicle_id}] link {'up' if link.connected else 'DOWN'}  "
                    f"frames {batcher.frames_in_total:,} -> samples {batcher.samples_out_total:,}  "
                    f"batches sent {link.stats.sent:,}  pending {outbox.pending():,}  dropped {outbox.dropped:,}",
                    file=sys.stderr,
                    flush=True,
                )
    except KeyboardInterrupt:
        pass
    finally:
        enqueue(batcher.flush())
        link.stop()
        pending = outbox.pending()
        outbox.close()
        bus.shutdown()
        if tx:
            tx.shutdown()
    print(
        f"gateway stopped: {link.stats.sent:,} batches sent ({link.stats.bytes_sent / 1024:,.0f} KiB), "
        f"{pending:,} still buffered, {batcher.frames_in_total:,} frames -> {batcher.samples_out_total:,} samples",
        file=sys.stderr,
    )
    return 0


def cmd_ingest(args: argparse.Namespace) -> int:
    """Cloud side: MQTT telemetry -> TimescaleDB/PostgreSQL."""
    from vtp.ingest import Ingestor, TelemetryStore

    store = TelemetryStore(args.db)
    try:
        Ingestor(args.mqtt, store, ready_file=args.ready_file).run_forever()
    except KeyboardInterrupt:
        pass
    finally:
        store.close()
    return 0


def cmd_detect(args: argparse.Namespace) -> int:
    """Cloud side: MQTT telemetry -> anomaly detectors -> alerts table + retained MQTT alert topics."""
    from vtp.detect import AlertStore, DetectorService

    store = AlertStore(args.db)
    try:
        DetectorService(args.mqtt, store, ready_file=args.ready_file).run_forever()
    except KeyboardInterrupt:
        pass
    finally:
        store.close()
    return 0


def cmd_evaluate(args: argparse.Namespace) -> int:
    from vtp.evaluate import plan, render, run_all, summarize

    if args.drives < 1 or args.duration < 120:
        raise ValueError("need at least 1 drive of at least 120 s")
    jobs = plan(args.drives, args.duration, args.seed, args.model_error)
    t = time.perf_counter()
    results = run_all(jobs, args.workers)
    hours = args.drives * args.duration / 3600
    print(
        f"{args.drives} drives x {args.duration:g} s ({hours:.1f} h simulated, motor model error "
        f"x{args.model_error:g}) in {time.perf_counter() - t:.0f} s\n"
    )
    print(render(summarize(results)))
    return 0


def cmd_bench(args: argparse.Namespace) -> int:
    db = load_dbc(args.dbc)
    sim = Simulator(db, seed=args.seed)

    t = time.perf_counter()
    frames = list(sim.frames(args.seconds))
    sim_s = time.perf_counter() - t

    decoder = TelemetryDecoder(db)
    latencies_ns = []
    t = time.perf_counter()
    for frame in frames:
        start = time.perf_counter_ns()
        for r in decoder.process(frame):
            json.dumps(r.to_dict())
        latencies_ns.append(time.perf_counter_ns() - start)
    decode_s = time.perf_counter() - t

    q = statistics.quantiles(latencies_ns, n=100)
    n = len(frames)
    print(f"simulated {args.seconds:g} s of driving = {n:,} frames ({n / args.seconds:.0f} frames/s on the bus)")
    print(f"simulate + encode : {n / sim_s:>10,.0f} frames/s  ({args.seconds / sim_s:,.0f}x real time)")
    print(f"decode + E2E + JSON: {n / decode_s:>10,.0f} frames/s  ({args.seconds / decode_s:,.0f}x real time)")
    print(f"per-frame latency : p50 {q[49] / 1000:.1f} us   p99 {q[98] / 1000:.1f} us")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="vtp", description="EV CAN bus simulator and telemetry decoder")
    parser.add_argument("--version", action="version", version=f"vtp {__version__}")
    parser.add_argument("--dbc", help="path to a DBC file (default: bundled ev_powertrain.dbc)")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("simulate", help="act as the vehicle ECUs and transmit CAN frames")
    p.add_argument("--bus", default="udp", help=f"bus to transmit on, or 'none': {BUS_HELP}")
    p.add_argument("--log", help="also record frames to a log file (.log candump, .asc, .blf, .csv)")
    p.add_argument("--quiet", action="store_true", help="no status line")
    _add_sim_args(p)
    p.set_defaults(func=cmd_simulate)

    p = sub.add_parser("decode", help="act as the telematics unit: decode and validate CAN frames")
    src = p.add_mutually_exclusive_group()
    src.add_argument("--bus", default="udp", help=f"bus to listen on: {BUS_HELP}")
    src.add_argument("--replay", metavar="LOG", help="decode a recorded log file instead of a live bus")
    p.add_argument("--realtime", action="store_true", help="replay at the original recording speed")
    p.add_argument("--jsonl", metavar="FILE", help="write decoded frames and events as JSON Lines ('-' for stdout)")
    p.add_argument("--no-dashboard", action="store_true", help="print plain-text events instead of the dashboard")
    p.add_argument("--timeout-factor", type=float, default=3.0, help="missed cycles before a message is flagged lost")
    p.set_defaults(func=cmd_decode)

    p = sub.add_parser("demo", help="run simulator and decoder together with a live dashboard")
    p.add_argument("--jsonl", metavar="FILE", help="also write decoded output as JSON Lines")
    _add_sim_args(p)
    p.set_defaults(func=cmd_demo)

    p = sub.add_parser("bench", help="measure simulator and decoder throughput")
    p.add_argument("--seconds", type=float, default=600, help="simulated seconds of driving to generate")
    p.add_argument("--seed", type=int, default=0)
    p.set_defaults(func=cmd_bench)

    mqtt_default = os.environ.get("VTP_MQTT_URL", "mqtt://localhost:1883")
    p = sub.add_parser("gateway", help="telematics unit: decode CAN and forward batches to MQTT (store-and-forward)")
    p.add_argument("--vehicle-id", default=os.environ.get("VTP_VEHICLE_ID", "EV-001"))
    src = p.add_mutually_exclusive_group()
    src.add_argument("--bus", default="udp", help=f"bus to listen on: {BUS_HELP}")
    src.add_argument("--simulate", action="store_true", help="run the vehicle simulator in-process instead")
    p.add_argument("--mqtt", default=mqtt_default, help="broker URL (env VTP_MQTT_URL)")
    p.add_argument("--outbox", default="outbox.db", help="SQLite file buffering batches while offline")
    p.add_argument("--max-buffered", type=int, default=86_400, help="outbox capacity in batches (oldest dropped)")
    p.add_argument("--sample-interval", type=float, default=0.1, help="minimum seconds between samples per message")
    p.add_argument("--batch-interval", type=float, default=1.0, help="seconds of data per MQTT message")
    p.add_argument("--report-interval", type=float, default=10.0, help="seconds between status lines")
    _add_sim_args(p)
    p.set_defaults(func=cmd_gateway)

    p = sub.add_parser("ingest", help="cloud side: write MQTT telemetry into TimescaleDB/PostgreSQL")
    p.add_argument("--mqtt", default=mqtt_default, help="broker URL (env VTP_MQTT_URL)")
    db_default = os.environ.get("VTP_DB_URL", "postgresql://vtp:vtp@localhost:5432/telemetry")
    p.add_argument("--db", default=db_default, help="PostgreSQL connection URL (env VTP_DB_URL)")
    p.add_argument("--ready-file", help="create this file once subscribed (container health check)")
    p.set_defaults(func=cmd_ingest)

    p = sub.add_parser("detect", help="cloud side: anomaly detection on MQTT telemetry -> alerts table + MQTT")
    p.add_argument("--mqtt", default=mqtt_default, help="broker URL (env VTP_MQTT_URL)")
    p.add_argument("--db", default=db_default, help="PostgreSQL connection URL (env VTP_DB_URL)")
    p.add_argument("--ready-file", help="create this file once subscribed (container health check)")
    p.set_defaults(func=cmd_detect)

    p = sub.add_parser("evaluate", help="score the anomaly detectors on simulated drives with injected faults")
    p.add_argument("--drives", type=int, default=50, help="number of simulated drives")
    p.add_argument("--duration", type=float, default=600, help="seconds per drive")
    p.add_argument("--seed", type=int, default=0)
    p.add_argument(
        "--model-error",
        type=float,
        default=1.0,
        help="scale the detector's motor cooling model by this factor to test robustness (1.0 = exact)",
    )
    p.add_argument("--workers", type=int, default=None, help="parallel processes (default: CPU count)")
    p.set_defaults(func=cmd_evaluate)
    return parser


def _raise_keyboard_interrupt(signum, frame) -> None:
    raise KeyboardInterrupt


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    # Containers stop with SIGTERM; treat it like Ctrl+C so open batches are flushed and links closed.
    if threading.current_thread() is threading.main_thread():
        signal.signal(signal.SIGTERM, _raise_keyboard_interrupt)
    try:
        return args.func(args)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
