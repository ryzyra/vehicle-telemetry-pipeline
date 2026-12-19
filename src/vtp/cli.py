"""Command-line entry point: ``vtp simulate | decode | demo | bench``."""

from __future__ import annotations

import argparse
import json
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
    """Routes decoder results to a JSONL stream, a dashboard, or plain event lines."""

    def __init__(self, jsonl: IO[str] | None, dashboard=None, print_events: bool = True):
        self.jsonl = jsonl
        self.dashboard = dashboard
        self.print_events = print_events

    def emit(self, results: Iterable[DecodedFrame | BusEvent]) -> None:
        for r in results:
            if self.jsonl:
                self.jsonl.write(json.dumps(r.to_dict()) + "\n")
            if isinstance(r, BusEvent):
                if self.dashboard:
                    self.dashboard.record(r)
                elif self.print_events:
                    clock = datetime.fromtimestamp(r.timestamp).strftime("%H:%M:%S.%f")[:-3]
                    print(f"[{clock}] {r.kind:<15} {r.message or '':<22} {r.detail}", file=sys.stderr)
        if self.dashboard:
            self.dashboard.maybe_render()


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
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return args.func(args)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
