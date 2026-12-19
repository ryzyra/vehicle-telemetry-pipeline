"""Live terminal dashboard for the decoder (ANSI, no extra dependencies)."""

from __future__ import annotations

import os
import sys
import time
from collections import deque
from datetime import datetime

import cantools

from vtp import dtc
from vtp.anomaly import CRITICAL, Alert
from vtp.decoder import BusEvent, TelemetryDecoder

RESET, BOLD, DIM = "\x1b[0m", "\x1b[1m", "\x1b[2m"
RED, GREEN, YELLOW, CYAN = "\x1b[31m", "\x1b[32m", "\x1b[33m", "\x1b[36m"

EVENT_COLORS = {
    "timeout": RED,
    "checksum_error": RED,
    "dtc_set": RED,
    "counter_jump": YELLOW,
    "repeated": YELLOW,
    "unknown_id": YELLOW,
    "recovered": GREEN,
    "dtc_cleared": GREEN,
}


def _clock(ts: float) -> str:
    return datetime.fromtimestamp(ts).strftime("%H:%M:%S.%f")[:-3]


class Dashboard:
    def __init__(
        self, db: cantools.database.can.Database, decoder: TelemetryDecoder, title: str, refresh_s: float = 0.25
    ):
        self.db = db
        self.decoder = decoder
        self.title = title
        self.refresh_s = refresh_s
        self.events: deque[BusEvent] = deque(maxlen=10)
        self.alerts: dict[tuple[str, float], Alert] = {}
        self._last_render = 0.0
        self._last_counts = {name: 0 for name in decoder.stats}
        self._rates = {name: 0.0 for name in decoder.stats}
        self._last_total = 0
        self._total_rate = 0.0
        if os.name == "nt":
            os.system("")  # enables ANSI escape processing in the classic Windows console
        sys.stdout.write("\x1b[?25l\x1b[2J")

    def record(self, event: BusEvent) -> None:
        self.events.append(event)

    def record_alert(self, alert: Alert) -> None:
        self.alerts[(alert.rule, alert.raised_at)] = alert
        while len(self.alerts) > 6:
            self.alerts.pop(next(iter(self.alerts)))

    def maybe_render(self) -> None:
        now = time.perf_counter()
        elapsed = max(now - self._last_render, 1e-9)
        if elapsed < self.refresh_s:
            return
        for name, stats in self.decoder.stats.items():
            self._rates[name] = (stats.frames - self._last_counts[name]) / elapsed
            self._last_counts[name] = stats.frames
        self._total_rate = (self.decoder.total_frames - self._last_total) / elapsed
        self._last_total = self.decoder.total_frames
        self._last_render = now
        sys.stdout.write("\x1b[H" + "\n".join(line + "\x1b[K" for line in self._lines()) + "\x1b[J")
        sys.stdout.flush()

    def close(self) -> None:
        sys.stdout.write("\x1b[?25h\n")
        sys.stdout.flush()

    def _lines(self) -> list[str]:
        d = self.decoder
        bus_time = _clock(d.clock) if d.clock else "--"
        lines = [
            f"{BOLD}{CYAN}{self.title}{RESET}   bus time {bus_time}   "
            f"frames {d.total_frames:,} ({self._total_rate:,.0f}/s)   {DIM}Ctrl+C to stop{RESET}",
            "",
            f"{BOLD}{'MESSAGE':<22}{'ID':<7}{'SENDER':<8}{'RATE':>9}{'AGE':>9}{'E2E ERR':>9}{'LOST':>7}  STATUS{RESET}",
        ]
        for msg in sorted(self.db.messages, key=lambda m: m.frame_id):
            stats = d.stats[msg.name]
            age = f"{(d.clock - stats.last_seen) * 1000:.0f} ms" if stats.last_seen and d.clock else "--"
            if stats.last_seen is None:
                status = f"{DIM}waiting{RESET}"
            elif stats.timed_out:
                status = f"{RED}TIMEOUT{RESET}"
            else:
                status = f"{GREEN}OK{RESET}"
            err_color = RED if stats.e2e_errors else ""
            lines.append(
                f"{msg.name:<22}0x{msg.frame_id:03X}  {'/'.join(msg.senders):<8}{self._rates[msg.name]:>6.0f} Hz"
                f"{age:>9}{err_color}{stats.e2e_errors:>9}{RESET}{stats.lost_frames:>7}  {status}"
            )

        lines += ["", f"{BOLD}DECODED SIGNALS{RESET}"]
        for msg in sorted(self.db.messages, key=lambda m: m.frame_id):
            frame = d.latest.get(msg.name)
            if frame is None:
                continue
            stale = DIM if d.stats[msg.name].timed_out else ""
            parts = []
            for name, value in frame.signals.items():
                unit = msg.get_signal_by_name(name).unit or ""
                shown = "-" if value is None else value
                parts.append(f"{name} {BOLD}{shown}{RESET}{stale}{' ' + unit if unit else ''}")
            lines.append(f"{stale}  {msg.name:<20} " + "   ".join(parts) + RESET)

        mil = d.latest.get("VCU_DiagStatus")
        mil_on = bool(mil and mil.signals.get("MalfunctionIndicator"))
        dtcs = ", ".join(f"{code} ({dtc.describe(code)})" for code in d.active_dtcs) or "none"
        lines += [
            "",
            f"{BOLD}DTCs{RESET} {RED if d.active_dtcs else GREEN}{dtcs}{RESET}   "
            f"{BOLD}MIL{RESET} {RED + 'ON' if mil_on else GREEN + 'off'}{RESET}",
            "",
            f"{BOLD}ANOMALY ALERTS{RESET} {DIM}(model-based early warning, before the ECU sets a DTC){RESET}",
        ]
        if not self.alerts:
            lines.append(f"{GREEN}  none{RESET}")
        for a in reversed(self.alerts.values()):
            if a.open:
                color = RED if a.severity == CRITICAL else YELLOW
                state = f"{color}{a.severity.upper():<9}{RESET}"
            else:
                state = f"{GREEN}{'cleared':<9}{RESET}"
            lines.append(f"  {_clock(a.raised_at)}  {state}{a.rule:<17}{a.detail}")
        lines += [
            "",
            f"{BOLD}EVENTS{RESET}",
        ]
        if not self.events:
            lines.append(f"{DIM}  (none yet){RESET}")
        for e in reversed(self.events):
            color = EVENT_COLORS.get(e.kind, "")
            lines.append(f"  {_clock(e.timestamp)}  {color}{e.kind:<15}{RESET}{e.message or '':<22}{e.detail}")
        return lines
