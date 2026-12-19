"""Telematics-side decoder: raw CAN frames -> validated, named physical signals.

The decoder is driven purely by frame timestamps ("bus time"), so the same
logic works for live buses and for replaying recorded logs.
"""

from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass

import can
import cantools
from cantools.database.namedsignalvalue import NamedSignalValue

from vtp import dtc
from vtp.e2e import E2EChecker, E2EStatus

E2E_SIGNALS = frozenset({"AliveCounter", "Checksum"})
DTC_SIGNALS = frozenset({"DTC1", "DTC2"})
DIAG_MESSAGE = "VCU_DiagStatus"

SignalValue = float | int | str | None


@dataclass
class DecodedFrame:
    timestamp: float
    frame_id: int
    message: str
    signals: dict[str, SignalValue]

    def to_dict(self) -> dict:
        return {
            "type": "frame",
            "ts": round(self.timestamp, 6),
            "id": f"0x{self.frame_id:03X}",
            "msg": self.message,
            "signals": self.signals,
        }


@dataclass
class BusEvent:
    timestamp: float
    kind: str
    message: str | None
    detail: str

    def to_dict(self) -> dict:
        return {
            "type": "event",
            "ts": round(self.timestamp, 6),
            "kind": self.kind,
            "msg": self.message,
            "detail": self.detail,
        }


@dataclass
class MessageStats:
    frames: int = 0
    e2e_errors: int = 0
    lost_frames: int = 0
    last_seen: float | None = None
    timed_out: bool = False


def _decimals(scale: float) -> int:
    return max(0, -math.floor(math.log10(scale))) if 0 < scale < 1 else 0


class TelemetryDecoder:
    def __init__(self, db: cantools.database.can.Database, timeout_factor: float = 3.0):
        self.timeout_factor = timeout_factor
        self._by_id = {m.frame_id: m for m in db.messages}
        self._decimals = {m.name: {s.name: _decimals(s.scale) for s in m.signals} for m in db.messages}
        self._e2e = E2EChecker()
        self._unknown_ids: set[int] = set()
        self.stats = {m.name: MessageStats() for m in db.messages}
        self.latest: dict[str, DecodedFrame] = {}
        self.active_dtcs: list[str] = []
        self.total_frames = 0
        self.unknown_frames = 0
        self.clock: float | None = None

    def process(self, msg: can.Message) -> list[DecodedFrame | BusEvent]:
        self.total_frames += 1
        ts = msg.timestamp
        self.clock = ts if self.clock is None else max(self.clock, ts)
        out: list[DecodedFrame | BusEvent] = list(self.check_timeouts(self.clock))

        spec = self._by_id.get(msg.arbitration_id)
        if spec is None:
            self.unknown_frames += 1
            if msg.arbitration_id not in self._unknown_ids:
                self._unknown_ids.add(msg.arbitration_id)
                out.append(BusEvent(ts, "unknown_id", None, f"frame ID 0x{msg.arbitration_id:03X} not in DBC"))
            return out

        stats = self.stats[spec.name]
        result = self._e2e.check(spec.frame_id, msg.data)
        if not result.valid:
            stats.e2e_errors += 1
            reason = "CRC mismatch" if result.status is E2EStatus.CHECKSUM_ERROR else "repeated alive counter"
            out.append(BusEvent(ts, result.status.value, spec.name, f"frame dropped: {reason}"))
            return out

        if stats.timed_out:
            stats.timed_out = False
            out.append(BusEvent(ts, "recovered", spec.name, "communication restored"))
        stats.frames += 1
        stats.last_seen = ts

        frame = DecodedFrame(ts, spec.frame_id, spec.name, self._decode(spec, msg.data))
        self.latest[spec.name] = frame
        out.append(frame)

        if result.status is E2EStatus.COUNTER_JUMP:
            stats.lost_frames += result.lost_frames
            out.append(BusEvent(ts, "counter_jump", spec.name, f"{result.lost_frames} frame(s) lost"))
        if spec.name == DIAG_MESSAGE:
            out.extend(self._track_dtcs(frame))
        return out

    def check_timeouts(self, now: float) -> Iterable[BusEvent]:
        """Flag messages that have missed ``timeout_factor`` consecutive cycles."""
        for frame_id, spec in self._by_id.items():
            stats = self.stats[spec.name]
            if not spec.cycle_time or stats.last_seen is None or stats.timed_out:
                continue
            silent_ms = (now - stats.last_seen) * 1000
            # Half a cycle of tolerance absorbs scheduling jitter on the sender.
            if silent_ms > spec.cycle_time * (self.timeout_factor + 0.5):
                stats.timed_out = True
                self._e2e.reset(frame_id)
                senders = "/".join(spec.senders) or "sender"
                yield BusEvent(
                    now,
                    "timeout",
                    spec.name,
                    f"no frame for {silent_ms:.0f} ms (cycle {spec.cycle_time} ms): lost communication with {senders}",
                )

    def _decode(self, spec: cantools.database.can.Message, data: bytes) -> dict[str, SignalValue]:
        decimals = self._decimals[spec.name]
        signals: dict[str, SignalValue] = {}
        for name, value in spec.decode(data, decode_choices=True).items():
            if name in E2E_SIGNALS:
                continue
            if name in DTC_SIGNALS:
                signals[name] = dtc.decode_dtc(int(value)) if value else None
            elif isinstance(value, NamedSignalValue):
                signals[name] = value.name
            elif isinstance(value, float):
                signals[name] = round(value, decimals[name])
            else:
                signals[name] = value
        return signals

    def _track_dtcs(self, frame: DecodedFrame) -> list[BusEvent]:
        current = [frame.signals[s] for s in sorted(DTC_SIGNALS) if frame.signals.get(s)]
        events = [
            BusEvent(frame.timestamp, "dtc_set", frame.message, f"{code} {dtc.describe(code)}")
            for code in current
            if code not in self.active_dtcs
        ]
        events += [
            BusEvent(frame.timestamp, "dtc_cleared", frame.message, f"{code} {dtc.describe(code)}")
            for code in self.active_dtcs
            if code not in current
        ]
        self.active_dtcs = current
        return events

    def summary(self) -> dict:
        return {
            "frames": self.total_frames,
            "unknown_frames": self.unknown_frames,
            "e2e_errors": sum(s.e2e_errors for s in self.stats.values()),
            "lost_frames": sum(s.lost_frames for s in self.stats.values()),
            "active_dtcs": self.active_dtcs,
            "per_message": {
                name: {"frames": s.frames, "e2e_errors": s.e2e_errors, "lost_frames": s.lost_frames}
                for name, s in self.stats.items()
            },
        }
