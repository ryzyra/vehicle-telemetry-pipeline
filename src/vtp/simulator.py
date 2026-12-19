"""CAN bus simulator: acts as the VCU, MCU, and BMS ECUs.

Every 10 ms tick the vehicle model advances, then each message whose DBC cycle
time (``GenMsgCycleTime``) is due is encoded, E2E-protected, and emitted.
"""

from __future__ import annotations

import random
import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass

import can
import cantools

from vtp import e2e
from vtp.vehicle_model import VehicleModel, VehicleState

TICK_MS = 10

PHYSICAL_FAULTS = frozenset({"battery_overheat", "motor_overtemp"})
TRANSPORT_FAULTS = frozenset({"bms_dropout", "corrupt_frames"})
FAULTS = PHYSICAL_FAULTS | TRANSPORT_FAULTS


@dataclass(frozen=True)
class Fault:
    """A fault active from ``start_s`` until ``end_s`` (simulation seconds)."""

    name: str
    start_s: float = 0.0
    end_s: float | None = None

    @classmethod
    def parse(cls, spec: str) -> Fault:
        """Parse ``name``, ``name@start`` or ``name@start-end``, e.g. ``bms_dropout@20-30``."""
        name, _, window = spec.partition("@")
        if name not in FAULTS:
            raise ValueError(f"unknown fault {name!r}; choose from {', '.join(sorted(FAULTS))}")
        if not window:
            return cls(name)
        start, _, end = window.partition("-")
        return cls(name, float(start), float(end) if end else None)

    def active(self, t: float) -> bool:
        return t >= self.start_s and (self.end_s is None or t < self.end_s)


def _vcu_dynamics(s: VehicleState) -> dict[str, float]:
    return {
        "VehicleSpeed": s.speed_kph,
        "AccelPedalPos": s.accel_pedal_pct,
        "BrakePedalPressed": int(s.brake_pedal_pct > 0),
        "GearPosition": s.gear,
    }


def _mcu_status(s: VehicleState) -> dict[str, float]:
    return {
        "MotorSpeed": s.motor_rpm,
        "MotorTorque": s.motor_torque_nm,
        "MotorTemp": s.motor_temp_c,
        "InverterTemp": s.inverter_temp_c,
    }


def _bms_pack(s: VehicleState) -> dict[str, float]:
    return {
        "PackVoltage": s.pack_voltage_v,
        "PackCurrent": s.pack_current_a,
        "StateOfCharge": s.soc * 100,
    }


def _bms_thermal(s: VehicleState) -> dict[str, float]:
    return {
        "CellTempMax": s.cell_temp_max_c,
        "CellTempMin": s.cell_temp_min_c,
        "CoolantTemp": s.coolant_temp_c,
        "CellVoltageMin": s.cell_voltage_min_v,
    }


def _vcu_diag(s: VehicleState) -> dict[str, float]:
    dtcs = s.active_dtcs
    return {
        "ActiveDTCCount": len(dtcs),
        "DTC1": dtcs[0] if len(dtcs) > 0 else 0,
        "DTC2": dtcs[1] if len(dtcs) > 1 else 0,
        "MalfunctionIndicator": int(bool(dtcs)),
    }


SIGNAL_SOURCES: dict[str, Callable[[VehicleState], dict[str, float]]] = {
    "VCU_VehicleDynamics": _vcu_dynamics,
    "MCU_MotorStatus": _mcu_status,
    "BMS_PackStatus": _bms_pack,
    "BMS_Thermal": _bms_thermal,
    "VCU_DiagStatus": _vcu_diag,
}


class Simulator:
    def __init__(
        self,
        db: cantools.database.can.Database,
        seed: int = 0,
        faults: Iterable[Fault] = (),
        corrupt_rate: float = 0.02,
        initial_soc: float = 0.8,
    ):
        self.model = VehicleModel(seed=seed, initial_soc=initial_soc)
        self.faults = list(faults)
        self.corrupt_rate = corrupt_rate
        self._rng = random.Random(seed + 1)
        self._messages = [m for m in sorted(db.messages, key=lambda m: m.frame_id) if m.name in SIGNAL_SOURCES]
        for msg in self._messages:
            if not msg.cycle_time or msg.cycle_time % TICK_MS:
                raise ValueError(f"{msg.name}: cycle time must be a multiple of {TICK_MS} ms")
        self._counters = {m.frame_id: 0 for m in self._messages}
        self.time_s = 0.0

    def active_faults(self) -> frozenset[str]:
        return frozenset(f.name for f in self.faults if f.active(self.time_s))

    def frames(self, duration_s: float | None = None, t0: float = 0.0) -> Iterator[can.Message]:
        """Yield frames in bus order; timestamps are ``t0`` + simulation time."""
        tick_ms = 0
        while duration_s is None or tick_ms < duration_s * 1000:
            self.time_s = tick_ms / 1000
            faults = self.active_faults()
            self.model.step(TICK_MS / 1000, faults & PHYSICAL_FAULTS)
            for msg in self._messages:
                if tick_ms % msg.cycle_time:
                    continue
                if "bms_dropout" in faults and "BMS" in msg.senders:
                    continue
                yield self._build_frame(msg, faults, t0 + self.time_s)
            tick_ms += TICK_MS

    def _build_frame(self, msg: cantools.database.can.Message, faults: frozenset[str], timestamp: float) -> can.Message:
        values = SIGNAL_SOURCES[msg.name](self.model.state)
        values["AliveCounter"] = 0
        values["Checksum"] = 0
        for signal in msg.signals:
            low = signal.minimum if signal.minimum is not None else float("-inf")
            high = signal.maximum if signal.maximum is not None else float("inf")
            values[signal.name] = min(max(values[signal.name], low), high)

        data = bytearray(msg.encode(values))
        counter = self._counters[msg.frame_id]
        self._counters[msg.frame_id] = (counter + 1) % e2e.COUNTER_MODULO
        e2e.protect(msg.frame_id, data, counter)

        if "corrupt_frames" in faults and self._rng.random() < self.corrupt_rate:
            # Simulate EMI flipping a bit in the payload after the CRC was computed.
            bit = self._rng.randrange(e2e.COUNTER_BYTE * 8)
            data[bit // 8] ^= 1 << (bit % 8)

        return can.Message(timestamp=timestamp, arbitration_id=msg.frame_id, data=data, is_extended_id=False)


def run(
    sim: Simulator,
    sinks: Iterable[Callable[[can.Message], None]],
    duration_s: float | None = None,
    time_scale: float = 1.0,
) -> int:
    """Pace frames to wall-clock time (``time_scale`` 0 = as fast as possible) and hand them to sinks."""
    sinks = list(sinks)
    t0 = time.time()
    start = time.perf_counter()
    count = 0
    for frame in sim.frames(duration_s, t0=t0):
        if time_scale > 0:
            delay = start + (frame.timestamp - t0) / time_scale - time.perf_counter()
            if delay > 0:
                time.sleep(delay)
        for sink in sinks:
            sink(frame)
        count += 1
    return count
