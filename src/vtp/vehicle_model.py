"""Lumped-parameter EV model: driver, longitudinal dynamics, battery, and thermals.

The goal is plausible, internally consistent telemetry (speed, torque, current,
SOC, and temperatures all move together) rather than high-fidelity physics.
"""

from __future__ import annotations

import math
import random
from dataclasses import dataclass, field

from vtp.dtc import encode_dtc

# Vehicle
MASS_KG = 2100.0
WHEEL_RADIUS_M = 0.36
GEAR_RATIO = 9.05
DRIVETRAIN_EFF = 0.97
CD_A_M2 = 0.55
AIR_DENSITY = 1.2
ROLLING_RESISTANCE = 0.011
G = 9.81

# Motor / inverter
MOTOR_TORQUE_MAX_NM = 420.0
MOTOR_POWER_MAX_W = 160_000.0
REGEN_TORQUE_MAX_NM = 150.0
REGEN_MIN_SPEED_MPS = 1.5
MOTOR_EFF = 0.92
MAX_BRAKE_FORCE_N = 0.9 * MASS_KG * G
AUX_LOAD_W = 600.0

# Battery: 96s pack, ~80 kWh
SERIES_CELLS = 96
CAPACITY_AH = 210.0
PACK_RESISTANCE_OHM = 0.1

# Thermal
BATTERY_HEAT_CAPACITY = 40_000.0  # J/K
BATTERY_COOLING = 150.0  # W/K
HOTSPOT_HEAT_CAPACITY = 4_000.0
HOTSPOT_FAULT_HEAT_W = 3_000.0
HOTSPOT_COOLING = 50.0
MOTOR_HEAT_CAPACITY = 4_000.0
MOTOR_COOLING = 120.0
MOTOR_COOLING_FAULT = 45.0
MOTOR_FAULT_HEAT_W = 6_500.0
MOTOR_LOSS_FRACTION = 0.08

# Diagnostics: (set threshold, clear threshold, torque derate factor)
BATTERY_OVERTEMP = (60.0, 55.0, 0.5)
MOTOR_OVERTEMP = (150.0, 140.0, 0.3)
DTC_BATTERY_OVERTEMP = encode_dtc("P0A7E")
DTC_MOTOR_OVERTEMP = encode_dtc("P0A2F")

GEAR_P, GEAR_R, GEAR_N, GEAR_D = range(4)


def _clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


@dataclass
class Driver:
    """Scripted driver cycling through park -> accelerate -> cruise -> brake -> stop."""

    rng: random.Random
    phase: str = "park"
    phase_time: float = 0.0
    phase_duration: float = 2.0
    target_kph: float = 0.0
    brake_pct: float = 0.0

    def command(self, speed_kph: float, dt: float) -> tuple[int, float, float]:
        """Return (gear, accel pedal %, brake pedal %)."""
        self.phase_time += dt

        if self.phase in ("park", "stop") and self.phase_time >= self.phase_duration:
            self._enter("accelerate", target=self.rng.uniform(30, 120))
        elif self.phase == "accelerate" and speed_kph >= self.target_kph - 1.0:
            self._enter("cruise", duration=self.rng.uniform(10, 40))
        elif self.phase == "cruise" and self.phase_time >= self.phase_duration:
            self._enter("brake")
            self.brake_pct = self.rng.uniform(15, 45)
        elif self.phase == "brake" and speed_kph < 0.5:
            self._enter("stop", duration=self.rng.uniform(3, 8))

        if self.phase == "park":
            return GEAR_P, 0.0, 0.0
        if self.phase == "accelerate":
            return GEAR_D, _clamp(35 + 3 * (self.target_kph - speed_kph), 0, 100), 0.0
        if self.phase == "cruise":
            return GEAR_D, _clamp(12 + 6 * (self.target_kph - speed_kph), 0, 100), 0.0
        if self.phase == "brake":
            return GEAR_D, 0.0, self.brake_pct
        return GEAR_D, 0.0, 30.0

    def _enter(self, phase: str, target: float | None = None, duration: float = 0.0) -> None:
        self.phase = phase
        self.phase_time = 0.0
        self.phase_duration = duration
        if target is not None:
            self.target_kph = target


@dataclass
class VehicleState:
    speed_mps: float = 0.0
    gear: int = GEAR_P
    accel_pedal_pct: float = 0.0
    brake_pedal_pct: float = 0.0
    motor_torque_nm: float = 0.0
    motor_omega: float = 0.0
    pack_voltage_v: float = 0.0
    pack_current_a: float = 0.0
    soc: float = 0.8
    battery_temp_c: float = 25.0
    hotspot_delta_c: float = 0.0
    motor_temp_c: float = 25.0
    inverter_temp_c: float = 25.0
    coolant_temp_c: float = 25.0
    active_dtcs: list[int] = field(default_factory=list)

    @property
    def speed_kph(self) -> float:
        return self.speed_mps * 3.6

    @property
    def motor_rpm(self) -> float:
        return self.motor_omega * 60.0 / (2 * math.pi)

    @property
    def cell_temp_max_c(self) -> float:
        return self.battery_temp_c + 1.0 + self.hotspot_delta_c

    @property
    def cell_temp_min_c(self) -> float:
        return self.battery_temp_c - 1.0

    @property
    def cell_voltage_min_v(self) -> float:
        return self.pack_voltage_v / SERIES_CELLS - 0.015


class VehicleModel:
    """Advances the vehicle state in fixed time steps.

    ``faults`` passed to :meth:`step` are physical faults:
    ``battery_overheat`` (a cell module heats up) and
    ``motor_overtemp`` (motor coolant loop failure).
    """

    def __init__(self, seed: int = 0, initial_soc: float = 0.8, ambient_c: float = 25.0):
        self.ambient_c = ambient_c
        self.driver = Driver(random.Random(seed))
        self.state = VehicleState(
            soc=initial_soc,
            battery_temp_c=ambient_c,
            motor_temp_c=ambient_c,
            inverter_temp_c=ambient_c,
            coolant_temp_c=ambient_c,
        )
        self.state.pack_voltage_v = self._open_circuit_voltage()

    def step(self, dt: float, faults: frozenset[str] | set[str] = frozenset()) -> VehicleState:
        s = self.state
        s.gear, s.accel_pedal_pct, s.brake_pedal_pct = self.driver.command(s.speed_kph, dt)

        derate = self._torque_derate()
        s.motor_omega = s.speed_mps / WHEEL_RADIUS_M * GEAR_RATIO

        drive_torque = s.accel_pedal_pct / 100.0 * MOTOR_TORQUE_MAX_NM * derate
        if s.motor_omega > 1.0:
            drive_torque = min(drive_torque, MOTOR_POWER_MAX_W * derate / s.motor_omega)

        brake_force = s.brake_pedal_pct / 100.0 * MAX_BRAKE_FORCE_N
        regen_torque = 0.0
        if brake_force > 0 and s.speed_mps > REGEN_MIN_SPEED_MPS:
            max_regen_force = REGEN_TORQUE_MAX_NM * GEAR_RATIO / WHEEL_RADIUS_M
            regen_force = min(brake_force, max_regen_force)
            regen_torque = -regen_force * WHEEL_RADIUS_M / GEAR_RATIO
            brake_force -= regen_force

        s.motor_torque_nm = drive_torque + regen_torque if s.gear == GEAR_D else 0.0
        self._longitudinal(dt, brake_force)
        self._electrical(dt)
        self._thermal(dt, faults)
        self._diagnostics()
        return s

    def _longitudinal(self, dt: float, friction_brake_force: float) -> None:
        s = self.state
        traction = s.motor_torque_nm * GEAR_RATIO / WHEEL_RADIUS_M * DRIVETRAIN_EFF
        resist = 0.5 * AIR_DENSITY * CD_A_M2 * s.speed_mps**2
        if s.speed_mps > 0:
            resist += MASS_KG * G * ROLLING_RESISTANCE + friction_brake_force
        s.speed_mps = max(0.0, s.speed_mps + (traction - resist) / MASS_KG * dt)

    def _electrical(self, dt: float) -> None:
        s = self.state
        mech_power = s.motor_torque_nm * s.motor_omega
        elec_power = (mech_power / MOTOR_EFF if mech_power >= 0 else mech_power * MOTOR_EFF) + AUX_LOAD_W

        ocv = self._open_circuit_voltage()
        # Solve P = I * (OCV - I*R) for the pack current.
        disc = max(ocv**2 - 4 * PACK_RESISTANCE_OHM * elec_power, 0.0)
        s.pack_current_a = (ocv - math.sqrt(disc)) / (2 * PACK_RESISTANCE_OHM)
        s.pack_voltage_v = ocv - s.pack_current_a * PACK_RESISTANCE_OHM
        s.soc = _clamp(s.soc - s.pack_current_a * dt / (CAPACITY_AH * 3600), 0.0, 1.0)

    def _thermal(self, dt: float, faults: frozenset[str] | set[str]) -> None:
        s = self.state
        battery_heat = s.pack_current_a**2 * PACK_RESISTANCE_OHM
        battery_cooling = BATTERY_COOLING * (s.battery_temp_c - s.coolant_temp_c)
        s.battery_temp_c += (battery_heat - battery_cooling) / BATTERY_HEAT_CAPACITY * dt

        hotspot_heat = HOTSPOT_FAULT_HEAT_W if "battery_overheat" in faults else 0.0
        s.hotspot_delta_c += (hotspot_heat - HOTSPOT_COOLING * s.hotspot_delta_c) / HOTSPOT_HEAT_CAPACITY * dt

        motor_loss = abs(s.motor_torque_nm * s.motor_omega) * MOTOR_LOSS_FRACTION
        motor_cooling = MOTOR_COOLING
        if "motor_overtemp" in faults:
            motor_loss += MOTOR_FAULT_HEAT_W
            motor_cooling = MOTOR_COOLING_FAULT
        s.motor_temp_c += (motor_loss - motor_cooling * (s.motor_temp_c - s.coolant_temp_c)) / MOTOR_HEAT_CAPACITY * dt

        inverter_target = s.coolant_temp_c + 0.25 * abs(s.pack_current_a * s.pack_voltage_v) / 1000
        s.inverter_temp_c += (inverter_target - s.inverter_temp_c) * dt / 20.0
        s.coolant_temp_c = (
            self.ambient_c + 0.15 * (s.battery_temp_c - self.ambient_c) + 0.05 * (s.motor_temp_c - self.ambient_c)
        )

    def _diagnostics(self) -> None:
        s = self.state
        self._update_dtc(DTC_BATTERY_OVERTEMP, s.cell_temp_max_c, BATTERY_OVERTEMP)
        self._update_dtc(DTC_MOTOR_OVERTEMP, s.motor_temp_c, MOTOR_OVERTEMP)

    def _update_dtc(self, dtc: int, value: float, limits: tuple[float, float, float]) -> None:
        set_at, clear_at, _ = limits
        active = self.state.active_dtcs
        if value > set_at and dtc not in active:
            active.append(dtc)
        elif value < clear_at and dtc in active:
            active.remove(dtc)

    def _torque_derate(self) -> float:
        derate = 1.0
        if DTC_BATTERY_OVERTEMP in self.state.active_dtcs:
            derate = min(derate, BATTERY_OVERTEMP[2])
        if DTC_MOTOR_OVERTEMP in self.state.active_dtcs:
            derate = min(derate, MOTOR_OVERTEMP[2])
        return derate

    def _open_circuit_voltage(self) -> float:
        return SERIES_CELLS * (3.0 + 1.2 * self.state.soc)
