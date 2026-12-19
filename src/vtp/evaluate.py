"""Offline evaluation of the anomaly detectors on seeded simulated drives.

Each drive runs the real pipeline code: simulator, then decoder, then gateway batcher (10 Hz
samples, 1 s batches), then :class:`~vtp.anomaly.AnomalyDetector`, as fast as the CPU allows.
Drives without faults measure false alarms. Each fault scenario starts at a random time and
measures detection, attribution (the right rule fired), time to detect, and lead time over
the vehicle's own DTC.
"""

from __future__ import annotations

import math
import random
import statistics
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field

from vtp import load_dbc
from vtp.anomaly import (
    Alert,
    AnomalyDetector,
    BatteryHotspot,
    CommLoss,
    E2EErrors,
    LevelRule,
    MotorCooling,
    MotorThermalModel,
)
from vtp.decoder import TelemetryDecoder
from vtp.gateway import Batcher
from vtp.simulator import Fault, Simulator
from vtp.vehicle_model import BATTERY_OVERTEMP, MOTOR_OVERTEMP

# Scenario -> the rule that should catch it.
EXPECTED_RULE = {
    "battery_overheat": "battery_hotspot",
    "motor_overtemp": "motor_cooling",
    "bms_dropout": "comm_loss",
    "corrupt_frames": "e2e_errors",
}
SCENARIOS = ("none", *EXPECTED_RULE)
DTC_FOR_FAULT = {"battery_overheat": "P0A7E", "motor_overtemp": "P0A2F"}
# Baseline: a plain threshold at 80% of the DTC limit on the signal the DTC watches.
NAIVE_FRACTION = 0.8
NAIVE_SIGNAL = {
    "battery_overheat": ("BMS_Thermal", "CellTempMax", BATTERY_OVERTEMP[0]),
    "motor_overtemp": ("MCU_MotorStatus", "MotorTemp", MOTOR_OVERTEMP[0]),
}


@dataclass
class DriveResult:
    seed: int
    scenario: str
    duration_s: float
    fault_start: float | None
    alerts: list[Alert]
    dtc_set: dict[str, float] = field(default_factory=dict)
    peak_metric: dict[str, float] = field(default_factory=dict)
    # First time each naive baseline threshold (NAIVE_FRACTION of a DTC limit) was crossed.
    naive_at: dict[str, float] = field(default_factory=dict)

    def first_alert(self, rule: str) -> Alert | None:
        return next((a for a in self.alerts if a.rule == rule), None)


def run_drive(
    seed: int,
    duration_s: float,
    scenario: str = "none",
    fault_start: float | None = None,
    model_error: float = 1.0,
) -> DriveResult:
    """Run one drive. ``model_error`` scales the motor model's cooling conductance away from the true value."""
    db = load_dbc()
    faults = []
    if scenario != "none":
        end = f"-{fault_start + 10}" if scenario == "bms_dropout" else ""
        faults.append(Fault.parse(f"{scenario}@{fault_start}{end}"))
    sim = Simulator(db, seed=seed, faults=faults)
    decoder, batcher = TelemetryDecoder(db), Batcher(f"SIM-{seed}")
    rules = [
        BatteryHotspot(),
        MotorCooling(MotorThermalModel(cooling=MotorThermalModel.cooling * model_error)),
        CommLoss(),
        E2EErrors(),
    ]
    detector = AnomalyDetector(batcher.vehicle_id, rules)

    result = DriveResult(seed, scenario, duration_s, fault_start, [])
    by_key: dict[tuple[str, float], Alert] = {}
    seq = 0

    def handle(batch: dict | None) -> None:
        nonlocal seq
        if not batch:
            return
        seq += 1
        for alert in detector.process_batch({"seq": seq, **batch}) or ():
            by_key[(alert.rule, alert.raised_at)] = alert
        for event in batch["events"]:
            if event["kind"] == "dtc_set":
                result.dtc_set.setdefault(event["detail"].split()[0], event["ts"])
        for sample in batch["samples"]:
            for fault, (msg, signal, limit) in NAIVE_SIGNAL.items():
                if fault in result.naive_at or sample["msg"] != msg:
                    continue
                value = sample["signals"].get(signal)
                if isinstance(value, (int, float)) and value >= NAIVE_FRACTION * limit:
                    result.naive_at[fault] = sample["ts"]

    for frame in sim.frames(duration_s):
        for r in decoder.process(frame):
            handle(batcher.add(r))
    handle(batcher.flush())
    result.alerts = sorted(by_key.values(), key=lambda a: a.raised_at)
    result.peak_metric = {r.name: r.peak for r in rules if isinstance(r, LevelRule) and r.peak > -math.inf}
    return result


def _run(args: tuple) -> DriveResult:
    return run_drive(*args)


def plan(drives: int, duration_s: float, seed: int = 0, model_error: float = 1.0) -> list[tuple]:
    """A balanced mix of scenarios with seeded drive cycles and fault onsets."""
    rng = random.Random(seed)
    jobs = []
    for i in range(drives):
        scenario = SCENARIOS[i % len(SCENARIOS)]
        start = None if scenario == "none" else round(rng.uniform(30, max(31, duration_s / 3)), 1)
        jobs.append((rng.randrange(1_000_000), duration_s, scenario, start, model_error))
    return jobs


def run_all(jobs: list[tuple], workers: int | None = None) -> list[DriveResult]:
    if workers == 1:
        return [_run(j) for j in jobs]
    with ProcessPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(_run, jobs))


@dataclass
class ScenarioReport:
    scenario: str
    drives: int = 0
    detected: int = 0
    misattributed: int = 0
    detect_s: list[float] = field(default_factory=list)
    lead_s: list[float] = field(default_factory=list)
    naive_lead_s: list[float] = field(default_factory=list)
    dtc_drives: int = 0


@dataclass
class Report:
    scenarios: dict[str, ScenarioReport]
    false_alarms: int
    nominal_hours: float
    false_alarm_rules: Counter
    nominal_peaks: dict[str, float]
    naive_false_alarms: int = 0

    @property
    def false_alarms_per_hour(self) -> float:
        return self.false_alarms / self.nominal_hours if self.nominal_hours else 0.0


def summarize(results: list[DriveResult]) -> Report:
    scenarios: dict[str, ScenarioReport] = {}
    false_alarms, nominal_s = 0, 0.0
    fa_rules: Counter = Counter()
    nominal_peaks: dict[str, float] = {}
    naive_fa = 0
    for r in results:
        # Alerts before the fault starts, and every alert on a healthy drive, are false alarms.
        healthy_until = r.duration_s if r.fault_start is None else r.fault_start
        nominal_s += healthy_until
        early = [a for a in r.alerts if a.raised_at < healthy_until]
        false_alarms += len(early)
        fa_rules.update(a.rule for a in early)
        naive_fa += sum(ts < healthy_until for ts in r.naive_at.values())
        if r.scenario == "none":
            for k, v in r.peak_metric.items():
                nominal_peaks[k] = max(nominal_peaks.get(k, v), v)
            continue

        rep = scenarios.setdefault(r.scenario, ScenarioReport(r.scenario))
        rep.drives += 1
        expected = EXPECTED_RULE[r.scenario]
        after = [a for a in r.alerts if a.raised_at >= r.fault_start]
        hit = next((a for a in after if a.rule == expected), None)
        rep.misattributed += sum(a.rule != expected for a in after)
        dtc = DTC_FOR_FAULT.get(r.scenario)
        if dtc and dtc in r.dtc_set and r.scenario in r.naive_at:
            rep.naive_lead_s.append(r.dtc_set[dtc] - r.naive_at[r.scenario])
        if hit is None:
            continue
        rep.detected += 1
        rep.detect_s.append(hit.raised_at - r.fault_start)
        if dtc and dtc in r.dtc_set:
            rep.dtc_drives += 1
            rep.lead_s.append(r.dtc_set[dtc] - hit.raised_at)
    return Report(scenarios, false_alarms, nominal_s / 3600, fa_rules, nominal_peaks, naive_fa)


def _fmt(values: list[float], fn) -> str:
    return f"{fn(values):.0f} s" if values else "n/a"


def render(report: Report) -> str:
    lines = [
        "| Fault injected | Expected alert | Detected | Wrong-rule alerts | Time to detect (median / max) "
        f"| Warning before DTC (median / min) | Naive {NAIVE_FRACTION:.0%}-of-limit threshold (median) |",
        "|---|---|---|---|---|---|---|",
    ]
    for name in EXPECTED_RULE:
        rep = report.scenarios.get(name)
        if rep is None:
            continue
        if name in DTC_FOR_FAULT:
            lead = f"{_fmt(rep.lead_s, statistics.median)} / {_fmt(rep.lead_s, min)}"
            naive = _fmt(rep.naive_lead_s, statistics.median)
        else:
            lead = naive = "no DTC"
        detect = f"{statistics.median(rep.detect_s):.1f} s / {max(rep.detect_s):.1f} s" if rep.detect_s else "n/a"
        lines.append(
            f"| `{name}` | `{EXPECTED_RULE[name]}` | {rep.detected}/{rep.drives} | {rep.misattributed} "
            f"| {detect} | {lead} | {naive} |"
        )
    peaks = ", ".join(f"{k} {v:.1f}" for k, v in sorted(report.nominal_peaks.items()))
    fa = ", ".join(f"{k} {n}" for k, n in report.false_alarm_rules.items()) or "none"
    lines += [
        "",
        f"False alarms: **{report.false_alarms}** in {report.nominal_hours:.1f} h of healthy driving "
        f"({report.false_alarms_per_hour:.2f}/h; by rule: {fa}). "
        f"The naive threshold baseline: **{report.naive_false_alarms}**.  ",
        f"Worst healthy-drive detector metric: {peaks} "
        f"(warning at battery_hotspot {BatteryHotspot.warn_at:g}, motor_cooling {MotorCooling.warn_at:g}).",
    ]
    return "\n".join(lines)
