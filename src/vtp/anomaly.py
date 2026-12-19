"""Streaming, explainable anomaly detection on decoded vehicle telemetry.

Each vehicle gets an :class:`AnomalyDetector` holding a few small rules. Rules see samples and
bus events in bus-time order and raise, escalate, and clear :class:`Alert` objects with
hysteresis. Every alert carries the metric that fired and a human-readable reason. The
same code runs on gateway batches (the cloud ``vtp detect`` service), on live decoder
output (``vtp demo``), and offline (``vtp evaluate``).

Rules:

``battery_hotspot``
    The spread between the hottest and coldest cell. A healthy liquid-cooled pack stays within
    a few degrees, while a failing module or cooling plate opens the spread long before any
    single cell reaches the over-temperature DTC.
``motor_cooling``
    Physics-informed residual. A first-order thermal model predicts motor temperature from the
    measured torque, speed, and coolant temperature. If the motor runs hotter than the model
    allows, heat is not leaving it, which means the cooling loop has failed. This happens even
    while the absolute temperature still looks normal.
``comm_loss``
    One or more CAN messages timed out, so an ECU has stopped talking.
``e2e_errors``
    The rate of CRC and alive-counter failures. This points to a wiring or EMI problem, or to
    an ECU that is failing.
"""

from __future__ import annotations

import math
import re
from collections import deque
from collections.abc import Callable, Iterable
from dataclasses import asdict, dataclass, replace

from vtp.decoder import BusEvent, DecodedFrame
from vtp.vehicle_model import (
    MOTOR_COOLING,
    MOTOR_HEAT_CAPACITY,
    MOTOR_LOSS_FRACTION,
)

WARNING, CRITICAL = "warning", "critical"
SEVERITY_RANK = {WARNING: 1, CRITICAL: 2}
E2E_ERROR_KINDS = frozenset({"checksum_error", "counter_jump", "repeated"})
# A silence longer than this between batches is a data gap: windowed state restarts.
MAX_GAP_S = 2.5


@dataclass
class Alert:
    vehicle_id: str
    rule: str
    severity: str
    raised_at: float
    value: float
    detail: str
    dtc: str | None = None
    cleared_at: float | None = None
    updated_at: float = 0.0

    @property
    def open(self) -> bool:
        return self.cleared_at is None

    def to_dict(self) -> dict:
        return asdict(self)


class Rule:
    name = "rule"
    dtc: str | None = None
    unit = ""

    def __init__(self) -> None:
        self.vehicle_id = ""
        self.alert: Alert | None = None
        self._changes: list[Alert] = []

    def on_sample(self, ts: float, msg: str, signals: dict) -> None:
        pass

    def on_event(self, ts: float, kind: str, msg: str | None, detail: str) -> None:
        pass

    def tick(self, ts: float) -> None:
        """Bus time advanced to ``ts`` (end of a batch) without necessarily any data for this rule."""

    def reset(self) -> None:
        """Forget windowed state after a data gap; an open alert stays open."""

    def restore(self, alert: Alert) -> None:
        """Adopt an alert that was still open when the service last stopped."""
        self.alert = replace(alert)

    def take_changes(self) -> list[Alert]:
        changes, self._changes = self._changes, []
        return changes

    def _raise(self, ts: float, severity: str, value: float, detail: str) -> None:
        self.alert = Alert(self.vehicle_id, self.name, severity, ts, value, detail, self.dtc, updated_at=ts)
        self._changes.append(replace(self.alert))

    def _update(self, ts: float, **fields) -> None:
        assert self.alert is not None
        for key, val in fields.items():
            setattr(self.alert, key, val)
        self.alert.updated_at = ts
        self._changes.append(replace(self.alert))

    def _clear(self, ts: float) -> None:
        self._update(ts, cleared_at=ts)
        self.alert = None


class LevelRule(Rule):
    """Raise when a metric stays at or above ``warn_at`` for ``sustain_s``. Escalate to critical
    at ``critical_at``. Clear once it stays below ``clear_below`` for ``clear_sustain_s``.

    The gap between ``warn_at`` and ``clear_below`` (hysteresis), plus the sustain times, stops
    a metric that hovers near the threshold from flapping.
    """

    warn_at = 1.0
    critical_at = math.inf
    clear_below = 0.5
    sustain_s = 0.0
    clear_sustain_s = 0.0

    def __init__(self) -> None:
        super().__init__()
        self._above_since: float | None = None
        self._below_since: float | None = None
        self._alert_peak = self._reported_peak = -math.inf
        self._hold_clear_until = -math.inf
        self.peak = -math.inf

    def reset(self) -> None:
        self._above_since = self._below_since = None

    def restore(self, alert: Alert) -> None:
        super().restore(alert)
        # Keep the stored worst value: a fresh detector's first readings must not overwrite it.
        self._alert_peak = self._reported_peak = alert.value

    def hold_clear(self, until: float) -> None:
        """Don't clear before ``until``: the metric is not trustworthy yet (e.g. a model warming up)."""
        self._hold_clear_until = until

    def describe(self, value: float) -> str:
        return f"{self.name} = {value:.1f}"

    def update(self, ts: float, value: float, reported: float | None = None) -> None:
        """``value`` is compared with the thresholds; ``reported`` (default ``value``) is stored on the alert."""
        shown = value if reported is None else reported
        if value > self.peak:
            self.peak = value
        if self.alert is None:
            if value < self.warn_at:
                self._above_since = None
                return
            if self._above_since is None:
                self._above_since = ts
            if ts - self._above_since >= self.sustain_s:
                self._above_since = self._below_since = None
                self._alert_peak = self._reported_peak = value
                self._raise(ts, CRITICAL if value >= self.critical_at else WARNING, shown, self.describe(shown))
            return

        if value >= self.critical_at and self.alert.severity != CRITICAL:
            self._alert_peak = self._reported_peak = max(self._alert_peak, value)
            self._update(ts, severity=CRITICAL, value=shown, detail=self.describe(shown))
        elif value > self._alert_peak:
            # Keep the worst point; persist it only when it has grown by another warn_at, so an
            # escalating alert stays current without writing every new maximum.
            self._alert_peak = value
            self.alert.value = shown
            self.alert.detail = self.describe(shown)
            if value - self._reported_peak >= self.warn_at:
                self._reported_peak = value
                self._update(ts)

        if value >= self.clear_below or ts < self._hold_clear_until:
            self._below_since = None
            return
        if self._below_since is None:
            self._below_since = ts
        if ts - self._below_since >= self.clear_sustain_s:
            self._below_since = None
            self._clear(ts)


class BatteryHotspot(LevelRule):
    name = "battery_hotspot"
    dtc = "P0A7E"
    unit = "°C"
    warn_at = 6.0
    critical_at = 15.0
    clear_below = 4.0
    sustain_s = 2.0
    clear_sustain_s = 10.0

    def __init__(self) -> None:
        super().__init__()
        self._max = self._min = 0.0

    def describe(self, value: float) -> str:
        return (
            f"cell temperature spread {value:.0f} °C (max {self._max:.0f} °C, min {self._min:.0f} °C); "
            "healthy pack stays within 3 °C. Suspect module or cooling-plate fault"
        )

    def on_sample(self, ts: float, msg: str, signals: dict) -> None:
        if msg != "BMS_Thermal":
            return
        tmax, tmin = signals.get("CellTempMax"), signals.get("CellTempMin")
        if isinstance(tmax, (int, float)) and isinstance(tmin, (int, float)):
            self._max, self._min = tmax, tmin
            self.update(ts, tmax - tmin)


@dataclass(frozen=True)
class MotorThermalModel:
    """Nominal first-order motor thermal model: ``C dT/dt = k_loss·|τω| - k_cool·(T - T_coolant)``.

    The defaults are the nominal design values: heat capacity in J/K, cooling conductance in W/K,
    and the fraction of shaft power lost as heat. Real units differ from nominal (cooling
    conductance in particular drifts with coolant flow and fouling), so :class:`MotorCooling`
    allows a tolerance proportional to the predicted temperature rise.
    """

    heat_capacity: float = MOTOR_HEAT_CAPACITY
    cooling: float = MOTOR_COOLING
    loss_fraction: float = MOTOR_LOSS_FRACTION


class MotorCooling(LevelRule):
    """Open-loop observer: integrate the nominal model alongside the real motor and alarm on
    ``measured - predicted``. The model is stable (time constant C/k ≈ 33 s), so the effect of
    the initial guess and of sensor quantization decays away instead of accumulating.

    The thresholds apply to the residual minus ``rel_tolerance`` × the predicted rise above
    coolant. A model that is ±25% off in cooling conductance therefore does not alarm in normal
    driving. A failed coolant loop still does, because its residual keeps growing towards
    100+ °C.
    """

    name = "motor_cooling"
    dtc = "P0A2F"
    unit = "°C"
    warn_at = 8.0
    critical_at = 25.0
    clear_below = 4.0
    sustain_s = 3.0
    clear_sustain_s = 10.0
    rel_tolerance = 0.3
    max_step_s = 1.0
    warmup_time_constants = 3.0

    def __init__(self, model: MotorThermalModel | None = None) -> None:
        super().__init__()
        self.model = model or MotorThermalModel()
        self.predicted: float | None = None
        self._coolant: float | None = None
        self._measured = 0.0
        self._last_ts: float | None = None
        self._last_heat_w = 0.0

    def reset(self) -> None:
        super().reset()
        self.predicted = self._last_ts = None

    def describe(self, value: float) -> str:
        expected = self.predicted if self.predicted is not None else self._measured
        tolerance = self._tolerance()
        return (
            f"motor {self._measured - expected:.0f} °C hotter than thermal model predicts "
            f"(measured {self._measured:.0f} °C, expected {expected:.0f} ± {tolerance:.0f} °C). "
            "Heat is not being removed: suspect coolant pump or loop"
        )

    def _tolerance(self) -> float:
        if self.predicted is None or self._coolant is None:
            return 0.0
        return self.rel_tolerance * max(0.0, self.predicted - self._coolant)

    def on_sample(self, ts: float, msg: str, signals: dict) -> None:
        if msg == "BMS_Thermal":
            coolant = signals.get("CoolantTemp")
            if isinstance(coolant, (int, float)):
                self._coolant = coolant
            return
        if msg != "MCU_MotorStatus" or self._coolant is None:
            return
        temp, torque, rpm = signals.get("MotorTemp"), signals.get("MotorTorque"), signals.get("MotorSpeed")
        if not all(isinstance(v, (int, float)) for v in (temp, torque, rpm)):
            return
        self._measured = temp
        dt = None if self._last_ts is None else ts - self._last_ts
        if self.predicted is None or dt is None or not 0 < dt <= self.max_step_s:
            # Seeding at the measured temperature hides any fault until the model re-converges
            # (error decays as exp(-t/τ)), so the residual may read low but never falsely high.
            # Raising stays allowed; clearing waits ~3τ, until the residual means something again.
            self.predicted = float(temp)
            tau = self.model.heat_capacity / self.model.cooling
            self.hold_clear(ts + self.warmup_time_constants * tau)
        else:
            m = self.model
            cooling_w = m.cooling * (self.predicted - self._coolant)
            # Zero-order hold: the heat input measured at the previous sample acted over this step.
            self.predicted += (self._last_heat_w - cooling_w) / m.heat_capacity * dt
        self._last_ts = ts
        self._last_heat_w = self.model.loss_fraction * abs(torque * rpm * 2 * math.pi / 60)
        residual = temp - self.predicted
        self.update(ts, residual - self._tolerance(), reported=residual)


class E2EErrors(LevelRule):
    name = "e2e_errors"
    unit = "errors/10 s"
    window_s = 10.0
    warn_at = 5
    critical_at = 50
    clear_below = 1
    clear_sustain_s = 5.0

    def __init__(self) -> None:
        super().__init__()
        self._errors: deque[float] = deque()
        self._by_message: dict[str, int] = {}

    def describe(self, value: float) -> str:
        worst = ", ".join(f"{m} {n}" for m, n in sorted(self._by_message.items(), key=lambda kv: -kv[1])[:3])
        return f"{value:.0f} E2E failures (CRC/alive counter) in {self.window_s:.0f} s ({worst}). Check wiring and EMI"

    def _tick(self, ts: float) -> None:
        while self._errors and self._errors[0] <= ts - self.window_s:
            self._errors.popleft()
        if not self._errors:
            self._by_message.clear()
        self.update(ts, len(self._errors))

    def on_event(self, ts: float, kind: str, msg: str | None, detail: str) -> None:
        if kind in E2E_ERROR_KINDS:
            self._errors.append(ts)
            self._by_message[msg or "?"] = self._by_message.get(msg or "?", 0) + 1
        self._tick(ts)

    def on_sample(self, ts: float, msg: str, signals: dict) -> None:
        if self._errors or self.alert is not None:
            self._tick(ts)


class CommLoss(Rule):
    """Critical once a message has been silent for ``sustain_s`` after the decoder's timeout
    (which itself waits 3.5 cycles). The sustain filters out blips: a few consecutive corrupted
    frames are a real timeout, but ``e2e_errors`` already reports those. Clears when every lost
    message is back."""

    name = "comm_loss"
    unit = "messages"
    sustain_s = 1.0

    def __init__(self) -> None:
        super().__init__()
        self._lost: dict[str, tuple[str, float]] = {}

    def _detail(self) -> str:
        senders = sorted({sender for sender, _ in self._lost.values()})
        return f"lost communication with {'/'.join(senders)}: {', '.join(sorted(self._lost))}"

    def restore(self, alert: Alert) -> None:
        super().restore(alert)
        senders, _, messages = alert.detail.partition(": ")
        sender = senders.rsplit(" ", 1)[-1]
        self._lost = {m: (sender, alert.raised_at) for m in re.findall(r"\w+", messages)}

    def on_event(self, ts: float, kind: str, msg: str | None, detail: str) -> None:
        if kind == "timeout" and msg:
            sender = re.search(r"with (\S+)$", detail)
            self._lost.setdefault(msg, (sender.group(1) if sender else "ECU", ts))
        elif kind == "recovered" and msg:
            self._recovered(ts, msg)
        self.tick(ts)

    def on_sample(self, ts: float, msg: str, signals: dict) -> None:
        # A valid frame proves the message is back even if the recovery event was missed.
        if msg in self._lost:
            self._recovered(ts, msg)
        elif self._lost:
            self.tick(ts)

    def tick(self, ts: float) -> None:
        lost = sum(ts - since >= self.sustain_s for _, since in self._lost.values())
        if not lost:
            return
        if self.alert is None:
            self._raise(ts, CRITICAL, lost, self._detail())
        elif lost > self.alert.value:
            self._update(ts, value=lost, detail=self._detail())

    def _recovered(self, ts: float, msg: str) -> None:
        self._lost.pop(msg, None)
        if self.alert is not None and not self._lost:
            self._clear(ts)


def default_rules() -> list[Rule]:
    return [BatteryHotspot(), MotorCooling(), CommLoss(), E2EErrors()]


class AnomalyDetector:
    """Per-vehicle rule engine.

    Feed it gateway batches with :meth:`process_batch`, or individual decoder results with
    :meth:`observe`. Batches carry a gateway sequence number. A duplicate or stale batch
    (``seq`` ≤ last seen) is ignored, so at-least-once delivery cannot double-count. A jump in
    ``seq``, or a long silence, is a data gap: windowed state restarts rather than bridging
    missing data.
    """

    def __init__(
        self,
        vehicle_id: str,
        rules: Iterable[Rule] | None = None,
        last_seq: int | None = None,
        open_alerts: Iterable[Alert] = (),
    ):
        self.vehicle_id = vehicle_id
        self.rules = list(rules) if rules is not None else default_rules()
        self.last_seq = last_seq
        self._last_end: float | None = None
        self.duplicates = 0
        self.gaps = 0
        by_name = {r.name: r for r in self.rules}
        for rule in self.rules:
            rule.vehicle_id = vehicle_id
        for alert in open_alerts:
            if alert.rule in by_name:
                by_name[alert.rule].restore(alert)

    @property
    def open_alerts(self) -> list[Alert]:
        return [replace(r.alert) for r in self.rules if r.alert is not None]

    def process_batch(self, batch: dict) -> list[Alert] | None:
        """Returns the alert changes this batch caused, or ``None`` if it was a duplicate.

        Raises ``ValueError`` for a structurally invalid batch, before touching any state."""
        if not isinstance(batch, dict) or not all(k in batch for k in ("start", "end", "samples", "events")):
            raise ValueError("not a telemetry batch")
        seq = batch.get("seq")
        gap = False
        if seq is not None and self.last_seq is not None:
            if seq <= self.last_seq:
                self.duplicates += 1
                return None
            gap = seq != self.last_seq + 1
        if self._last_end is not None and batch["start"] - self._last_end > MAX_GAP_S:
            gap = True
        if gap:
            self._gap()
        if seq is not None:
            self.last_seq = seq
        self._last_end = batch["end"]

        items: list[tuple[float, int, dict]] = [(s["ts"], 0, s) for s in batch["samples"]]
        items += [(e["ts"], 1, e) for e in batch["events"]]
        items.sort(key=lambda x: (x[0], x[1]))
        for ts, is_event, item in items:
            for rule in self.rules:
                if is_event:
                    rule.on_event(ts, item["kind"], item["msg"], item["detail"])
                else:
                    rule.on_sample(ts, item["msg"], item["signals"])
        for rule in self.rules:
            rule.tick(batch["end"])
        return self._changes()

    def observe(self, result: DecodedFrame | BusEvent) -> list[Alert]:
        for rule in self.rules:
            if isinstance(result, BusEvent):
                rule.on_event(result.timestamp, result.kind, result.message, result.detail)
            else:
                rule.on_sample(result.timestamp, result.message, result.signals)
        return self._changes()

    def _gap(self) -> None:
        self.gaps += 1
        for rule in self.rules:
            rule.reset()

    def _changes(self) -> list[Alert]:
        return [a for rule in self.rules for a in rule.take_changes()]


def format_alert(alert: Alert, clock: Callable[[float], str] = lambda ts: f"{ts:.1f}") -> str:
    state = f"CLEARED at {clock(alert.cleared_at)}" if alert.cleared_at is not None else alert.severity.upper()
    return f"{alert.vehicle_id} {alert.rule:<16} {state:<9} since {clock(alert.raised_at)}  {alert.detail}"
