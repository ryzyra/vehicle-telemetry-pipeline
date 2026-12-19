"""Stage 4: anomaly detection. Each test drives the real simulator, decoder, and gateway batcher."""

from __future__ import annotations

import json

import pytest

from vtp import load_dbc
from vtp.anomaly import CRITICAL, WARNING, AnomalyDetector, BatteryHotspot
from vtp.decoder import TelemetryDecoder
from vtp.evaluate import DTC_FOR_FAULT, EXPECTED_RULE, plan, run_drive, summarize
from vtp.gateway import Batcher
from vtp.simulator import Fault, Simulator


def _batches(seconds: float, faults=(), seed: int = 1) -> list[dict]:
    db = load_dbc()
    decoder, batcher = TelemetryDecoder(db), Batcher("EV-T")
    sim = Simulator(db, seed=seed, faults=[Fault.parse(f) for f in faults])
    out = [b for frame in sim.frames(seconds) for r in decoder.process(frame) if (b := batcher.add(r))]
    return [{"seq": i, **b} for i, b in enumerate([*out, batcher.flush()], start=1)]


@pytest.mark.parametrize("scenario", list(EXPECTED_RULE))
def test_each_fault_raises_only_its_own_alert_and_physical_faults_beat_the_dtc(scenario):
    result = run_drive(seed=7, duration_s=300, scenario=scenario, fault_start=60.0)

    assert result.alerts, f"{scenario} was not detected"
    assert {a.rule for a in result.alerts} == {EXPECTED_RULE[scenario]}, "wrong rule fired"
    first = result.alerts[0]
    assert 60.0 <= first.raised_at <= 75.0
    if dtc := DTC_FOR_FAULT.get(scenario):
        lead = result.dtc_set[dtc] - first.raised_at
        naive_lead = result.dtc_set[dtc] - result.naive_at[scenario]
        assert lead > 30, f"only {lead:.0f} s of warning before {dtc}"
        assert lead > naive_lead + 10, "model-based rule should beat a plain 80%-of-limit threshold"
        assert first.dtc == dtc
    if scenario == "bms_dropout":
        # 10 s outage: raised, then cleared when the BMS comes back.
        assert first.severity == CRITICAL and first.cleared_at == pytest.approx(70.0, abs=0.5)
        assert "BMS" in first.detail and "BMS_Thermal" in first.detail


@pytest.mark.parametrize("model_error", [0.75, 1.25])
def test_healthy_drives_raise_nothing_even_when_the_motor_model_is_25pct_wrong(model_error):
    for seed in (3, 11):
        result = run_drive(seed=seed, duration_s=600, model_error=model_error)
        assert result.alerts == [], f"false alarm (seed {seed}): {result.alerts[0]}"
        assert result.peak_metric["motor_cooling"] < 8 / 2, "less than 2x margin to the warning threshold"


def test_coolant_failure_still_detected_with_a_25pct_wrong_model():
    for model_error in (0.75, 1.25):
        result = run_drive(seed=5, duration_s=240, scenario="motor_overtemp", fault_start=40.0, model_error=model_error)
        assert result.first_alert("motor_cooling") is not None, f"missed at model error x{model_error}"


def test_alert_escalates_and_hysteresis_prevents_flapping():
    rule = BatteryHotspot()
    rule.vehicle_id = "EV-T"
    spread = [7.0] * 30 + [5.0, 7.0] * 50 + [16.0] * 10 + [2.0] * 120  # 10 Hz samples
    changes = []
    for i, delta in enumerate(spread):
        rule.on_sample(i / 10, "BMS_Thermal", {"CellTempMax": 30 + delta, "CellTempMin": 30.0})
        changes += rule.take_changes()

    raised = {a.raised_at for a in changes}
    assert len(raised) == 1, "oscillating 5..7 around the 6 degC threshold must not re-raise"
    assert [a.severity for a in changes] == [WARNING, CRITICAL, CRITICAL]
    assert changes[0].raised_at == pytest.approx(2.0), "warning needs the spread sustained for 2 s"
    assert changes[-1].cleared_at == pytest.approx(13.0 + 1.0 + 10.0, abs=0.15), "clears after 10 s below 4 degC"
    assert changes[1].value == 16.0


def test_duplicates_are_ignored_and_gaps_reset_windows_but_keep_open_alerts():
    batches = _batches(40, faults=["battery_overheat@0"])
    det = AnomalyDetector("EV-T")
    for b in batches[:20]:
        det.process_batch(b)
    assert [a.rule for a in det.open_alerts] == ["battery_hotspot"]

    assert det.process_batch(batches[10]) is None, "redelivered batch must be a no-op"
    assert det.duplicates == 1 and det.gaps == 0
    changes = [c for b in batches[25:] for c in det.process_batch(b)]  # seq 21-25 never arrive
    assert det.gaps == 1
    assert all(c.raised_at == det.open_alerts[0].raised_at for c in changes), "gap must not re-raise"


def test_restored_detector_clears_the_alert_raised_before_restart():
    """The service restarts mid-outage: the restored alert, not a new one, is cleared on recovery."""
    batches = _batches(30, faults=["bms_dropout@5-15"])
    before = AnomalyDetector("EV-T")
    raised = [c for b in batches[:10] for c in before.process_batch(b)]
    assert {(a.rule, a.raised_at, a.open) for a in raised} == {("comm_loss", raised[0].raised_at, True)}
    assert before.open_alerts[0].detail == "lost communication with BMS: BMS_PackStatus, BMS_Thermal"

    after = AnomalyDetector("EV-T", last_seq=before.last_seq, open_alerts=before.open_alerts)
    changes = [c for b in batches[:30] for c in after.process_batch(b) or ()]
    assert len(changes) == 1
    assert changes[0].raised_at == raised[0].raised_at and changes[0].cleared_at == pytest.approx(15.0, abs=0.5)


def test_restart_during_a_motor_fault_keeps_the_same_alert_open():
    """After a restart the thermal observer re-seeds at the current (hot) temperature, so its
    residual reads ~0 until the model re-converges. That must not clear the real alert (and then
    raise a second one), nor overwrite the stored severity of the fault with the warm-up value."""
    batches = _batches(240, faults=["motor_overtemp@20"])
    before = AnomalyDetector("EV-T")
    for b in batches[:120]:
        before.process_batch(b)
    [open_alert] = before.open_alerts
    assert open_alert.rule == "motor_cooling" and open_alert.severity == "critical"

    after = AnomalyDetector("EV-T", last_seq=before.last_seq, open_alerts=before.open_alerts)
    changes = [c for b in batches[125:] for c in after.process_batch(b) or ()]  # restart plus a 5 s gap
    assert {(c.rule, c.raised_at, c.cleared_at) for c in changes} <= {("motor_cooling", open_alert.raised_at, None)}
    assert all(c.value >= open_alert.value for c in changes), "restored alert was overwritten by warm-up values"
    assert after.open_alerts[0].raised_at == open_alert.raised_at


def test_evaluation_report_on_a_small_fleet():
    report = summarize([run_drive(*job) for job in plan(drives=10, duration_s=240, seed=4)])

    assert report.false_alarms == 0 and report.naive_false_alarms == 0
    for scenario, rep in report.scenarios.items():
        assert rep.detected == rep.drives == 2, scenario
        assert rep.misattributed == 0, scenario
    assert min(report.scenarios["motor_overtemp"].lead_s) > 30
    assert report.nominal_peaks["battery_hotspot"] == 2.0


def test_cli_demo_writes_alerts_to_jsonl(tmp_path):
    from vtp.cli import main

    out = tmp_path / "demo.jsonl"
    args = ["demo", "--duration", "40", "--time-scale", "0", "--fault", "battery_overheat@5", "--jsonl", str(out)]
    assert main(args) == 0
    alerts = [r for r in map(json.loads, out.read_text().splitlines()) if r["type"] == "alert"]
    assert alerts and {a["rule"] for a in alerts} == {"battery_hotspot"}
    assert alerts[0]["dtc"] == "P0A7E" and alerts[0]["cleared_at"] is None


def test_cli_evaluate_prints_report(capsys):
    from vtp.cli import main

    assert main(["evaluate", "--drives", "5", "--duration", "180", "--workers", "1"]) == 0
    out = capsys.readouterr().out
    assert out.count("| 1/1 | 0 |") == 4
    assert "False alarms: **0**" in out
