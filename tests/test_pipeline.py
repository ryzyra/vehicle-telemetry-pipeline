import json

import can
import pytest

from vtp import load_dbc
from vtp.cli import main
from vtp.decoder import BusEvent, DecodedFrame, TelemetryDecoder
from vtp.simulator import Fault, Simulator
from vtp.vehicle_model import VehicleModel


@pytest.fixture(scope="module")
def db():
    return load_dbc()


def _run(db, seconds, faults=(), **kwargs):
    sim = Simulator(db, seed=1, faults=[Fault.parse(f) for f in faults], **kwargs)
    decoder = TelemetryDecoder(db)
    results = [r for frame in sim.frames(seconds) for r in decoder.process(frame)]
    frames = [r for r in results if isinstance(r, DecodedFrame)]
    events = [r for r in results if isinstance(r, BusEvent)]
    return sim, decoder, frames, events


def test_decoded_signals_match_model_within_dbc_resolution(db):
    sim, decoder, _, events = _run(db, 60)
    s = sim.model.state
    assert events == []
    assert decoder.latest["VCU_VehicleDynamics"].signals["VehicleSpeed"] == pytest.approx(s.speed_kph, abs=0.01)
    assert decoder.latest["MCU_MotorStatus"].signals["MotorTorque"] == pytest.approx(s.motor_torque_nm, abs=0.1)
    assert decoder.latest["BMS_PackStatus"].signals["PackCurrent"] == pytest.approx(s.pack_current_a, abs=0.1)
    assert decoder.latest["VCU_VehicleDynamics"].signals["GearPosition"] in {"P", "D"}


def test_message_rates_follow_dbc_cycle_times(db):
    _, decoder, _, _ = _run(db, 10)
    frames = {name: s.frames for name, s in decoder.stats.items()}
    assert frames == {
        "VCU_VehicleDynamics": 1000,
        "MCU_MotorStatus": 1000,
        "BMS_PackStatus": 100,
        "BMS_Thermal": 100,
        "VCU_DiagStatus": 10,
    }


def test_drive_cycle_is_physically_plausible():
    model = VehicleModel(seed=3)
    speeds, currents = [], []
    for _ in range(30_000):
        s = model.step(0.01)
        speeds.append(s.speed_kph)
        currents.append(s.pack_current_a)
    assert min(speeds) >= 0 and max(speeds) > 30
    assert min(currents) < 0 < max(currents), "expected both discharge and regen"
    assert model.state.soc < 0.8


def test_battery_overheat_sets_dtc_and_derates_torque(db):
    sim, decoder, frames, events = _run(db, 150, faults=["battery_overheat@10"])
    dtc_events = [e for e in events if e.kind == "dtc_set"]
    assert [e.detail.split()[0] for e in dtc_events] == ["P0A7E"]
    assert decoder.active_dtcs == ["P0A7E"]
    assert decoder.latest["VCU_DiagStatus"].signals["MalfunctionIndicator"] == 1
    after = [f for f in frames if f.message == "MCU_MotorStatus" and f.timestamp > dtc_events[0].timestamp + 1]
    assert max(f.signals["MotorTorque"] for f in after) <= 210.0


def test_bms_dropout_times_out_only_bms_messages_then_recovers(db):
    _, _, _, events = _run(db, 30, faults=["bms_dropout@10-15"])
    timeouts = [(e.kind, e.message) for e in events if e.kind in ("timeout", "recovered")]
    assert sorted(timeouts) == [
        ("recovered", "BMS_PackStatus"),
        ("recovered", "BMS_Thermal"),
        ("timeout", "BMS_PackStatus"),
        ("timeout", "BMS_Thermal"),
    ]
    assert all(10.0 < e.timestamp < 10.5 for e in events if e.kind == "timeout")


def test_corrupted_frames_are_dropped_not_decoded(db):
    _, decoder, frames, events = _run(db, 2, faults=["corrupt_frames"], corrupt_rate=1.0)
    assert frames == []
    assert decoder.summary()["e2e_errors"] == decoder.total_frames
    assert {e.kind for e in events} == {"checksum_error"}


def test_two_consecutive_bad_frames_do_not_trigger_false_timeout(db):
    decoder = TelemetryDecoder(db)
    events, seen = [], 0
    for frame in Simulator(db, seed=1).frames(1):
        if frame.arbitration_id == 0x100:
            seen += 1
            if seen in (50, 51):
                frame.data[0] ^= 0xFF
        events += [r for r in decoder.process(frame) if isinstance(r, BusEvent)]
    assert [e.kind for e in events] == ["checksum_error", "checksum_error", "counter_jump"]


def test_unknown_frame_id_reported_once(db):
    decoder = TelemetryDecoder(db)
    msg = can.Message(arbitration_id=0x7FF, data=bytes(8), is_extended_id=False)
    assert [e.kind for e in decoder.process(msg)] == ["unknown_id"]
    assert decoder.process(msg) == []
    assert decoder.unknown_frames == 2


def test_fault_spec_parsing():
    assert Fault.parse("bms_dropout@10-15") == Fault("bms_dropout", 10.0, 15.0)
    assert Fault.parse("battery_overheat@20").active(25) and not Fault.parse("battery_overheat@20").active(5)
    with pytest.raises(ValueError):
        Fault.parse("flux_capacitor")


def test_cli_records_log_and_replays_it_to_jsonl(tmp_path):
    log, out = tmp_path / "drive.log", tmp_path / "decoded.jsonl"
    common = ["--duration", "3", "--time-scale", "0", "--fault", "bms_dropout@1-2"]
    assert main(["simulate", "--bus", "none", "--log", str(log), "--quiet", *common]) == 0
    assert main(["decode", "--replay", str(log), "--jsonl", str(out)]) == 0

    records = [json.loads(line) for line in out.read_text().splitlines()]
    frames = [r for r in records if r["type"] == "frame"]
    kinds = sorted(r["kind"] for r in records if r["type"] == "event")
    # 2 msgs @ 10 ms + 2 BMS msgs @ 100 ms (minus the 1 s dropout) + diag @ 1 s
    assert len(frames) == 600 + 40 + 3
    assert kinds == ["recovered", "recovered", "timeout", "timeout"]
