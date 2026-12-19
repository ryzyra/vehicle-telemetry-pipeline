# Vehicle Telemetry Pipeline

An electric-vehicle CAN bus **simulator** and telematics **decoder**. The simulator acts as three ECUs
(vehicle control, motor control, battery management) transmitting real CAN frames on a virtual bus. The
decoder plays the role of the vehicle's telematics unit: it validates every frame, decodes raw bytes into
physical signals using a DBC file, detects lost communication, and tracks diagnostic trouble codes.

This is stage 1 of a larger pipeline. Later stages stream the decoded output to the cloud for storage,
dashboards, and anomaly detection (see [Roadmap](#roadmap)).

```
VTP demo   bus time 12:01:40.040   frames 22,090 (221/s)   Ctrl+C to stop

MESSAGE               ID     SENDER       RATE      AGE  E2E ERR   LOST  STATUS
VCU_VehicleDynamics   0x100  VCU        100 Hz     0 ms        0      0  OK
MCU_MotorStatus       0x120  MCU        100 Hz     0 ms        0      0  OK
BMS_PackStatus        0x200  BMS          0 Hz   640 ms        0      0  TIMEOUT
BMS_Thermal           0x210  BMS          0 Hz   640 ms        0      0  TIMEOUT
VCU_DiagStatus        0x300  VCU          1 Hz   540 ms        0      0  OK

DECODED SIGNALS
  VCU_VehicleDynamics  VehicleSpeed 39.26 km/h   AccelPedalPos 7.2 %   BrakePedalPressed 0   GearPosition D
  MCU_MotorStatus      MotorSpeed 2618 rpm   MotorTorque 15.0 Nm   MotorTemp 35 degC   InverterTemp 30 degC
  BMS_PackStatus       PackVoltage 378.3 V   PackCurrent 14.6 A   StateOfCharge 79.5 %
  BMS_Thermal          CellTempMax 69 degC   CellTempMin 26 degC   CoolantTemp 26 degC   CellVoltageMin 3.926 V
  VCU_DiagStatus       ActiveDTCCount 1   DTC1 P0A7E   DTC2 -   MalfunctionIndicator 1

DTCs P0A7E (Hybrid/EV Battery Pack Over Temperature)   MIL ON

EVENTS
  12:01:39.760  timeout        BMS_Thermal           no frame for 360 ms (cycle 100 ms): lost communication with BMS
  12:01:39.760  timeout        BMS_PackStatus        no frame for 360 ms (cycle 100 ms): lost communication with BMS
  12:01:08.000  dtc_set        VCU_DiagStatus        P0A7E Hybrid/EV Battery Pack Over Temperature
```

## Highlights

- **Physically consistent data.** A vehicle model (driver, longitudinal dynamics, battery, and thermals)
  drives the signals, so speed, torque, pack current, state of charge, and temperatures move together.
  Braking produces regenerative (negative) current.
- **Real CAN encoding.** Messages, bit layouts, scaling, units, cycle times, and value tables come from a
  standard [DBC file](src/vtp/dbc/ev_powertrain.dbc) and are encoded with `cantools`.
- **End-to-end (E2E) protection,** modelled on AUTOSAR E2E Profile 1: a 4-bit alive counter and a
  CRC-8/SAE-J1850 checksum that covers the frame ID. The decoder drops corrupted frames and counts lost ones.
- **Timeout supervision.** Each message is monitored against its DBC cycle time, so a silent ECU is flagged
  within a few cycles and its recovery is reported.
- **Diagnostics.** Faults set SAE J2012 DTCs (for example `P0A7E`), turn on the MIL, and derate motor torque, as
  a real vehicle would.
- **Fault injection.** Overheating, an ECU dropping off the bus, and bit flips can be injected at chosen times.
- **Runs anywhere.** The UDP-multicast virtual CAN bus works across processes on Windows, macOS, and Linux.
  The same code runs on Linux SocketCAN (`vcan0`) or real USB-CAN hardware.
- **Interoperable logs.** Recordings use standard formats (candump `.log`, Vector `.asc`/`.blf`) and can be
  replayed through the decoder.

## How a vehicle communicates

A modern vehicle contains dozens of **ECUs** (electronic control units). They share data over in-vehicle
networks, most commonly **CAN** (Controller Area Network).

- CAN is a **broadcast** bus. A frame has no sender or receiver address, only an **ID** that says what the
  data is. Every ECU sees every frame, and a lower ID wins arbitration when two ECUs transmit at once.
- A classic CAN frame carries **up to 8 bytes**. The bytes mean nothing until they are decoded with a
  **DBC file**, which defines each signal's bit position, length, scale, offset, and unit:

  ```
  SG_ VehicleSpeed : 0|16@1+ (0.01,0) [0|300] "km/h"
  bytes 40 1F -> raw 0x1F40 = 8000 -> 8000 x 0.01 + 0 = 80.00 km/h
  ```

- Most messages are **periodic**: VehicleSpeed is sent every 10 ms whether or not it changed. That is why a
  receiver can detect a dead ECU simply by noticing that its frames stopped arriving.
- The **telematics control unit (TCU)** listens to the bus, selects signals, and sends them to the cloud
  over cellular. The decoder in this project plays that role.

## Architecture

```mermaid
flowchart LR
    subgraph Vehicle["Simulated vehicle (vtp simulate)"]
        M[Vehicle model<br/>driver, dynamics,<br/>battery, thermal] --> VCU & MCU & BMS
        F[Fault injector] -.-> M
        F -.-> BUSOUT
        VCU & MCU & BMS --> BUSOUT[DBC encode<br/>+ E2E counter/CRC]
    end
    BUSOUT -->|CAN frames| BUS[(Virtual CAN bus<br/>UDP multicast / SocketCAN)]
    BUSOUT -->|candump .log| LOG[(Log file)]
    subgraph TCU["Telematics unit (vtp decode)"]
        E2E[E2E check] --> DEC[DBC decode] --> DTC[DTC tracking]
        TO[Timeout supervision]
    end
    BUS --> E2E
    LOG -->|replay| E2E
    DTC --> OUT[Dashboard / JSON Lines]
    TO --> OUT
```

| Module | Responsibility |
|---|---|
| [`vehicle_model.py`](src/vtp/vehicle_model.py) | Scripted driver, longitudinal dynamics, battery electrical and thermal models, DTC logic, torque derating |
| [`simulator.py`](src/vtp/simulator.py) | 10 ms scheduler, maps model state to DBC messages, E2E protection, fault injection, real-time pacing |
| [`e2e.py`](src/vtp/e2e.py) | CRC-8/SAE-J1850, alive counter, receiver state machine |
| [`decoder.py`](src/vtp/decoder.py) | E2E validation, DBC decoding, cycle-time timeout supervision, DTC set/clear events |
| [`dtc.py`](src/vtp/dtc.py) | SAE J2012 two-byte DTC encoding (`0x0A7E` <-> `P0A7E`) |
| [`dashboard.py`](src/vtp/dashboard.py) | Live terminal dashboard (ANSI, no extra dependencies) |
| [`bus.py`](src/vtp/bus.py) | Maps short specs (`udp`, `virtual`, `socketcan:vcan0`, ...) to python-can buses |

## CAN matrix

| ID | Message | Sender | Cycle | Signals |
|---|---|---|---|---|
| `0x100` | VCU_VehicleDynamics | VCU | 10 ms | VehicleSpeed, AccelPedalPos, BrakePedalPressed, GearPosition |
| `0x120` | MCU_MotorStatus | MCU | 10 ms | MotorSpeed, MotorTorque, MotorTemp, InverterTemp |
| `0x200` | BMS_PackStatus | BMS | 100 ms | PackVoltage, PackCurrent, StateOfCharge |
| `0x210` | BMS_Thermal | BMS | 100 ms | CellTempMax, CellTempMin, CoolantTemp, CellVoltageMin |
| `0x300` | VCU_DiagStatus | VCU | 1000 ms | ActiveDTCCount, DTC1, DTC2, MalfunctionIndicator |

Every message reserves byte 6 (low nibble) for the alive counter and byte 7 for the CRC. A unit test checks
that the DBC layout matches these positions.

## Quick start

Requires Python 3.10+.

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate    macOS/Linux: source .venv/bin/activate
pip install -e ".[dev]"
```

**One-command demo** (simulator and decoder in one process, 10x speed, battery fault after 20 s, BMS dropout at 60 s):

```bash
vtp demo --time-scale 10 --fault battery_overheat@20 --fault bms_dropout@60-65
```

**Two terminals, like real ECUs on a shared bus:**

```bash
# terminal 1: the telematics unit
vtp decode --bus udp

# terminal 2: the vehicle
vtp simulate --bus udp --fault corrupt_frames@10-20 --fault bms_dropout@30-35
```

**Record a drive and replay it later:**

```bash
vtp simulate --bus none --log drive.log --duration 300 --time-scale 0 --fault motor_overtemp@30
vtp decode --replay drive.log --jsonl decoded.jsonl      # as fast as possible
vtp decode --replay drive.log --realtime                 # original speed, with dashboard
```

`drive.log` uses the candump format, so it also works with Linux `can-utils` (`canplayer -I drive.log`).

**Linux SocketCAN** (the same interface real CAN hardware uses):

```bash
sudo modprobe vcan && sudo ip link add dev vcan0 type vcan && sudo ip link set up vcan0
vtp decode --bus socketcan:vcan0      # terminal 1
vtp simulate --bus socketcan:vcan0    # terminal 2
candump vcan0                         # terminal 3: watch the raw frames
```

### Fault injection

Use `--fault NAME[@START[-END]]` (seconds of simulated time). You can repeat it.

| Fault | What happens | What the decoder reports |
|---|---|---|
| `battery_overheat` | A battery module heats up. Above 60 °C, the VCU sets a DTC and halves motor torque. | `dtc_set P0A7E`, MIL on, CellTempMax rising, torque capped |
| `motor_overtemp` | The motor coolant loop fails. Above 150 °C, the VCU sets a DTC and derates torque to 30%. | `dtc_set P0A2F` |
| `bms_dropout` | The BMS stops transmitting. | `timeout` on both BMS messages after about 3 cycles, then `recovered` |
| `corrupt_frames` | Random bit flips after the CRC is computed (`--corrupt-rate`, default 2%). | `checksum_error` (frame dropped) followed by `counter_jump` |

### Output format

`--jsonl FILE` (or `-` for stdout) writes one JSON object per line, ready for Kafka, MQTT, or a database:

```json
{"type": "frame", "ts": 1797703285.78965, "id": "0x210", "msg": "BMS_Thermal", "signals": {"CellTempMax": 26, "CellTempMin": 24, "CoolantTemp": 25, "CellVoltageMin": 3.943}}
{"type": "event", "ts": 1797703289.059, "kind": "timeout", "msg": "BMS_PackStatus", "detail": "no frame for 360 ms (cycle 100 ms): lost communication with BMS"}
```

## Performance

`vtp bench --seconds 600` on a laptop (Python 3.12, single thread):

| Stage | Throughput | Notes |
|---|---|---|
| Bus load | 221 frames/s | Real bus rate of this CAN matrix |
| Simulate + encode | ~87,000 frames/s | About 390x real time |
| Decode + E2E + JSON | ~132,000 frames/s | About 600x real time |
| Per-frame decode latency | p50 6.8 µs, p99 19.2 µs | |

A single decoder process has headroom for several hundred vehicles' worth of this CAN matrix.

## Testing

```bash
pytest -q          # 79 tests
ruff check . && ruff format --check .
```

The tests cover:
- The CRC check value, and detection of every single-bit flip.
- Counter wraparound and lost or repeated frames.
- No false timeout when two frames in a row are corrupted.
- DBC and E2E layout consistency.
- Decoded values matching the model within DBC resolution.
- Message rates matching cycle times.
- Each fault scenario end to end.
- A full CLI round trip: record a log, replay it, and check the JSONL output.

CI runs on Ubuntu and Windows with Python 3.10 to 3.13.

## Design decisions

- **The decoder runs on bus time, not wall-clock time.** Timeouts use frame timestamps, so the same code
  gives identical results live and when replaying a log at any speed.
- **Corrupted frames are dropped, not decoded.** A bad CRC means no byte in the frame can be trusted. The
  next valid frame then shows a counter jump, so one corruption is reported both as a CRC error and as a
  lost frame, just as a production E2E receiver would.
- **Timeouts allow half a cycle of jitter.** Without it, two corrupted 10 ms frames in a row caused false
  "lost communication" alarms on a floating-point edge. A test pins this behavior.
- **The DBC defines the messages.** Cycle times, senders, scaling, and value tables come from the DBC.
  The simulator only maps model state to signal names.

## Roadmap

- [x] Stage 1: CAN simulator, E2E-protected frames, decoder, timeouts, DTCs, log record and replay
- [ ] Stage 2: Edge gateway that batches decoded signals and publishes them to MQTT or Kafka, with
  store-and-forward when connectivity drops
- [ ] Stage 3: Stream processing into TimescaleDB, with Grafana dashboards per vehicle
- [ ] Stage 4: Anomaly detection (for example cell temperature drift and a growing cell temperature spread
  before a DTC is set), with alerts
- [ ] Stage 5: Fleet simulation (N vehicles) and load testing

## Disclaimer

The CAN matrix, signals, and vehicle parameters are fictional and were created for this project. No
proprietary OEM data, DBC files, or tools are used. The DTC codes are standard SAE J2012 codes.
