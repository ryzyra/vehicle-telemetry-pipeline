# Vehicle Telemetry Pipeline

[![CI](https://github.com/ryzyra/vehicle-telemetry-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/ryzyra/vehicle-telemetry-pipeline/actions/workflows/ci.yml)

An end-to-end connected-vehicle data pipeline, from CAN frames to a fleet dashboard.

- A **simulator** acts as three ECUs (vehicle control, motor control, battery management) transmitting real
  CAN frames on a virtual bus.
- A **decoder** plays the vehicle's telematics unit: it validates every frame, decodes raw bytes into
  physical signals using a DBC file, detects lost communication, and tracks diagnostic trouble codes.
- An **edge gateway** downsamples and batches the decoded data and publishes it over **MQTT**, with a
  store-and-forward buffer so nothing is lost when connectivity drops.
- An **ingest service** writes it to **TimescaleDB**, and **Grafana** shows the fleet live.
- An **anomaly detection service** uses physics-based models to spot failing cooling systems and battery
  modules **about a minute before the vehicle sets a DTC**. It was measured on 8 hours of simulated driving
  with no false alarms.

`docker compose up` starts three simulated EVs (two with injected faults) and the full cloud side.

![Grafana fleet dashboard](docs/dashboard.png)

The same decoder also runs standalone in a terminal:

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
- **No data loss across outages.** Each gateway keeps an on-disk outbox and deletes a batch only after the
  broker acknowledges it. The ingest service acknowledges a message only after the database commit, and
  duplicate deliveries are ignored. Tests cut the network mid-stream and restart the gateway, then check that
  every batch arrived exactly once.
- **Edge downsampling.** The gateway sends signals at 10 Hz instead of the bus rate (up to 100 Hz), but
  always forwards events (timeouts, CRC errors, DTCs) immediately. About 18% of CAN frames become uplinked
  samples.
- **Early warning before the DTC.** Explainable, model-based detectors raise alerts a median 38 s
  (battery) and 73 s (motor) before the vehicle's own trouble code. That is 1.7x and 2.4x more warning
  than a naive 80%-of-limit threshold, with 0 false alarms where the threshold raised 1. An evaluation
  harness measures this on every change ([details](#anomaly-detection)).
- **Pipeline observability.** The dashboard tracks end-to-end ingest latency, throughput, payload size, and
  lost batches (gaps in each vehicle's sequence numbers), alongside the vehicle signals.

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

From the telematics unit to the cloud (`vtp gateway` and `vtp ingest`):

```mermaid
flowchart LR
    subgraph V1["Each vehicle (container)"]
        SIM[Simulator] -->|CAN| DEC2[Decoder]
        DEC2 --> B[Batcher<br/>10 Hz downsample,<br/>1 s windows]
        B --> OB[(SQLite outbox)]
        OB -->|QoS 1, ack after PUBACK| MQ
    end
    MQ[(Mosquitto<br/>MQTT broker)] -->|"vtp/+/telemetry<br/>persistent session"| ING[Ingest<br/>ack after commit]
    ING -->|COPY, idempotent on<br/>vehicle_id + seq| TS[(TimescaleDB<br/>hypertables)]
    MQ -->|"vtp/+/telemetry<br/>persistent session"| DET[Detect<br/>per-vehicle models]
    DET -->|"alerts + offset,<br/>one transaction"| TS
    DET -->|"retained<br/>vtp/{id}/alerts/{rule}"| MQ
    TS --> G[Grafana]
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
| [`gateway.py`](src/vtp/gateway.py) | Downsampling and batching, SQLite store-and-forward outbox, MQTT link with last will and in-order QoS 1 publishing |
| [`ingest.py`](src/vtp/ingest.py) | MQTT subscriber, schema and TimescaleDB hypertables, idempotent batch writes |
| [`anomaly.py`](src/vtp/anomaly.py) | Streaming detectors (battery hotspot, motor thermal-model residual, E2E error rate, comm loss) with hysteresis and explanations |
| [`detect.py`](src/vtp/detect.py) | Cloud detection service: per-vehicle detectors, exactly-once processing, alert history, retained MQTT alerts |
| [`evaluate.py`](src/vtp/evaluate.py) | Offline evaluation harness: detection rate, time to detect, warning before DTC, false alarms vs. a baseline |
| [`build_dashboard.py`](deploy/grafana/build_dashboard.py) | Generates the Grafana dashboard JSON from code, so every query is tested |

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

### Full fleet pipeline (Docker)

```bash
docker compose up -d --build
```

Then open http://localhost:3000. Three vehicles start driving:

| Vehicle | Injected faults (seconds after start) | Expected alerts |
|---|---|---|
| EV-001 | none | none |
| EV-002 | battery over-temperature from 20 s (DTC `P0A7E` at about 60 °C) | `battery_hotspot`, about 45 s before the DTC |
| EV-003 | BMS drops off the bus 20–30 s, bit flips 40–60 s, motor over-temperature from 60 s (DTC `P0A2F`) | `comm_loss` and `e2e_errors` (both clear when the fault ends), `motor_cooling` about 70 s before the DTC |

The "Anomaly detection" row of the dashboard lists each alert with its explanation and how much warning it
gave, and the alerts are drawn as annotations on the charts. Alerts are also published as retained MQTT
messages, so any client can subscribe to the current state:

```bash
mosquitto_sub -h localhost -t 'vtp/+/alerts/#' -v
```

To see store-and-forward working, stop the broker for a while and start it again. The "Batches lost" stat
stays at 0 and the gap fills in:

```bash
docker compose stop mosquitto && sleep 30 && docker compose start mosquitto
```

### Local install

Requires Python 3.10+.

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate    macOS/Linux: source .venv/bin/activate
pip install -e ".[dev]"
```

**Cloud side without Docker** (needs any MQTT broker and PostgreSQL; TimescaleDB is optional):

```bash
vtp ingest --mqtt mqtt://localhost:1883 --db postgresql://user:pass@localhost:5432/telemetry
vtp gateway --simulate --vehicle-id EV-001 --mqtt mqtt://localhost:1883 --fault battery_overheat@20
```

**Detection service and evaluation:**

```bash
vtp detect --mqtt mqtt://localhost:1883 --db postgresql://user:pass@localhost:5432/telemetry
vtp evaluate --drives 50 --duration 600           # the table in "Anomaly detection" below
vtp evaluate --drives 50 --model-error 1.3        # same, with the motor model deliberately 30% wrong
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

## Anomaly detection

A DTC tells you a component has *already* failed: the battery is at 60 °C, or the motor is at 150 °C and
torque is being cut. The goal of Stage 4 is to warn **before** that, from the telemetry the fleet already
sends.

**Requirements**

1. Catch every injected fault, and do it before the vehicle's own DTC wherever there is one.
2. No false alarms on healthy drives, including hard acceleration, hills, and hot motors.
3. Every alert explains itself: which metric, by how much, and the likely cause.
4. Alerts have a lifecycle (raised, escalated from warning to critical, cleared) with hysteresis, so they don't flap.
5. Exactly one alert per incident, even when the service restarts, messages are redelivered, or a
   malformed message arrives.
6. Measured, not asserted: a reproducible evaluation against a baseline. A small version runs in the test suite.

**Detectors.** Each vehicle gets its own small set of streaming detectors
([`anomaly.py`](src/vtp/anomaly.py)):

| Rule | Signal | Why it works | Warning / critical |
|---|---|---|---|
| `battery_hotspot` | CellTempMax − CellTempMin | A healthy liquid-cooled pack stays within a few °C. A failing module opens the spread long before the hottest cell reaches the DTC limit. | 6 / 15 °C |
| `motor_cooling` | Measured − predicted motor temperature | A first-order thermal model predicts motor temperature from torque, speed, and coolant temperature. If the motor runs hotter than physics allows, heat isn't leaving it, so the coolant loop has failed. This shows up while the temperature itself still looks normal, so a hard climb doesn't trigger it. | 8 / 25 °C beyond a ±30% model tolerance |
| `comm_loss` | Message timeouts | An ECU stopped transmitting. | critical |
| `e2e_errors` | CRC and alive-counter failures per 10 s | Wiring, EMI, or a failing transceiver. | 5 / 50 |

**Results** (`vtp evaluate --drives 50 --duration 600`). There are 40 faulty drives and 10 healthy ones,
each with its own seeded drive cycle. Each fault starts at a random time, and the driving before it counts as
healthy time for false alarms:

| Fault injected | Expected alert | Detected | Wrong-rule alerts | Time to detect (median / max) | Warning before DTC (median / min) | Naive 80%-of-limit threshold (median) |
|---|---|---|---|---|---|---|
| `battery_overheat` | `battery_hotspot` | 10/10 | 0 | 6.8 s / 7.5 s | 38 s / 29 s | 23 s |
| `motor_overtemp` | `motor_cooling` | 10/10 | 0 | 9.6 s / 11.4 s | 73 s / 58 s | 31 s |
| `bms_dropout` | `comm_loss` | 10/10 | 0 | 1.3 s / 1.3 s | no DTC | no DTC |
| `corrupt_frames` | `e2e_errors` | 10/10 | 0 | 0.4 s / 1.9 s | no DTC | no DTC |

False alarms: **0** in 3.0 h of healthy driving; the naive threshold baseline raised 1. On healthy
drives the worst metric seen was 2.0 °C (battery spread) and 0.4 °C (motor residual), well under the
warning levels of 6 and 8.

**Robustness to model error.** A real thermal model is never exact. With the detector's motor parameters
deliberately 30% wrong (`--model-error 0.7` and `1.3`), detection stays at 10/10, the median warning stays
at 68–76 s, and there are still 0 false alarms.

**Live service.** `vtp detect` subscribes to the same telemetry stream as ingest. For each batch, it
updates that vehicle's detectors and then commits the alert changes together with the vehicle's
last processed sequence number, in a single transaction. Only then does it acknowledge the MQTT message.
- A redelivered batch is recognised by its sequence number and skipped.
- After a restart, the service reloads the offsets and open alerts and carries on with the same alerts.
- A gap in the stream (an outage the gateway couldn't buffer) resets the time-based detector state instead of
  treating stale and fresh samples as continuous.
- Malformed messages are counted, logged, and acknowledged instead of crashing the service.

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
pytest -q          # 112 tests (the 6 Docker stack tests are skipped unless VTP_STACK_TEST=1)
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
- Gateway to database with a real MQTT broker and PostgreSQL in-process (amqtt and pgserver, no Docker):
  the network is cut mid-stream through a TCP proxy and the gateway is restarted, then the test checks
  that sequence numbers are contiguous with no duplicate rows.
- No false timeouts when the simulator thread stalls (for example, under host CPU load).
- Every Grafana panel query runs against a populated database, and the committed dashboard JSON matches
  the generator.
- Each detector fires on its fault and stays silent on healthy drives, including hard climbs with a hot
  motor. Hysteresis prevents flapping.
- The detect service end to end:
  - redelivered batches are skipped;
  - a restart in the middle of a fault keeps the same alert, with no duplicate;
  - malformed messages are rejected;
  - retained MQTT alerts are published.

CI runs on Ubuntu and Windows with Python 3.10 to 3.13, with the database tests pointed at the runner's own
PostgreSQL through `VTP_TEST_PG_URL`. Locally they use pgserver instead, which has no Python 3.13 build yet,
so on 3.13 they are skipped unless `VTP_TEST_PG_URL` is set. A separate job runs `docker compose up` and
[`tests/test_stack.py`](tests/test_stack.py) against the real stack. That test stops the broker and
restarts ingest, then checks for no lost batches, fault events in TimescaleDB, and the provisioned Grafana
dashboard and datasource. It also checks that each vehicle raises exactly its expected alerts, before the
DTC, and that restarting `vtp detect` creates no duplicate alerts.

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
- **At-least-once delivery plus idempotent writes.** True exactly-once delivery over MQTT is not
  practical, so the system retries until acknowledged and deduplicates at the database:
  - Each gateway numbers its batches with a sequence number that is never reused, even across restarts.
  - Each batch is published with QoS 1 and removed from the outbox only after the broker acknowledges it.
  - Ingest uses a persistent session with manual acknowledgement, so a crash before the commit means the
    broker redelivers.
  - The `(vehicle_id, seq)` primary key turns a redelivery into a no-op.
  - Gaps in the sequence show up as "Batches lost" on the dashboard.
  - The one window the protocol can't cover is a cold start. A broker discards messages that no
    subscription matches, so data published before ingest's first subscription is gone. The first CI run
    against the real stack caught exactly this: the vehicles came up 3 s before ingest and lost their
    first batches. Ingest now writes a ready file on SUBACK, and Compose holds the vehicles back until
    that health check passes.
- **Crash-only ingest.** If a database write fails, ingest exits without acknowledging, and Docker restarts
  it. There is no in-process retry logic that could hide errors.
- **Bounded edge storage.** If the outbox fills up during a very long outage, the oldest batches are dropped
  first and counted, so the gateway never runs out of disk.
- **Simulated time is authoritative in simulate mode.** With a real bus, the gateway extrapolates bus time
  from the wall clock during silence so timeouts still fire. The in-process simulator's timestamps already
  are the bus, so that is disabled there. Otherwise a host CPU stall raised false "lost communication"
  alarms on healthy vehicles; a test pins this.
- **Detectors are explainable models, not a black box.** With no labelled failure data, a trained
  classifier would only learn the simulator. A physical residual (measured − predicted) generalizes, can be
  tuned with one number, and produces a reason an engineer can act on ("motor 140 °C hotter than the thermal
  model predicts: suspect coolant pump").
- **Live testing found three bugs that unit tests missed.** Each is now pinned by a test:
  - A retained non-telemetry MQTT message crashed the detector, so malformed messages are now rejected and
    acknowledged.
  - Grafana silently dropped every alert annotation after an open alert (NULL end time).
  - Restarting `vtp detect` mid-fault cleared the motor alert and raised a duplicate. After a restart the
    thermal model seeds itself at the current, already-hot temperature, so for about one time constant the
    residual reads low. The detector now still allows a raise during that warm-up (about 3 time constants,
    roughly 100 s) but holds off clearing until the model has re-converged. A restored alert also keeps
    its recorded worst value.
- **The dashboard is code.** `build_dashboard.py` generates `fleet.json`. Tests run every panel query and
  fail if the committed JSON is out of date.

## Roadmap

- [x] Stage 1: CAN simulator, E2E-protected frames, decoder, timeouts, DTCs, log record and replay
- [x] Stage 2: Edge gateway that batches decoded signals and publishes them to MQTT, with
  store-and-forward when connectivity drops
- [x] Stage 3: Ingest into TimescaleDB, with a Grafana fleet dashboard
- [x] Stage 4: Model-based anomaly detection with early warning before DTCs, an evaluation harness,
  and a detection service with exactly-once alerts
- [ ] Stage 5: Fleet simulation (N vehicles) and load testing

## Disclaimer

The CAN matrix, signals, and vehicle parameters are fictional and were created for this project. No
proprietary OEM data, DBC files, or tools are used. The DTC codes are standard SAE J2012 codes.
