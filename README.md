# Virtual Palm Oil Mill (PKS) Monitoring and Control

IoT Final Project, Master of Informatics Program. Compiled by Talha Amjad.

A prototype that monitors and controls a virtual palm oil mill in real time, built without hardware:

**8 simulated sensors → MQTT → Kafka → InfluxDB → Node-RED dashboard, with threshold alerts and two virtual actuators.**

<img width="2880" height="5532" alt="PKS Monitoring Dashboard" src="https://github.com/user-attachments/assets/d4d929fc-d298-4759-a2fe-ba9ae9f991fc" />

```
 Flow 1             Flow 2                 Flow 3                 Flow 4                  Flow 5            Flow 6
 Simulator   MQTT   Ingest        Kafka    Consumer        Influx  Rules + presence  MQTT  Virtual    MQTT   Dashboard
 (8 devices) ─────▶ validate + key ───────▶ group iot-sink ──────▶ (raw_7d)           ───▶ actuators  ◀────  gauges, trends,
 pks/#       QoS 1  key = device_id  sensor-raw            │                          cmd   steam valve       alerts, manual control
     ▲                              (3 partitions)         ├──▶ readings ──▶ rules ──▶ alerts (events_365d)  cpo pump
     └──────────── process model reacts to actuator state ◀────────────────────────── pks/status/# (retained)
```

| Layer | Technology | Details |
|---|---|---|
| Sensors | Node-RED function (or `simulator/simulator.js`) | 4 sensor types x 2 devices = 8 streams, 1 Hz, closed loop with the actuators |
| Messaging | Mosquitto (MQTT 3.1.1) | topic `pks/{location}/{device_id}/{sensor_type}`, JSON payload, QoS 1 |
| Streaming | Apache Kafka 3.9 (ZooKeeper mode) | topic `sensor-raw`, 3 partitions, key = `device_id`; dead-letter topic `sensor-dlq` |
| Storage | InfluxDB 1.x | database `pks`, retention policies `raw_7d`, `agg_90d`, `events_365d`, continuous query for 1-minute downsampling |
| Logic and UI | Node-RED 5 + Dashboard 2.0 | 6 flows (one tab each), dashboard at `/pks/overview` |

## Run it from scratch (macOS, 5 commands)

```bash
brew install mosquitto influxdb@1 openjdk@17 node     # 1. prerequisites (once). Put Java on the PATH as brew tells you
./scripts/setup.sh                                    # 2. downloads Kafka 3.9.1 to ~/kafka, configures it, runs npm install
./scripts/start-infra.sh                              # 3. starts Mosquitto, InfluxDB, ZooKeeper, Kafka; creates topics + DB schema
npm start                                             # 4. starts Node-RED with flows.json (editor: http://localhost:1880)
open http://localhost:1880/pks/overview               # 5. the dashboard
```

Notes
- Start the infrastructure (step 3) **before** Node-RED. The Kafka nodes can make Node-RED exit if Kafka is unreachable at start-up.
- Stop any other Node-RED instance first (port 1880). Stop everything with `./scripts/stop-infra.sh` and Ctrl+C in Node-RED.
- The simulator runs inside Node-RED (tab 1) and starts about 3 s after deploy. The standalone alternative is `npm run simulate` (disable tab 1 first, run only one of them).
- Linux: install the same packages with your package manager; the scripts only need `bash`, `java`, `mosquitto`, `influxd` and `influx`.

## What to look at (requirement map)

| Req. | What it is | Where to see it |
|---|---|---|
| F1 | Topic hierarchy, JSON payload, QoS | `mosquitto_sub -h localhost -t 'pks/#' -v`. Payload: `device_id, location, sensor_type, value, unit, timestamp`. Sensors QoS 1, commands QoS 1, status QoS 1 + retained |
| F2 | Kafka pipeline, partition key, consumer restart | Tab 2 and 3. `./scripts/evidence.sh` (sections 1, 2, 5). Procedure below |
| F3 | InfluxDB schema, retention, downsampling | `./scripts/evidence.sh` (sections 3, 4, 6). Definitions in `config/influx_setup.iql` |
| F4 | Dashboard | http://localhost:1880/pks/overview: 8 gauges, 4 trend charts, device status table (ONLINE/OFFLINE), latest alerts, history table queried from InfluxDB |
| F5 | Alert rules | Tab 4 (`src/functions/rules.js`): 6 threshold rules + device-offline rule R7. Events go to InfluxDB (`alert_event`) and to the dashboard |
| F6 | Virtual actuators | Tab 5. `steam-valve-01` (OPEN/CLOSED + setpoint) and `cpo-pump-01` (ON/OFF). AUTO and MANUAL mode on the dashboard |

### Rules

| Rule | Condition (raise / clear) | Severity | Automatic action (AUTO mode only) |
|---|---|---|---|
| R1_TEMP_HIGH | temperature > 135 C / <= 133 C | critical | close `steam-valve-01` |
| R2_PRESS_HIGH | pressure > 3.0 bar / <= 2.95 bar | critical | close `steam-valve-01` |
| R3_PRESS_LOW | pressure < 2.5 bar / >= 2.55 bar | warning | alert only |
| R4_LEVEL_HIGH | CPO level > 90 % / <= 85 % | warning | pump ON, pump OFF when both tanks are clear |
| R5_LEVEL_LOW | CPO level < 40 % / >= 45 % | warning | pump OFF (protect the pump) |
| R6_WEIGHT_OVER | FFB weight > 3000 kg / <= 2900 kg | warning | alert only |
| R7_DEVICE_OFFLINE | no valid data for 10 s | warning | alert only |

Alerts are state based (RAISED then CLEARED, with hysteresis), so one fault creates two events instead of one per reading. Automatic commands are never issued on stale (back-filled) data.

## Demo script (about 5 minutes)

1. Open the dashboard and watch the gauges, trends and the device table.
2. **Closed loop, rule R1:** press *Inject: sterilizer-1 overheating*. Temperature rises past 135 C, alert R1 appears, the valve is closed automatically (see "Steam valve status"), temperature falls and the alert clears. Press the *pressure surge* button for rule R2.
3. **Device status:** switch on *Simulate failure of device temp-02*. Within 10 s the device shows OFFLINE and an alert R7 is raised. Switch it off to recover.
4. **Manual mode:** turn the control mode switch off (MANUAL), then use the valve switch / setpoint slider and the pump switch. The commands travel over MQTT (`pks/cmd/...`) and the status comes back retained on `pks/status/...`. In AUTO mode these controls are ignored on purpose.
5. **CPO tank:** press *Inject: CPO tank-1 fast fill*. Level passes 90 %, the pump starts automatically and stops again below 85 %.

## F2 demonstration: no data lost when the consumer is stopped

1. Let the system run for 2 minutes.
2. Node-RED: double-click the tab **3 Kafka to InfluxDB**, set it to *Disabled*, Deploy. The consumer stops, the gauges freeze, the simulator keeps producing into Kafka. (Device status stays ONLINE because presence is measured on the MQTT side.)
3. After 60 s run `./scripts/evidence.sh`. Section 2 shows `LAG` of about 480 (8 messages per second) for group `iot-sink`.
4. Enable the tab again and Deploy. The consumer resumes at the committed offset. `LAG` returns to 0 within seconds.
5. Run `./scripts/evidence.sh` again. Section 5 (points per 10 s) shows about 80 in every bucket (8 devices x 10 ticks; it can differ by one tick) and no empty bucket: the gap was back-filled with the original sensor timestamps.

Duplicates after a restart are harmless: a point with the same series and timestamp overwrites itself in InfluxDB.

## Tests

```bash
npm test          # 34 unit and closed-loop tests of all function nodes (no services needed)
npm run smoke     # starts the real Node-RED with an in-process MQTT broker; checks the chain end to end (no Kafka/InfluxDB needed)
```

`npm run build` regenerates `flows.json` from `src/functions/*.js` (needs Python 3).

## Repository layout

```
flows.json              Node-RED flows (6 tabs, generated)       settings.js, package.json
src/functions/*.js      readable source of every function node   tools/build_flows.py   flow generator
simulator/simulator.js  standalone simulator + dataset replay    tools/gen_dataset.py   dataset generator
data/sample_replay.csv  synthetic dataset (self-generated, seed 2026)
config/                 mosquitto.conf, influx_setup.iql, kafka-topics.txt
scripts/                setup.sh, start-infra.sh, stop-infra.sh, evidence.sh
tests/                  run_tests.js (unit + closed loop), loopback_smoke.js (end to end), harness.js
```

## Troubleshooting

| Symptom | Fix |
|---|---|
| `Java not found` | `brew install openjdk@17`, then add `/opt/homebrew/opt/openjdk@17/bin` to the PATH (or `source ~/.zshrc`) |
| Node-RED exits with `KafkaJSNonRetriableError` | Kafka was not running. Run `./scripts/start-infra.sh` first, then `npm start` |
| Port 1880 / 1883 / 8086 / 9092 in use | Stop the other process (`lsof -nP -iTCP:<port> -sTCP:LISTEN`) |
| Dashboard empty | Wait about 10 s after deploy. Check the debug panel and `logs/*.log`. Make sure tab 1 is enabled |
| InfluxDB errors `database not found` | Run `./scripts/start-infra.sh` again (it is idempotent) |
| History table empty | The continuous query writes after the first full minute |

## Known limitations

See the report (section 7): single broker without replication, no TLS or authentication, Node-RED is a single process, the Kafka producer node drops messages while Kafka is unreachable, continuous queries do not back-fill late data, simulated (not real) sensors.
