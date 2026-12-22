#!/usr/bin/env bash
# Prints the evidence for F2/F3 in one go (for screenshots): Kafka topic and consumer lag, InfluxDB schema and data.
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
K="$KAFKA_HOME/bin"
q() { "$INFLUX_BIN" -precision rfc3339 -database pks -execute "$1"; }
echo "=== 1. Kafka topic sensor-raw (partitions, leader, replicas) ==="
"$K/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --describe --topic sensor-raw
echo; echo "=== 2. Consumer group iot-sink (CURRENT-OFFSET, LOG-END-OFFSET, LAG per partition) ==="
"$K/kafka-consumer-groups.sh" --bootstrap-server "$BOOTSTRAP" --describe --group iot-sink
echo; echo "=== 3. InfluxDB retention policies and continuous query (downsampling) ==="
q 'SHOW RETENTION POLICIES ON "pks"'; q 'SHOW CONTINUOUS QUERIES'
echo; echo "=== 4. Schema ==="
q 'SHOW MEASUREMENTS'; q 'SHOW TAG KEYS'; q 'SHOW FIELD KEYS'
echo; echo "=== 5. Points per 10 s over the last 5 minutes (8 devices x 10 s = about 80 when complete; 0 = a gap) ==="
q 'SELECT count("value") FROM "pks"."raw_7d"."sensor_reading" WHERE time > now() - 5m GROUP BY time(10s) fill(0)'
echo; echo "=== 6. Latest 1-minute aggregates (written by the continuous query) ==="
q 'SELECT * FROM "pks"."agg_90d"."sensor_reading_1m" ORDER BY time DESC LIMIT 8'
echo; echo "=== 7. Latest alert and actuator events ==="
q 'SELECT * FROM "pks"."events_365d"."alert_event" ORDER BY time DESC LIMIT 8'
q 'SELECT * FROM "pks"."events_365d"."actuator_event" ORDER BY time DESC LIMIT 8'
