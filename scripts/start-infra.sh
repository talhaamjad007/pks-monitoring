#!/usr/bin/env bash
# Starts Mosquitto, InfluxDB, ZooKeeper and Kafka; creates the Kafka topics and the InfluxDB schema.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
command -v java >/dev/null 2>&1 || { echo "Java not found. Install it first, e.g.: brew install openjdk@17 (and add it to PATH)"; exit 1; }

echo "[1/4] Mosquitto (MQTT broker, port 1883)"
if port_open 1883; then echo "  already running"; else
  sed "s|@DATA@|$ROOT/.run|" "$ROOT/config/mosquitto.conf" > "$ROOT/.run/mosquitto.conf"
  nohup "$MOSQUITTO_BIN" -c "$ROOT/.run/mosquitto.conf" > "$ROOT/logs/mosquitto.log" 2>&1 &
  echo $! > "$ROOT/.run/mosquitto.pid"
fi
wait_port 1883 Mosquitto 20

echo "[2/4] InfluxDB 1.x (port 8086)"
if port_open 8086; then echo "  already running"; else
  if command -v brew >/dev/null 2>&1; then brew services start influxdb@1 >/dev/null
  else nohup "$INFLUXD_BIN" > "$ROOT/logs/influxdb.log" 2>&1 & echo $! > "$ROOT/.run/influxd.pid"; fi
fi
wait_port 8086 InfluxDB 40

echo "[3/4] ZooKeeper (2181) and Kafka (9092)"
if port_open 2181; then echo "  ZooKeeper already running"; else
  nohup "$KAFKA_HOME/bin/zookeeper-server-start.sh" "$KAFKA_HOME/config/zookeeper.properties" > "$ROOT/logs/zookeeper.log" 2>&1 &
  echo $! > "$ROOT/.run/zookeeper.pid"
fi
wait_port 2181 ZooKeeper 40
if port_open 9092; then echo "  Kafka already running"; else
  nohup "$KAFKA_HOME/bin/kafka-server-start.sh" "$KAFKA_HOME/config/server.properties" > "$ROOT/logs/kafka.log" 2>&1 &
  echo $! > "$ROOT/.run/kafka.pid"
fi
wait_port 9092 Kafka 90
for i in $(seq 1 30); do "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --list >/dev/null 2>&1 && break; sleep 1; done

echo "[4/4] Kafka topics and InfluxDB schema"
grep -v '^#' "$ROOT/config/kafka-topics.txt" | while read -r topic parts rf; do
  [ -z "${topic:-}" ] && continue
  "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists --topic "$topic" --partitions "$parts" --replication-factor "$rf" 2>&1 | sed 's/^/  /'
done
while IFS= read -r stmt; do
  [ -z "$stmt" ] && continue
  "$INFLUX_BIN" -execute "$stmt" && echo "  ok: ${stmt:0:80}..."
done < "$ROOT/config/influx_setup.iql"

echo "Infrastructure is up. Next: npm start  (then open http://localhost:1880/pks/overview)"
