#!/usr/bin/env bash
# Stops everything that start-infra.sh started (Kafka first, then ZooKeeper).
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
stop_pid() { [ -f "$ROOT/.run/$1.pid" ] && kill "$(cat "$ROOT/.run/$1.pid")" 2>/dev/null && echo "  stopped $1"; rm -f "$ROOT/.run/$1.pid"; return 0; }
echo "Stopping Kafka, ZooKeeper, Mosquitto, InfluxDB ..."
stop_pid kafka; sleep 5; stop_pid zookeeper; stop_pid mosquitto; stop_pid influxd
command -v brew >/dev/null 2>&1 && brew services stop influxdb@1 >/dev/null 2>&1 && echo "  stopped influxdb@1 (brew service)"
echo "Done. (Stop Node-RED with Ctrl+C in its terminal.)"
