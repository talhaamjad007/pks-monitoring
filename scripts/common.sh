#!/usr/bin/env bash
# Shared settings for the helper scripts.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KAFKA_HOME="${KAFKA_HOME:-$HOME/kafka}"
KAFKA_VERSION="${KAFKA_VERSION:-3.9.1}"
BOOTSTRAP="${BOOTSTRAP:-localhost:9092}"
if command -v brew >/dev/null 2>&1; then BREW_PREFIX="$(brew --prefix)"; else BREW_PREFIX="/usr/local"; fi
MOSQUITTO_BIN="$(command -v mosquitto || echo "$BREW_PREFIX/opt/mosquitto/sbin/mosquitto")"
INFLUX_BIN="$(command -v influx || echo "$BREW_PREFIX/opt/influxdb@1/bin/influx")"
INFLUXD_BIN="$(command -v influxd || echo "$BREW_PREFIX/opt/influxdb@1/bin/influxd")"
mkdir -p "$ROOT/logs" "$ROOT/.run"

port_open() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }
wait_port() {   # wait_port <port> <name> <seconds>
  local i=0
  until port_open "$1"; do
    i=$((i + 1)); [ "$i" -gt "$3" ] && { echo "  !! $2 did not open port $1 within $3 s (see logs/)"; return 1; }
    sleep 1
  done
  echo "  ok $2 is listening on port $1"
}
