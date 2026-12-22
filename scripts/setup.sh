#!/usr/bin/env bash
# One-time setup: downloads Kafka (ZooKeeper mode), writes its configuration and installs the Node-RED dependencies.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

echo "[1/3] Kafka $KAFKA_VERSION in $KAFKA_HOME"
if [ ! -x "$KAFKA_HOME/bin/kafka-server-start.sh" ]; then
  TGZ="kafka_2.13-$KAFKA_VERSION.tgz"
  curl -L -o "/tmp/$TGZ" "https://archive.apache.org/dist/kafka/$KAFKA_VERSION/$TGZ"
  tar -xzf "/tmp/$TGZ" -C /tmp
  mv "/tmp/kafka_2.13-$KAFKA_VERSION" "$KAFKA_HOME"
else
  echo "  already installed"
fi

echo "[2/3] Kafka configuration (data directories, single local broker)"
sedi() { if sed --version >/dev/null 2>&1; then sed -i "$@"; else sed -i '' "$@"; fi; }   # GNU or BSD sed
sedi "s|^dataDir=.*|dataDir=$KAFKA_HOME/zookeeper-data|" "$KAFKA_HOME/config/zookeeper.properties"
sedi "s|^log.dirs=.*|log.dirs=$KAFKA_HOME/kafka-logs|" "$KAFKA_HOME/config/server.properties"
sedi "s|^zookeeper.connect=.*|zookeeper.connect=127.0.0.1:2181|" "$KAFKA_HOME/config/server.properties"
if ! grep -q "^advertised.listeners=PLAINTEXT://localhost:9092" "$KAFKA_HOME/config/server.properties"; then
  printf 'listeners=PLAINTEXT://localhost:9092\nadvertised.listeners=PLAINTEXT://localhost:9092\n' >> "$KAFKA_HOME/config/server.properties"
fi

echo "[3/3] Node-RED and its nodes (npm install)"
( cd "$ROOT" && npm install --no-audit --no-fund )
echo "Setup finished. Next: ./scripts/start-infra.sh"
