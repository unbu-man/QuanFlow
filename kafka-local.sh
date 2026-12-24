#!/bin/bash
# One local Kafka 4.0 broker for this course. Never reformat an existing store.
set -eu
cd "$(dirname "$0")"
: "${KAFKA_HOME:?Set KAFKA_HOME to your extracted kafka_2.13-4.0.0 folder}"
mkdir -p var/kafka
conf="$PWD/var/kafka/server.properties"
cat > "$conf" <<PROPS
process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers=127.0.0.1:9093
listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093
advertised.listeners=PLAINTEXT://127.0.0.1:9092
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=$PWD/var/kafka/data
num.partitions=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
log.retention.hours=24
PROPS
export KAFKA_HEAP_OPTS="-Xms128m -Xmx384m"
storage="$KAFKA_HOME/bin/kafka-storage.sh"
if [ ! -d var/kafka/data ]; then
  "$storage" format --standalone -t "$("$storage" random-uuid)" -c "$conf"
fi
exec "$KAFKA_HOME/bin/kafka-server-start.sh" "$conf"
