#!/usr/bin/env bash
set -eu
umask 077
kafka="$HOME/iss-tools/kafka_2.13-3.9.2"
testdir="$HOME/bsky/person1-kafka-test"
mkdir -p "$testdir/data"
cat > "$testdir/server.properties" <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:19093
listeners=PLAINTEXT://127.0.0.1:19092,CONTROLLER://127.0.0.1:19093
advertised.listeners=PLAINTEXT://127.0.0.1:19092
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=$testdir/data
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
EOF
if [[ ! -f "$testdir/data/meta.properties" ]]; then
    "$kafka/bin/kafka-storage.sh" format -t "$("$kafka/bin/kafka-storage.sh" random-uuid)" -c "$testdir/server.properties"
fi
export KAFKA_HEAP_OPTS="-Xms192m -Xmx384m"
exec "$kafka/bin/kafka-server-start.sh" "$testdir/server.properties"
