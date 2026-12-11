#!/usr/bin/env bash
# Starts/stops one isolated stack (network + Kafka broker + bridge) per implementation.
#   lab/stack.sh up java|rust [properties-file]
#   lab/stack.sh down java|rust
# Optional environment: BRIDGE_CPUS, BRIDGE_MEM, BRIDGE_CPUSET, KAFKA_CPUSET, BRIDGE_ENV ("K=V K=V"),
# JAVA_IMAGE, RUST_IMAGE. KAFKA_SECURE=1 adds authorization and two TLS listeners to the broker: 9094 with SASL
# (users bridge/bridge-secret) and 9095 with client certificates.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
KAFKA_IMAGE="${KAFKA_IMAGE:-docker.io/apache/kafka:4.1.0}"
JAVA_IMAGE="${JAVA_IMAGE:-quay.io/strimzi/kafka-bridge:1.3.0}"
RUST_IMAGE="${RUST_IMAGE:-localhost/kafka-bridge-rs:latest}"

action="${1:?up|down|bridge}"; impl="${2:?java|rust}"
props="${3:-$ROOT/lab/config/bridge.properties}"
props="$(cd "$(dirname "$props")" && pwd)/$(basename "$props")"
net="kbrs-$impl"; kafka="kbrs-kafka-$impl"; bridge="kbrs-bridge-$impl"
case "$impl" in
  java) api=18080; mgmt=18081; image="$JAVA_IMAGE";
        cmd=(/opt/strimzi/bin/kafka_bridge_run.sh --config-file=/config/bridge.properties) ;;
  rust) api=28080; mgmt=28081; image="$RUST_IMAGE"; 
        cmd=(/usr/local/bin/kafka-bridge-rs --config-file=/config/bridge.properties) ;;
  *) echo "unknown implementation: $impl" >&2; exit 2 ;;
esac

secure=()
if [ -n "${KAFKA_SECURE:-}" ]; then
  jaas=org.apache.kafka.common.security
  secure=(
    -v "$ROOT/lab/certs:/etc/kafka/secrets:ro"
    -e "KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093,SASLTLS://:9094,MUTUAL://:9095"
    -e "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092,SASLTLS://kafka:9094,MUTUAL://kafka:9095"
    -e "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,SASLTLS:SASL_SSL,MUTUAL:SSL"
    -e "KAFKA_SASL_ENABLED_MECHANISMS=SCRAM-SHA-512,SCRAM-SHA-256,PLAIN"
    -e "KAFKA_LISTENER_NAME_SASLTLS_SCRAM___SHA___512_SASL_JAAS_CONFIG=$jaas.scram.ScramLoginModule required;"
    -e "KAFKA_LISTENER_NAME_SASLTLS_SCRAM___SHA___256_SASL_JAAS_CONFIG=$jaas.scram.ScramLoginModule required;"
    -e "KAFKA_LISTENER_NAME_SASLTLS_PLAIN_SASL_JAAS_CONFIG=$jaas.plain.PlainLoginModule required user_bridge=\"bridge-secret\";"
    -e KAFKA_LISTENER_NAME_MUTUAL_SSL_CLIENT_AUTH=required
    -e KAFKA_SSL_KEYSTORE_TYPE=PEM -e KAFKA_SSL_KEYSTORE_LOCATION=/etc/kafka/secrets/kafka.pem
    -e KAFKA_SSL_TRUSTSTORE_TYPE=PEM -e KAFKA_SSL_TRUSTSTORE_LOCATION=/etc/kafka/secrets/ca.crt
    -e KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer
    -e KAFKA_SUPER_USERS=User:ANONYMOUS
  )
fi

start_kafka() {
  podman network exists "$net" || podman network create "$net" >/dev/null
  podman container exists "$kafka" && return 0
  podman run -d --name "$kafka" --network "$net" --network-alias kafka \
    ${KAFKA_CPUSET:+--cpuset-cpus "$KAFKA_CPUSET"} --memory 2g \
    -e KAFKA_HEAP_OPTS="-Xms1g -Xmx1g" \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
    -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092 \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
    -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
    ${secure[@]+"${secure[@]}"} \
    "$KAFKA_IMAGE" >/dev/null
  for _ in $(seq 1 60); do
    podman exec "$kafka" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "Kafka did not start" >&2; podman logs --tail 30 "$kafka" >&2; return 1
}

start_bridge() {
  podman rm -f "$bridge" >/dev/null 2>&1 || true
  local certs=(); [ -d "$ROOT/lab/certs" ] && certs=(-v "$ROOT/lab/certs:/certs:ro")
  local envs=(); for e in ${BRIDGE_ENV:-}; do envs+=(-e "${e//@/ }"); done  # "@" stands for a space inside a value
  podman run -d --name "$bridge" --network "$net" -p "$api:8080" -p "$mgmt:8081" \
    ${BRIDGE_CPUS:+--cpus "$BRIDGE_CPUS"} ${BRIDGE_MEM:+--memory "$BRIDGE_MEM"} \
    ${BRIDGE_CPUSET:+--cpuset-cpus "$BRIDGE_CPUSET"} \
    ${envs[@]+"${envs[@]}"} -v "$props:/config/bridge.properties:ro" \
    ${certs[@]+"${certs[@]}"} "$image" "${cmd[@]}" >/dev/null
  for _ in $(seq 1 300); do
    curl -fs "http://localhost:$mgmt/ready" >/dev/null 2>&1 && return 0
    sleep 0.1
  done
  echo "$bridge did not become ready" >&2; podman logs --tail 40 "$bridge" >&2; return 1
}

case "$action" in
  up) start_kafka; start_bridge; echo "$impl up: api=http://localhost:$api management=http://localhost:$mgmt" ;;
  bridge) start_bridge ;;
  down) podman rm -f "$bridge" "$kafka" >/dev/null 2>&1 || true; podman network rm -f "$net" >/dev/null 2>&1 || true ;;
  *) echo "unknown action: $action" >&2; exit 2 ;;
esac
