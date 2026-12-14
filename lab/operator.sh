#!/usr/bin/env bash
# Checks that the Strimzi Cluster Operator can run the Rust bridge by changing nothing but spec.image.
#   lab/operator.sh up      a local kind cluster with the operator and Kafka
#   lab/operator.sh test    runs six KafkaBridge resources with the Java image, then with ours, and compares answers,
#                           Kafka client metrics, spans and a change of log levels
#   lab/operator.sh down    deletes the cluster
# Needs kind, kubectl, openssl and Podman (or ENGINE=docker). Uses its own kubeconfig, never the current context.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
ENGINE="${ENGINE:-podman}"
IMAGE="${IMAGE:-localhost/kafka-bridge-rs:latest}"
OPERATOR_VERSION="${OPERATOR_VERSION:-1.3.1}"
CLUSTER=kbrs-operator
WORK="$ROOT/target/operator"
export KUBECONFIG="$WORK/kubeconfig" KIND_EXPERIMENTAL_PROVIDER="$ENGINE"
BRIDGES=(plain scram mutual scram256 plainauth custom)
JAEGER_IMAGE=docker.io/jaegertracing/jaeger:latest
mkdir -p "$WORK"
k() { kubectl -n kafka "$@"; }

up() {
  kind create cluster --name "$CLUSTER" --wait 180s
  kubectl create namespace kafka
  "$ENGINE" image exists "$JAEGER_IMAGE" || "$ENGINE" pull -q "$JAEGER_IMAGE" >/dev/null
  "$ENGINE" save -o "$WORK/jaeger.tar" "$JAEGER_IMAGE"
  kind load image-archive "$WORK/jaeger.tar" --name "$CLUSTER"; rm -f "$WORK/jaeger.tar"
  curl -sfL "https://github.com/strimzi/strimzi-kafka-operator/releases/download/$OPERATOR_VERSION/strimzi-cluster-operator-$OPERATOR_VERSION.yaml" \
    | sed 's/namespace: myproject/namespace: kafka/' > "$WORK/operator.yaml"
  # The second pass creates what depends on resource definitions that were not served yet in the first one.
  kubectl apply --server-side -n kafka -f "$WORK/operator.yaml" >/dev/null 2>&1 || { sleep 10; kubectl apply --server-side -n kafka -f "$WORK/operator.yaml" >/dev/null; }
  k rollout status deployment/strimzi-cluster-operator --timeout=300s
  k apply -f "$ROOT/lab/operator/kafka.yaml"
  k wait kafka/my-cluster --for=condition=Ready --timeout=600s
  k wait kafkauser/scram kafkauser/mutual kafkauser/scram256 --for=condition=Ready --timeout=120s
  broker bin/kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type users --entity-name scram256 \
    --add-config 'SCRAM-SHA-256=[password=scram256-secret]' >/dev/null
  k create configmap bridge-metrics --from-file=metrics-config.yml="$ROOT/src/jmx_metrics_config.yaml"
  openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj "/CN=mutual-bridge-service" \
    -keyout "$WORK/tls.key" -out "$WORK/tls.crt" 2>/dev/null
  k create secret tls bridge-https --cert="$WORK/tls.crt" --key="$WORK/tls.key"
}

# Waits until all pods of a bridge run the image and are ready.
settled() {
  local name="$1" image="$2" images
  for _ in $(seq 1 150); do
    images="$(k get pods -l "strimzi.io/cluster=$name,strimzi.io/kind=KafkaBridge" \
      -o jsonpath='{range .items[*]}{.spec.containers[0].image} {.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' | sort -u)"
    [ "$images" = "$image True" ] && return 0
    sleep 2
  done
  echo "$name is not ready with $image:" >&2
  k get pods >&2
  k logs "deployment/$name-bridge" --tail=40 >&2 || true
  return 1
}

broker() { k exec -i my-cluster-node-0 -c kafka -- "$@"; }

# Trace headers of records, decoded and without their IDs.
mask_traces() {
  python3 -c 'import base64, re, sys
ids = lambda m: re.sub(r"-[0-9a-f]{32}-[0-9a-f]{16}-", "-<trace>-<span>-", base64.b64decode(m[1]).decode())
sys.stdout.write(re.sub(r"(?<=\"key\":\"traceparent\",\"value\":)\"([^\"]+)\"", lambda m: "\"" + ids(m) + "\"", sys.stdin.read()))'
}

# Prints the answers of one bridge. Names and timestamps that differ between runs are replaced.
answers() {
  local name="$1" run="$2" url="http://$1-bridge-service:8080" topic="t-$1-$2" metrics=""
  [ "$name" = mutual ] && url="https://$name-bridge-service:8443"
  [ "$name" = scram256 ] && metrics="http://$name-bridge-service:8081/metrics"
  broker bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic "$topic" --partitions 1 >/dev/null 2>&1
  broker env URL="$url" TOPIC="$topic" METRICS="$metrics" bash -s <<'REQUESTS' | sed -E "s/$topic/TOPIC/g; s/\"timestamp\":[0-9]+/\"timestamp\":0/g" | mask_traces
json='application/vnd.kafka.json.v2+json'; v2='application/vnd.kafka.v2+json'
call() { echo "# $1"; shift; curl -sk -m 30 -w '\n%{http_code} %{content_type}\n' "$@"; }
call produce "$URL/topics/$TOPIC" -H "Content-Type: $json" -d '{"records":[{"key":"k","value":{"n":1}},{"value":"two"}]}'
call topic "$URL/topics/$TOPIC/partitions"
call unknown "$URL/topics/none-$TOPIC"
call invalid "$URL/topics/$TOPIC" -H "Content-Type: $json" -d '{"records":[{"key":"no value"}]}'
call malformed "$URL/topics/$TOPIC" -H "Content-Type: $json" -d '{'
call create "$URL/consumers/g-$TOPIC" -H "Content-Type: $v2" -d '{"name":"c","format":"json","auto.offset.reset":"earliest"}'
call subscribe "$URL/consumers/g-$TOPIC/instances/c/subscription" -H "Content-Type: $v2" -d "{\"topics\":[\"$TOPIC\"]}"
for _ in $(seq 1 20); do
  records="$(curl -sk -m 30 "$URL/consumers/g-$TOPIC/instances/c/records?timeout=1000" -H "Accept: $json")"
  [ "$records" != "[]" ] && break
done
echo "# records"; echo "$records"
call commit -X POST "$URL/consumers/g-$TOPIC/instances/c/offsets"
if [ -n "$METRICS" ]; then  # the consumer's metrics, while it exists; librdkafka reports every 5 seconds
  sleep 6; curl -sk -m 30 "$URL/consumers/g-$TOPIC/instances/c/records?timeout=1000" -H "Accept: $json" >/dev/null
  curl -s -m 30 "$METRICS" | grep -oE '^[a-z_]+' | grep kafka_consumer | sort -u > "/tmp/metrics-$TOPIC"
fi
call delete -X DELETE "$URL/consumers/g-$TOPIC/instances/c"
call cors "$URL/topics/$TOPIC" -H 'Origin: https://ok.example' -o /dev/null -D - | grep -iE '^#|access-control' | tr -d '\r' | tr 'A-Z' 'a-z' | sort
REQUESTS
  echo "# committed"
  broker bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group "g-$topic" 2>/dev/null \
    | awk '$1 ~ /^g-/ {print $3, $4, $5, $6}'
}

# Names of the spans that the tracing bridge sent since a time.
span_names() {
  broker curl -s -m 30 "http://jaeger:16686/api/v3/traces?query.service_name=plainauth-bridge&query.start_time_min=$1&query.start_time_max=2100-01-01T00:00:00Z&query.search_depth=1000" \
    | python3 -c 'import json, sys
spans = [s for rs in json.load(sys.stdin).get("result", {}).get("resourceSpans", []) for ss in rs["scopeSpans"] for s in ss["spans"]]
print("\n".join(sorted({s["name"].replace(sys.argv[1], "TOPIC") for s in spans})))' "t-plainauth-$2"
}

# Changes the log levels of a running bridge: its next requests are logged, by the same pod.
log_levels_change() {
  local pod; pod="$(k get pods -l strimzi.io/cluster=mutual -o jsonpath='{.items[0].metadata.name}')"
  k patch kafkabridge mutual --type merge -p '{"spec":{"logging":{"loggers":{"rootLogger.level":"INFO","logger.bridge.level":"INFO"}}}}' >/dev/null
  for _ in $(seq 1 60); do
    broker curl -sk -m 10 -o /dev/null https://mutual-bridge-service:8443/topics
    k logs "$pod" -c mutual-bridge --since=10s 2>/dev/null | grep -q " INFO " && break
    sleep 5
  done
  k logs "$pod" -c mutual-bridge --since=10s | grep -q " INFO " && [ "$(k get pods -l strimzi.io/cluster=mutual -o jsonpath='{.items[*].metadata.name}')" = "$pod" ]
}

check() { if [ "$1" = 0 ]; then echo "ok      $2"; else echo "FAILED  $2"; failures=$((failures + 1)); fi; }

run_tests() {
  local failures=0 name java ours run status metrics logs since
  run="$(date +%H%M%S)"
  # A tag other than "latest", so that the node uses the loaded image and does not pull.
  ours="localhost/kafka-bridge-rs:test-$run"
  "$ENGINE" tag "$IMAGE" "$ours"
  "$ENGINE" save -o "$WORK/image.tar" "$ours"
  kind load image-archive "$WORK/image.tar" --name "$CLUSTER"
  rm -f "$WORK/image.tar"; "$ENGINE" rmi "$ours" >/dev/null

  k delete kafkabridge --all --wait >/dev/null
  # Their deployments and pods are removed later. The operator would take the old deployment for the new one.
  k wait --for=delete deployment,pod -l strimzi.io/kind=KafkaBridge --timeout=180s >/dev/null 2>&1 || true
  k apply -f "$ROOT/lab/operator/bridges.yaml"
  java="$(k get deployment strimzi-cluster-operator -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="STRIMZI_DEFAULT_KAFKA_BRIDGE_IMAGE")].value}')"
  for name in "${BRIDGES[@]}"; do
    settled "$name" "$java"; since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"; answers "$name" "java-$run" > "$WORK/$name.java"
    [ "$name" = plainauth ] && { sleep 3; span_names "$since" "java-$run" > "$WORK/spans.java"; }
  done
  broker cat "/tmp/metrics-t-scram256-java-$run" > "$WORK/metrics.java"
  for name in "${BRIDGES[@]}"; do k patch kafkabridge "$name" --type merge -p "{\"spec\":{\"image\":\"$ours\"}}"; done
  for name in "${BRIDGES[@]}"; do
    settled "$name" "$ours"; since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"; answers "$name" "rust-$run" > "$WORK/$name.rust"
    [ "$name" = plainauth ] && { sleep 3; span_names "$since" "rust-$run" > "$WORK/spans.rust"; }
    status=0; diff "$WORK/$name.java" "$WORK/$name.rust" || status=1
    check "$status" "$name: same answers as $java"
    status=0; grep -q '"value":{"n":1}' "$WORK/$name.rust" || status=1
    check "$status" "$name: records were produced and consumed"
    status=0; k wait "kafkabridge/$name" --for=condition=Ready --timeout=60s >/dev/null || status=1
    check "$status" "$name: resource is Ready"
    status=0; [ "$(k get pods -l "strimzi.io/cluster=$name" -o jsonpath='{.items[*].status.containerStatuses[0].restartCount}')" = 0 ] || status=1
    check "$status" "$name: no restarts"
  done
  broker cat "/tmp/metrics-t-scram256-rust-$run" > "$WORK/metrics.rust"
  status=0; [ -s "$WORK/metrics.rust" ] && [ -z "$(comm -13 "$WORK/metrics.java" "$WORK/metrics.rust")" ] || status=1
  check "$status" "scram256: consumer metrics of the exporter rules, $(wc -l < "$WORK/metrics.rust" | tr -d ' ') names, all also in Java"
  status=0; [ -s "$WORK/spans.rust" ] && diff "$WORK/spans.java" "$WORK/spans.rust" || status=1
  check "$status" "plainauth: same span names: $(tr '\n' ',' < "$WORK/spans.rust")"
  metrics="$(broker curl -s http://scram-bridge-service:8081/metrics)"
  status=0; [[ "$metrics" == *strimzi_bridge_http_server_requests_total* ]] || status=1
  check "$status" "scram: metrics on the management port"
  logs="$(k logs deployment/mutual-bridge -c mutual-bridge)"
  status=0; [[ "$logs" != *" INFO "* ]] || status=1
  check "$status" "mutual: log level WARN of the resource is applied"
  status=0; log_levels_change || status=1
  check "$status" "mutual: new log levels apply without a restart"
  [ "$failures" = 0 ]
}

case "${1:-}" in
  up) up ;;
  test) run_tests ;;
  down) kind delete cluster --name "$CLUSTER" ;;
  *) echo "usage: $0 up|test|down" >&2; exit 2 ;;
esac
