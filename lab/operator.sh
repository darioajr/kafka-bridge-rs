#!/usr/bin/env bash
# Checks that the Strimzi Cluster Operator can run the Rust bridge by changing nothing but spec.image.
#   lab/operator.sh up      a local kind cluster with the operator and Kafka
#   lab/operator.sh test    runs three KafkaBridge resources with the Java image, then with ours, and compares answers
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
BRIDGES=(plain scram mutual)
mkdir -p "$WORK"
k() { kubectl -n kafka "$@"; }

up() {
  kind create cluster --name "$CLUSTER" --wait 180s
  kubectl create namespace kafka
  curl -sfL "https://github.com/strimzi/strimzi-kafka-operator/releases/download/$OPERATOR_VERSION/strimzi-cluster-operator-$OPERATOR_VERSION.yaml" \
    | sed 's/namespace: myproject/namespace: kafka/' > "$WORK/operator.yaml"
  # The second pass creates what depends on resource definitions that were not served yet in the first one.
  kubectl apply --server-side -n kafka -f "$WORK/operator.yaml" >/dev/null 2>&1 || { sleep 10; kubectl apply --server-side -n kafka -f "$WORK/operator.yaml" >/dev/null; }
  k rollout status deployment/strimzi-cluster-operator --timeout=300s
  k apply -f "$ROOT/lab/operator/kafka.yaml"
  k wait kafka/my-cluster --for=condition=Ready --timeout=600s
  k wait kafkauser/scram kafkauser/mutual --for=condition=Ready --timeout=120s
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

# Prints the answers of one bridge. Names and timestamps that differ between runs are replaced.
answers() {
  local name="$1" run="$2" url="http://$1-bridge-service:8080" topic="t-$1-$2"
  [ "$name" = mutual ] && url="https://$name-bridge-service:8443"
  broker bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic "$topic" --partitions 1 >/dev/null 2>&1
  broker env URL="$url" TOPIC="$topic" bash -s <<'REQUESTS' | sed -E "s/$topic/TOPIC/g; s/\"timestamp\":[0-9]+/\"timestamp\":0/g"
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
call delete -X DELETE "$URL/consumers/g-$TOPIC/instances/c"
call cors "$URL/topics/$TOPIC" -H 'Origin: https://ok.example' -o /dev/null -D - | grep -iE '^#|access-control' | tr -d '\r' | tr 'A-Z' 'a-z' | sort
REQUESTS
  echo "# committed"
  broker bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group "g-$topic" 2>/dev/null \
    | awk '$1 ~ /^g-/ {print $3, $4, $5, $6}'
}

check() { if [ "$1" = 0 ]; then echo "ok      $2"; else echo "FAILED  $2"; failures=$((failures + 1)); fi; }

run_tests() {
  local failures=0 name java ours run status metrics logs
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
  for name in "${BRIDGES[@]}"; do settled "$name" "$java"; answers "$name" "java-$run" > "$WORK/$name.java"; done
  for name in "${BRIDGES[@]}"; do k patch kafkabridge "$name" --type merge -p "{\"spec\":{\"image\":\"$ours\"}}"; done
  for name in "${BRIDGES[@]}"; do
    settled "$name" "$ours"; answers "$name" "rust-$run" > "$WORK/$name.rust"
    status=0; diff "$WORK/$name.java" "$WORK/$name.rust" || status=1
    check "$status" "$name: same answers as $java"
    status=0; grep -q '"value":{"n":1}' "$WORK/$name.rust" || status=1
    check "$status" "$name: records were produced and consumed"
    status=0; k wait "kafkabridge/$name" --for=condition=Ready --timeout=60s >/dev/null || status=1
    check "$status" "$name: resource is Ready"
    status=0; [ "$(k get pods -l "strimzi.io/cluster=$name" -o jsonpath='{.items[*].status.containerStatuses[0].restartCount}')" = 0 ] || status=1
    check "$status" "$name: no restarts"
  done
  metrics="$(broker curl -s http://scram-bridge-service:8081/metrics)"
  status=0; [[ "$metrics" == *strimzi_bridge_http_server_requests_total* ]] || status=1
  check "$status" "scram: metrics on the management port"
  logs="$(k logs deployment/mutual-bridge -c mutual-bridge)"
  status=0; [[ "$logs" != *" INFO "* ]] || status=1
  check "$status" "mutual: log level WARN of the resource is applied"
  [ "$failures" = 0 ]
}

case "${1:-}" in
  up) up ;;
  test) run_tests ;;
  down) kind delete cluster --name "$CLUSTER" ;;
  *) echo "usage: $0 up|test|down" >&2; exit 2 ;;
esac
