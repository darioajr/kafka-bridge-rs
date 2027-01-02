#!/usr/bin/env bash
# Starts/stops one isolated stack (network + Kafka broker + bridge) per implementation.
#   lab/stack.sh up java|rust [properties-file]
#   lab/stack.sh down java|rust
# Optional environment: BRIDGE_CPUS, BRIDGE_MEM, BRIDGE_CPUSET, KAFKA_CPUSET, BRIDGE_ENV ("K=V K=V"), BRIDGE_LOG4J
# (a Log4j 2 properties file for the bridge), BRIDGE_MOUNTS ("host-dir:container-dir ..." mounted read-only),
# JAVA_IMAGE, RUST_IMAGE. KAFKA_SECURE=1 adds authorization and two TLS listeners to the broker: 9094 with SASL
# (users bridge/bridge-secret) and 9095 with client certificates. KAFKA_OAUTH=1 (with KAFKA_SECURE=1) also starts
# Keycloak, shared by both stacks as http://keycloak:8080 and https://keycloak:8443 (realm kbrs, see lab/oauth), and
# adds listener 9096 with SASL/OAUTHBEARER, whose principal is the token's preferred_username. KAFKA_KERBEROS=1 (with
# KAFKA_SECURE=1) also starts a KDC, shared by both stacks as kdc:88 (realm KBRS.TEST, see lab/kerberos), whose key
# tables and krb5.conf are in target/kerberos, and adds listener 9097 with SASL/GSSAPI, which makes clients log in
# again every minute.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
KAFKA_IMAGE="${KAFKA_IMAGE:-docker.io/apache/kafka:4.1.0}"
JAVA_IMAGE="${JAVA_IMAGE:-quay.io/strimzi/kafka-bridge:1.3.0}"
RUST_IMAGE="${RUST_IMAGE:-localhost/kafka-bridge-rs:latest}"
KEYCLOAK_IMAGE="${KEYCLOAK_IMAGE:-quay.io/keycloak/keycloak:26.4}"
KDC_IMAGE=localhost/kbrs-kdc
JWKS=http://keycloak:8080/realms/kbrs/protocol/openid-connect/certs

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
  listeners="PLAINTEXT://:9092,CONTROLLER://:9093,SASLTLS://:9094,MUTUAL://:9095"
  advertised="PLAINTEXT://kafka:9092,SASLTLS://kafka:9094,MUTUAL://kafka:9095"
  protocols="CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,SASLTLS:SASL_SSL,MUTUAL:SSL"
  [ -n "${KAFKA_OAUTH:-}" ] && { listeners+=",OAUTH://:9096"; advertised+=",OAUTH://kafka:9096"; protocols+=",OAUTH:SASL_PLAINTEXT"; }
  [ -n "${KAFKA_KERBEROS:-}" ] && { listeners+=",KERBEROS://:9097"; advertised+=",KERBEROS://kafka:9097"; protocols+=",KERBEROS:SASL_PLAINTEXT"; }
  secure=(
    -v "$ROOT/lab/certs:/etc/kafka/secrets:ro"
    -e "KAFKA_LISTENERS=$listeners"
    -e "KAFKA_ADVERTISED_LISTENERS=$advertised"
    -e "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=$protocols"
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
  if [ -n "${KAFKA_OAUTH:-}" ]; then
    secure+=(
      -e KAFKA_LISTENER_NAME_OAUTH_SASL_ENABLED_MECHANISMS=OAUTHBEARER
      -e "KAFKA_LISTENER_NAME_OAUTH_OAUTHBEARER_SASL_JAAS_CONFIG=$jaas.oauthbearer.OAuthBearerLoginModule required;"
      -e "KAFKA_LISTENER_NAME_OAUTH_OAUTHBEARER_SASL_SERVER_CALLBACK_HANDLER_CLASS=$jaas.oauthbearer.OAuthBearerValidatorCallbackHandler"
      -e "KAFKA_SASL_OAUTHBEARER_JWKS_ENDPOINT_URL=$JWKS"
      -e KAFKA_SASL_OAUTHBEARER_SUB_CLAIM_NAME=preferred_username
    )
  fi
  if [ -n "${KAFKA_KERBEROS:-}" ]; then
    secure+=(
      -v "$ROOT/target/kerberos:/etc/kafka/kerberos:ro"
      -e KAFKA_LISTENER_NAME_KERBEROS_SASL_ENABLED_MECHANISMS=GSSAPI
      -e "KAFKA_LISTENER_NAME_KERBEROS_GSSAPI_SASL_JAAS_CONFIG=com.sun.security.auth.module.Krb5LoginModule required useKeyTab=true storeKey=true keyTab=\"/etc/kafka/kerberos/kafka.keytab\" principal=\"kafka/kafka@KBRS.TEST\";"
      -e KAFKA_SASL_KERBEROS_SERVICE_NAME=kafka
      -e KAFKA_LISTENER_NAME_KERBEROS_GSSAPI_CONNECTIONS_MAX_REAUTH_MS=60000
    )
  fi
  opts=""
  [ -n "${KAFKA_OAUTH:-}" ] && opts+=" -Dorg.apache.kafka.sasl.oauthbearer.allowed.urls=$JWKS"
  [ -n "${KAFKA_KERBEROS:-}" ] && opts+=" -Djava.security.krb5.conf=/etc/kafka/kerberos/krb5.conf"
  [ -n "$opts" ] && secure+=(-e "KAFKA_OPTS=${opts# }")
fi

# One Keycloak for both stacks, on a network of its own and joined to each stack's network.
start_keycloak() {
  podman network exists kbrs-oauth || podman network create kbrs-oauth >/dev/null
  if ! podman container exists kbrs-keycloak; then
    mkdir -p "$ROOT/target/keycloak"
    cert="$(grep -v -- ----- "$ROOT/lab/certs/oauth-client.crt" | tr -d '\n')"
    sed "s|@CLIENT_CERT@|$cert|" "$ROOT/lab/oauth/realm.json" > "$ROOT/target/keycloak/kbrs-realm.json"
    podman run -d --name kbrs-keycloak --network kbrs-oauth --network-alias keycloak \
      -e KC_BOOTSTRAP_ADMIN_USERNAME=admin -e KC_BOOTSTRAP_ADMIN_PASSWORD=admin \
      -v "$ROOT/target/keycloak:/opt/keycloak/data/import:ro" -v "$ROOT/lab/certs:/certs:ro" \
      "$KEYCLOAK_IMAGE" start-dev --import-realm --https-certificate-file=/certs/keycloak.crt \
      --https-certificate-key-file=/certs/keycloak.key >/dev/null
  fi
  for _ in $(seq 1 120); do
    podman logs kbrs-keycloak 2>&1 | grep "started in" >/dev/null && break
    sleep 1
  done
  podman logs kbrs-keycloak 2>&1 | grep "started in" >/dev/null || { echo "Keycloak did not start" >&2; podman logs --tail 30 kbrs-keycloak >&2; return 1; }
  podman network connect --alias keycloak "$net" kbrs-keycloak 2>/dev/null || true
}

stop_keycloak() {
  podman container exists kbrs-keycloak || return 0
  podman network disconnect -f "$net" kbrs-keycloak >/dev/null 2>&1 || true
  local nets; nets="$(podman inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}' kbrs-keycloak)"
  if [ "$(echo $nets)" = kbrs-oauth ]; then
    podman rm -f kbrs-keycloak >/dev/null; podman network rm -f kbrs-oauth >/dev/null 2>&1 || true
  fi
}

# One KDC for both stacks, like Keycloak. Each new KDC writes new key tables.
start_kdc() {
  podman network exists kbrs-kerberos || podman network create kbrs-kerberos >/dev/null
  if ! podman container exists kbrs-kdc; then
    podman image exists "$KDC_IMAGE" || podman build -q -t "$KDC_IMAGE" "$ROOT/lab/kerberos" >/dev/null
    mkdir -p "$ROOT/target/kerberos"
    podman run -d --name kbrs-kdc --network kbrs-kerberos --network-alias kdc \
      -v "$ROOT/target/kerberos:/keytabs" "$KDC_IMAGE" >/dev/null
  fi
  for _ in $(seq 1 60); do
    podman logs kbrs-kdc 2>&1 | grep "KDC ready" >/dev/null && break
    sleep 1
  done
  podman logs kbrs-kdc 2>&1 | grep "KDC ready" >/dev/null || { echo "KDC did not start" >&2; podman logs --tail 30 kbrs-kdc >&2; return 1; }
  podman network connect --alias kdc "$net" kbrs-kdc 2>/dev/null || true
}

stop_kdc() {
  podman container exists kbrs-kdc || return 0
  podman network disconnect -f "$net" kbrs-kdc >/dev/null 2>&1 || true
  local nets; nets="$(podman inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}' kbrs-kdc)"
  if [ "$(echo $nets)" = kbrs-kerberos ]; then
    podman rm -f kbrs-kdc >/dev/null; podman network rm -f kbrs-kerberos >/dev/null 2>&1 || true
  fi
}

start_kafka() {
  podman network exists "$net" || podman network create "$net" >/dev/null
  [ -n "${KAFKA_OAUTH:-}" ] && start_keycloak
  [ -n "${KAFKA_KERBEROS:-}" ] && start_kdc
  podman container exists "$kafka" && return 0
  # The command-line tools in this container must find the advertised name also while Podman restarts its DNS.
  podman run -d --name "$kafka" --network "$net" --network-alias kafka --add-host kafka:127.0.0.1 \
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
  for m in ${BRIDGE_MOUNTS:-}; do envs+=(-v "$m:ro"); done
  if [ -n "${BRIDGE_LOG4J:-}" ]; then  # the folder is mounted, so that changes to the file are seen
    envs+=(-v "$(cd "$(dirname "$BRIDGE_LOG4J")" && pwd):/logging:ro"
           -e "KAFKA_BRIDGE_LOG4J_OPTS=-Dlog4j2.configurationFile=file:/logging/$(basename "$BRIDGE_LOG4J")")
  fi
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
  down) podman rm -f "$bridge" "$kafka" >/dev/null 2>&1 || true; stop_keycloak; stop_kdc; podman network rm -f "$net" >/dev/null 2>&1 || true ;;
  *) echo "unknown action: $action" >&2; exit 2 ;;
esac
