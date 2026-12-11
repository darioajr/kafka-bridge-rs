#!/usr/bin/env bash
# Prometheus (http://localhost:9090), Grafana (http://localhost:3000) and Jaeger (http://localhost:16686) for both
# lab stacks, which must be up. Restarts the bridges with metrics and tracing on.
#   lab/observability.sh up|down
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
podman rm -f kbrs-prometheus kbrs-grafana kbrs-jaeger >/dev/null 2>&1 || true
[ "${1:?up|down}" = down ] && exit 0
both=(--network kbrs-java --network kbrs-rust)
podman run -d --name kbrs-jaeger "${both[@]}" -p 127.0.0.1:16686:16686 docker.io/jaegertracing/jaeger:latest >/dev/null
podman run -d --name kbrs-prometheus "${both[@]}" -p 127.0.0.1:9090:9090 \
  -v "$ROOT/observability/prometheus.yml:/etc/prometheus/prometheus.yml:ro" docker.io/prom/prometheus:latest >/dev/null
# Anonymous read access is for this local lab only.
podman run -d --name kbrs-grafana "${both[@]}" -p 127.0.0.1:3000:3000 \
  -e GF_AUTH_ANONYMOUS_ENABLED=true -e GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer \
  -v "$ROOT/observability/grafana/provisioning:/etc/grafana/provisioning:ro" \
  -v "$ROOT/observability/grafana/dashboards:/var/lib/grafana/dashboards:ro" docker.io/grafana/grafana:latest >/dev/null
mkdir -p "$ROOT/target"
{ cat "$ROOT/lab/config/bridge.properties"; printf 'bridge.metrics=jmxPrometheusExporter\nbridge.tracing=opentelemetry\n'; } \
  > "$ROOT/target/observed.properties"
for i in java rust; do
  BRIDGE_ENV="OTEL_SERVICE_NAME=bridge-$i OTEL_EXPORTER_OTLP_ENDPOINT=http://kbrs-jaeger:4317" \
    "$ROOT/lab/stack.sh" bridge "$i" "$ROOT/target/observed.properties"
done
