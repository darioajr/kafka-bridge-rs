# kafka-bridge-rs

An experimental Rust implementation of the [Strimzi Kafka Bridge](https://github.com/strimzi/strimzi-kafka-bridge)
HTTP API, built to find out what the Java/Vert.x bridge would gain from a rewrite. It reads the same configuration
file and answers the same [HTTP API](https://strimzi.io/docs/bridge/latest/full). It is not a Strimzi project and it
has never run in production.

- [Measured results](docs/results.md), compared with the targets set at the start
- [Compatibility](docs/compatibility.md): what was checked, differences and what is not supported

Built with Axum, Tokio, rust-rdkafka (librdkafka), Serde, OpenTelemetry and the Prometheus client, on a UBI 9 micro
base image.

## Try it

Only Podman, `curl` and Python 3 are needed. Compilers run in containers.

```sh
podman build -t localhost/kafka-bridge-rs:latest .
lab/stack.sh up rust        # network, broker and bridge; API on http://localhost:28080
lab/stack.sh up java        # the same with the Java bridge, isolated; API on http://localhost:18080

podman exec kbrs-kafka-rust /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic demo
curl -s http://localhost:28080/topics/demo -H 'Content-Type: application/vnd.kafka.json.v2+json' \
  -d '{"records":[{"key":"k","value":{"hello":"world"}}]}'
# {"offsets":[{"partition":0,"offset":0}]}

lab/stack.sh down rust; lab/stack.sh down java
```

Outside of the lab: `kafka-bridge-rs --config-file=bridge.properties`.

## Check it

```sh
lab/dev.sh cargo test                       # unit tests
lab/dev.sh cargo clippy --all-targets

conformance/run.py                          # both stacks must be up

lab/certs.sh                                # configuration variants need a secured broker
for i in java rust; do lab/stack.sh down $i; KAFKA_SECURE=1 lab/stack.sh up $i; done
conformance/variants.py

bench/all.sh                                # more than three hours; stops and starts the stacks itself
bench/report.py
```

`lab/observability.sh up` adds Prometheus, Grafana (dashboard "Kafka Bridge: Java and Rust") and Jaeger to the two
running stacks.

## Configuration

The settings of the Java bridge apply, including `kafka.*`, `kafka.producer.*`, `kafka.consumer.*`,
`kafka.admin.*`, environment overrides and Kafka's environment, file and directory config providers. New ones:

| Setting | Default | Meaning |
|---|---|---|
| `bridge.producer.mode` | `shared` | `shared`: one Kafka producer for all connections. `per-connection`: one each, as in Java |
| `kafka.librdkafka.<name>` | | Passed to librdkafka as `<name>` |

`RUST_LOG` sets the log level (default `info`, which logs two lines per request like the Java bridge).

## Deploy on OpenShift

[`deploy/openshift`](deploy/openshift) has a binary build, deployment, service and service monitor for a cluster
managed by Strimzi. It runs under the `restricted-v2` security context constraint by design, but has not been
deployed to a cluster yet. The bridge does not authenticate HTTP clients, so `route.yaml` is not applied by default.

```sh
oc apply -k deploy/openshift
oc start-build kafka-bridge-rs --from-dir=. --follow
```

## Layout

| Path | Content |
|---|---|
| `src/http.rs` | Routes, request validation, handlers |
| `src/schema.rs`, `resources/openapi.json` | Validation against the API contract, with the error texts of Vert.x |
| `src/consumer.rs`, `src/producer.rs`, `src/admin.rs` | Semantics of the Java clients on top of librdkafka |
| `src/kafka.rs`, `src/config.rs` | Configuration and error translation |
| `src/records.rs`, `src/json.rs` | JSON, text and binary formats, JSON written as Jackson does |
| `conformance/` | Differential tests against the Java bridge |
| `bench/` | k6 load, runner, raw results |
| `lab/` | Containers for both stacks |

## License

[Apache License 2.0](LICENSE), the license of Strimzi and Apache Kafka. [NOTICE](NOTICE) names the material taken
from Strimzi. Strimzi, Apache Kafka, Red Hat and OpenShift are trademarks of their owners, none of whom endorse this
project.
