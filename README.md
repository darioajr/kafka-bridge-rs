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

conformance/run.py                          # both stacks must be up, without the KAFKA_* settings below

lab/certs.sh                                # configuration variants need a secured broker, Keycloak and a KDC
for i in java rust; do lab/stack.sh down $i; KAFKA_SECURE=1 KAFKA_OAUTH=1 KAFKA_KERBEROS=1 lab/stack.sh up $i; done
conformance/variants.py                     # about 25 minutes; `--shard 1/4` runs a part, `kerberos` one variant

bench/all.sh                                # more than three hours; stops and starts the stacks itself
bench/report.py
```

`lab/observability.sh up` adds Prometheus, Grafana (dashboard "Kafka Bridge: Java and Rust") and Jaeger to the two
running stacks.

## Configuration

The settings of the Java bridge apply, including `kafka.*`, `kafka.producer.*`, `kafka.consumer.*`,
`kafka.admin.*`, environment overrides and Kafka's environment, file and directory and Strimzi's Kubernetes config providers. New ones:

| Setting | Default | Meaning |
|---|---|---|
| `bridge.producer.mode` | `shared` | `shared`: one Kafka producer for all connections. `per-connection`: one each, as in Java |
| `kafka.librdkafka.<name>` | | Passed to librdkafka as `<name>` |

Log levels come from the Log4j 2 properties file of the Java bridge, with its logger names, for example
`logger.send.name = http.openapi.operation.send` for the lines of one operation or `io.strimzi.kafka.bridge` for the
bridge. It is the file in `KAFKA_BRIDGE_LOG4J_OPTS` (`-Dlog4j2.configurationFile=`), else `log4j2.properties` next to
the configuration file, as the Strimzi operator mounts it, else the defaults of the Java image: two lines per request,
none for `/healthy`, `/ready` and `/metrics`. With `monitorInterval` set, changes apply without a restart. `RUST_LOG`,
for development, replaces all of this.

HTTPS (`http.ssl.*`) uses the OpenSSL of the image, as the Kafka clients do: it has the cipher suites and groups of the
Java bridge and follows the crypto policy of the system.

## Run it with the Strimzi operator

Set `spec.image` of a `KafkaBridge` resource. Nothing else changes; remove the line to go back to the Java bridge.

```yaml
apiVersion: kafka.strimzi.io/v1
kind: KafkaBridge
metadata:
  name: my-bridge
spec:
  image: quay.io/darioajr/kafka-bridge-rs:0.2.1
```

[`deploy/strimzi/kafka-bridge.yaml`](deploy/strimzi/kafka-bridge.yaml) is a complete example with TLS and SCRAM-SHA-512.
`lab/operator.sh up`, `test` and `down` check this on a local [kind](https://kind.sigs.k8s.io) cluster: six resources
(no authentication, TLS, SCRAM-SHA-512, SCRAM-SHA-256, PLAIN, `custom`, both metrics types, tracing and logging) first
run with the operator's Java image, then with this one, and have to give the same answers, metrics, spans and record
trace headers; a change of log levels in the resource must apply without a restart. See
[what the operator can configure](docs/compatibility.md#strimzi-cluster-operator).

## Deploy on OpenShift without the operator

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
| `src/oauth/`, `src/kerberos.rs`, `src/stores.rs` | OAUTHBEARER and Kerberos logins, JKS and PKCS#12 stores |
| `src/kafka_metrics.rs`, `src/jmx_exporter.rs`, `src/metrics.rs` | Kafka client metrics, the rules of the Prometheus JMX exporter |
| `src/tls.rs`, `src/openssl.rs` | HTTPS of the API server, TLS settings of the Kafka clients |
| `src/telemetry.rs`, `src/logging.rs` | OpenTelemetry tracing, Log4j 2 levels |
| `src/records.rs`, `src/json.rs` | JSON, text and binary formats, JSON written as Jackson does |
| `conformance/` | Differential tests against the Java bridge |
| `bench/` | k6 load, runner, raw results |
| `lab/` | Containers for both stacks, Keycloak, KDC, operator test |
| `image/` | Entry point for the operator, license collection |

## Release

The workflow [`image-quay.yml`](.github/workflows/image-quay.yml) tests, builds and scans every pull request, runs both
conformance suites against the Java bridge, and checks the dependencies with `cargo audit`. A tag publishes the image for
amd64 and arm64, with SBOM and provenance, to `quay.io/darioajr/kafka-bridge-rs`, and creates the GitHub release with
notes from the commit subjects. Nothing is published unless the tests, scans and conformance suites pass:

1. Once: create a Quay robot account with write permission, and store its name and token as the Actions secrets
   `QUAY_USERNAME` and `QUAY_PASSWORD`.
2. Set `version` in `Cargo.toml` and run `lab/dev.sh cargo check` to update `Cargo.lock`. Update the
   [changelog](CHANGELOG.md) with [git-cliff](https://git-cliff.org): `git cliff --tag v0.2.1 -o CHANGELOG.md`. Commit
   all three as `chore: release 0.2.1`.
3. `git tag v0.2.1 && git push origin v0.2.1`. The tag must match the version.

Quay makes new repositories private. After the first release, make this one public in its settings.

## License

[Apache License 2.0](LICENSE), the license of Strimzi and Apache Kafka. [NOTICE](NOTICE) names the material taken
from Strimzi. The image has the license texts of its dependencies in `/licenses`. Strimzi, Apache Kafka, Red Hat and OpenShift are trademarks of their owners, none of whom endorse this
project.
