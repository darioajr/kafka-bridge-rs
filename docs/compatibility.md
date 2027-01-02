# Compatibility with Strimzi Kafka Bridge 1.3.0

The reference is the image `quay.io/strimzi/kafka-bridge:1.3.0`, treated as a black box and started with the same
configuration file as the Rust bridge. Each bridge has its own network and broker (Apache Kafka 4.1.0).

## What is checked

| Suite | Checks | Identical | Accepted | Unexplained |
|---|---:|---:|---:|---:|
| `conformance/run.py` | 424 | 418 | 6 | 0 |
| `conformance/variants.py` | 513 | 490 | 23 | 0 |

A check compares status code, content type and body byte for byte. Only UUIDs, the current time and the order of
lists that Java returns in hash order are normalized. Side effects (records with partition, offset, headers and
timestamp, committed offsets, group state, topics) are read with Kafka's command line tools, not through the bridge.

- **`run.py`**: routing, OpenAPI document, topic administration, request validation with all error texts, JSON, text
  and binary records, JSON texts as other producers may write them (white space, number formats, escapes, repeated
  keys), records that other producers compressed with gzip, snappy, lz4 and zstd, polling, limits, commits, automatic commits, `auto.offset.reset=by_duration`, seeks,
  subscriptions and patterns, rebalances, `Forwarded` and `X-Forwarded-*` headers. It gives the same result with
  `bridge.producer.mode=per-connection`.
- **`variants.py`**: CORS, disabled producer or consumer, `compression.type` of the producer with each codec, as the
  broker stores the batches, idle consumer timeout, HTTPS with TLS 1.2 and 1.3, HTTP/2,
  cipher suites and named groups of the API server and which of them a client gets,
  Kafka over TLS with SCRAM-SHA-512, SCRAM-SHA-256, PLAIN and client certificates, `ssl.enabled.protocols`,
  `ssl.protocol` and `ssl.cipher.suites` of the Kafka clients, including combinations that leave nothing to
  negotiate, wrong password, denied topics and groups (also commits before the first poll, after records were read
  from a given position, and while closing), SIGTERM with a request in progress, and the exit codes
  after SIGTERM, SIGINT and SIGHUP (those of the JVM: 143, 130, 129) and after a failed start.
  OAUTHBEARER against Keycloak with the Strimzi OAuth library: client secret over HTTP and HTTPS, password grant,
  scope and audience, refresh token, fixed access token, client assertion, and a wrong secret; and with the Kafka
  client's own handler: client secret in the JAAS options or in settings, a signed client assertion, and a token
  endpoint missing from `org.apache.kafka.sasl.oauthbearer.allowed.urls`.
  Kerberos (GSSAPI) against a KDC: key table, tickets renewed past their two-minute lifetime while the broker asks
  for a new login every minute, `serviceName` in the JAAS options, the system's krb5.conf, a ticket cache, a principal
  without ACLs, and logins that fail: an outdated key table, an unknown principal, a KDC host that does not exist, no service name
  and no credentials.
  JKS and PKCS#12 key and trust stores written by keytool and OpenSSL, including PKCS#12 with the RC2 encryption of
  older JDKs, stores of one type named as the other, no trust store password, and wrong store or key passwords; also
  as trust store of the OAuth token endpoint.
  Log4j 2 levels: which request and response lines are logged, per operation and for the bridge, with the image's
  defaults and with a file, and after two changes to the file while running.
  Kafka client metrics with both metrics types: names, labels and types of the series, with the default exporter
  rules, custom rules, the exporter's default format, the operator's JSON, and invalid or missing files.
  OpenTelemetry tracing, read back from Jaeger: the spans of each request (with and without an incoming
  `traceparent`), of each record sent and of each record received, with their names, kinds, parents, links to the
  producing span, status and attributes, for records sent with and without keys, to an unknown topic, and requests
  that fail validation; and the `traceparent` header of each record, whose flags mark the trace IDs that the bridge
  generates as random (W3C Trace Context level 2), as the Java SDK does.

## Accepted differences

| Case | Java | Rust |
|---|---|---|
| `GET /` | Its version | Its own version |
| Produce or seek with `{}` as body | 422 or 500 with the text of a `NullPointerException` | Same status, readable message |
| Commit of a negative offset, seek without partition number | 500, plain text | 500, JSON error like all others |
| Record with `"timestamp": 0` | Stored as 0 | Stored as the current time: librdkafka reads 0 as "not set" when it creates the record, and its API has no other way to pass a timestamp (Kafka refuses negative ones) |
| Unknown name in `http.ssl.enabled.cipher.suites` | Starts, then fails every TLS handshake | Refuses to start |
| Unknown `compression.type` of the producer | Starts, then answers every produce request with 500 | Refuses to start |
| `http.port` that is not a number | Logs nothing, never listens and never exits | Exits with code 1 |
| `http.management.port` equal to `http.port` | Starts both servers on that port, which Vert.x shares between them | Exits with code 1 (port in use) |
| TLS 1.3 client without a group in common | Alert `unexpected_message` | Alert `handshake_failure` |
| PKCS#12 trust store without `ssl.truststore.password` | Starts without any of its certificates, which are encrypted; every Kafka request fails | Refuses to start |
| `sasl.login.callback.handler.class` set to Kafka's `OAuthBearerLoginCallbackHandler` | Never ready: the image lacks jose4j, which the handler needs (`NoClassDefFoundError`) | Works |

## Not supported

The bridge refuses to start with these settings, rather than ignoring them, except where noted:

- For GSSAPI: login modules other than `com.sun.security.auth.module.Krb5LoginModule`, and logins that would ask for a
  password (neither `useKeyTab` nor `useTicketCache`), which fail in Java as well.
- For OAUTHBEARER: login handlers other than the Strimzi OAuth library's `JaasClientOauthLoginCallbackHandler` and
  Kafka's `OAuthBearerLoginCallbackHandler` (none set means unsecured tokens, as in Kafka); Kafka's `sasl.oauthbearer.assertion.template.file`, `jwt.retriever.class`
  other than its own, and `BrokerJwtValidator` on the client.
- JCEKS key stores. JKS, PKCS#12 and PEM work.
- Kafka config providers other than environment, file, directory, Kubernetes Secret and Kubernetes ConfigMap.
- Kafka client settings without a librdkafka equivalent are ignored with a warning in the log.

Other limits:

- `ssl.enabled.protocols`, `ssl.protocol` and the TLS 1.3 suites of `ssl.cipher.suites` apply to all Kafka clients of
  the process, because librdkafka has no setting for them: they go into OpenSSL's defaults, on top of the system
  configuration and its crypto policy. Producer, consumer and admin settings that differ in them are refused. The
  versions must form a range: `TLSv1.1,TLSv1.3` is refused. The TLS 1.2 suites apply to each client.
- The API server has the cipher suites and groups that the Java bridge offers by default, including DHE, CBC and RSA key
  exchange, x448, secp521r1, ffdhe and X25519MLKEM768, as far as OpenSSL and the system's crypto policy allow them.
  Others in `http.ssl.enabled.cipher.suites` and `http.ssl.named.groups` are skipped with a warning; if nothing is left,
  the bridge does not start. As in Java, the server's order of cipher suites decides: the JDK's order by default, otherwise that of
  the Java bridge, which keeps the list in a hash set. The client's order of groups decides.
- An OAuth login that fails when a Kafka client is created stops the start. Java keeps running without listening and
  never gets ready. A token is renewed before it expires, as the Java client does (`sasl.login.refresh.*`); a failed
  renewal is retried every 10 seconds. Clients with the same login settings share one token.
- `oauth.username.claim` and `oauth.fallback.username.claim` take a claim name; a JsonPath is not supported (`sub`
  is used with a warning).
- Java system properties such as `org.apache.kafka.sasl.oauthbearer.allowed.urls` are read as `-Dkey=value` from
  `JAVA_OPTS` and `STRIMZI_JAVA_SYSTEM_PROPERTIES`, which the operator sets from `jvmOptions.javaSystemProperties`.
- Kerberos (GSSAPI) takes the `Krb5LoginModule` options of `sasl.jaas.config`: `useKeyTab` with `principal` and
  `keyTab` (or the default key table of krb5.conf), or `useTicketCache` with an optional `ticketCache`; the others,
  such as `storeKey`, `doNotPrompt` and `renewTGT`, change nothing. `serviceName` there or
  `sasl.kerberos.service.name` names the brokers' service, and one of them is needed, as in Java. librdkafka runs
  `kinit` (included in the image) with the key table when a client starts and every
  `sasl.kerberos.min.time.before.relogin` milliseconds (default 60000), and keeps the tickets in the credentials cache
  of the process; Java keeps them in memory and logs in again at about 80% of their lifetime
  (`sasl.kerberos.ticket.renew.*` are ignored with a warning). `sasl.kerberos.kinit.cmd` is the path of `kinit`, as
  in Java. Tickets of a cache are used as they are: nothing renews them, as in Java without `renewTGT`. One
  `ticketCache` applies to all Kafka clients. The system properties `java.security.krb5.conf` and
  `sun.security.krb5.debug` become `KRB5_CONFIG` and `KRB5_TRACE`; without them `/etc/krb5.conf` applies, as for the
  JDK. MIT Kerberos reads settings of krb5.conf that the JDK ignores: with `dns_canonicalize_hostname = false`, its
  `qualify_shortname` adds the search domain of `/etc/resolv.conf` to a broker's host name without dots, unless it is
  set to `""`. A key table login that fails when the first client starts (wrong key, unknown principal, no KDC) stops
  the start, as an OAuth login does; Java keeps running without listening and never gets ready.
- From a key store with several private keys, the first is used. Java picks one that suits the server.
- Logging takes only levels from the Log4j 2 file: appenders, patterns and filters are ignored, and lines have the
  format of this bridge. Parts of the bridge log on the logger of their Java counterpart, such as
  `io.strimzi.kafka.bridge.http.HttpBridge`, `io.strimzi.kafka.bridge.http.HttpSinkBridgeEndpoint` (consumers) and
  `http.openapi.operation.<operationId>` (request and response lines); librdkafka logs on
  `org.apache.kafka.clients.NetworkClient`. Their messages are not those of Java. `FATAL` turns a logger off.
- JSON may be nested 128 levels deep.
- Metrics have the names of the Java bridge where the quantity is the same; response times are a histogram instead of
  a summary.
- Kafka client metrics come from librdkafka's statistics (every 5 seconds) and from the bridge's own counts of records.
  They are offered as the MBeans of the Java clients (`kafka.producer`, `kafka.consumer`, `kafka.admin.client`, with
  their key properties and attribute names) to the rules of the Prometheus JMX exporter 1.7 that the Java bridge
  embeds, or are named as by Strimzi's reporter (`kafka_*`, filtered by `prometheus.metrics.reporter.allowlist`; with
  `strimziMetricsReporter` and no `kafka.metric.reporters`, the defaults of the Java bridge apply; the reporter class
  that the operator names, `io.strimzi.kafka.metrics.KafkaPrometheusMetricsReporter`, also counts). About 60 of the
  Java metrics have an equivalent: connections, requests, bytes, latency, records sent, failed and consumed, batches,
  buffer, lag and lead, rebalances, joins, heartbeats, commits and start times. The others, such as I/O ratios,
  authentication counts, transaction times, fetch sizes and app-info versions, do not exist. A consumer's statistics
  arrive while it is polled.
- `bridge.metrics.exporter.config.path` names the exporter configuration, in YAML or JSON, as for the Java bridge;
  without it, the Java bridge's `jmx_metrics_config.yaml` applies (`strimzi_bridge_kafka_*`, including the odd labels
  that its greedy rules produce, such as `topic="t, partition=0"`; the admin client matches none of its rules). The
  exporter's settings apply: `rules` (`pattern`, matched against `domain<properties><>attribute: value`, `name`,
  `labels`, `help`, `type`, `value`, `valueFactor`, `attrNameSnakeCase`, `cache`), the default format for rules
  without a name, `lowercaseOutputName`, `lowercaseOutputLabelNames`, `inferCounterTypeFromName`,
  `includeObjectNames`/`excludeObjectNames` (and their old names), `includeObjectNameAttributes` and
  `excludeObjectNameAttributes`. `hostPort`, `jmxUrl` and `metricCustomizers` are ignored with a warning. A missing or
  invalid file stops the start, as in Java. JVM MBeans do not exist, so rules for them match nothing, and the
  exporter's own `jmx_*` metrics are not reported. Patterns use Rust's regular expressions with look-around and
  back-references, which cover the usual Java syntax.

## Strimzi Cluster Operator

`lab/operator.sh` checks release 1.3.1 of the operator with six resources: plain Kafka; TLS with SCRAM-SHA-512 and
`strimziMetricsReporter`; client certificates with HTTPS, rack awareness, a read-only file system and an arbitrary
user ID; SCRAM-SHA-256 with `jmxPrometheusExporter` and the exporter rules of the Java bridge in a ConfigMap; PLAIN
with `tracing` type `opentelemetry` and Jaeger; and `authentication` type `custom` with PLAIN. Each starts with the
default Java image (1.2.1) and is then switched to this one through `spec.image`. Answers, records, their trace
headers and committed offsets are the same; the consumer metrics of the exporter rules are a subset of Java's (see
above); the spans have the same names; and a change of `logging` in the resource applies without a restart.

| Resource field | Support |
|---|---|
| `tls`, `authentication` types `tls`, `scram-sha-256`, `scram-sha-512`, `plain` | Yes. Certificates and passwords are read from Secrets through the Kubernetes API, like the Java bridge does |
| `authentication` type `custom` | With PLAIN, SCRAM, OAUTHBEARER or GSSAPI (GSSAPI not run under the operator) |
| `http`, `http.cors`, `http.tls` | Yes, with the cipher suites and groups listed above |
| `producer`, `consumer`, `adminClient`, `rack`, `template`, `resources`, probes | Yes, with the Kafka settings listed above |
| `logging` | Levels per logger, with the Java logger names. Changes apply without a restart, within the `monitorInterval` the operator sets |
| `metricsConfig` | Both types, with the Kafka client metrics named as above: the exporter configuration of `jmxPrometheusExporter` (the ConfigMap the operator turns into `metrics-config.json`) and the allow list of `strimziMetricsReporter` |
| `tracing` type `opentelemetry` | Yes, with the `OTEL_*` variables of `template.bridgeContainer.env` |
| `jvmOptions` | Only `javaSystemProperties`, for the properties that this bridge reads (OAuth, Kerberos and `log4j2.configurationFile`). JVM settings such as `-Xmx` are ignored |

## Deliberate design differences

- **Producer.** Java creates one Kafka producer per HTTP connection. Rust shares one between all connections, which
  saves memory and batches better. Records sent one after the other on one connection stay ordered in both. Set
  `bridge.producer.mode=per-connection` for the Java design. The metrics of Java's producers exist only while their
  connection is open; those of the shared producer stay.
- **Metric labels.** Java uses the raw path, so every consumer adds time series. Rust uses the route template, such
  as `/consumers/{groupid}/instances/{name}/records`.

## Found in the Java bridge

These were seen while building the suites, and have not been reported upstream:

1. After a 404 for an unknown topic the bridge closes the producer of that connection. A produce request sent
   immediately afterwards on the same connection is never answered (3 of 3 attempts). It works after a pause of one
   second. The suites open a new connection at that point.
2. With `http.cors.enabled=true` and the default `http.cors.allowedOrigins=*`, the process runs but never becomes
   ready. Probably `*` is compiled as a regular expression, which it is not; this cause is inferred. Rust reads `*` as
   "any origin".
3. `Content-Type: application/vnd.kafka.json.v2+json; charset=utf-8` passes validation and then fails with 500. Rust
   does the same, for compatibility.
4. A commit on a denied topic by a group member answers with either an authorization or a group membership error,
   depending on timing.
