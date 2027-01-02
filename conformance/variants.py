#!/usr/bin/env python3
"""Differential checks that need another bridge configuration: CORS, disabled parts, consumer timeout, HTTPS,
Kafka authentication (Kerberos included) and authorization, and shutdown.

Needs both stacks started with a secured broker, Keycloak and the KDC:
  lab/certs.sh; for i in java rust; do lab/stack.sh down $i; KAFKA_SECURE=1 KAFKA_OAUTH=1 KAFKA_KERBEROS=1 lab/stack.sh up $i; done
and, for the TLS handshakes of httpstls and the tokens of oauth, the toolchain image that `lab/dev.sh true` builds.

  conformance/variants.py [variant...]      run all or the given variants and compare
  conformance/variants.py --shard 1/4       run one of four parts, for parallel runs on separate machines
"""
import argparse, base64, http.client, json, os, pathlib, re, ssl, subprocess, sys, threading, time, urllib.error, urllib.parse, urllib.request, uuid
from concurrent.futures import ThreadPoolExecutor

from run import BIN, JSON, TARGETS, TEXT, V2, Runner, report_slow

ROOT = pathlib.Path(__file__).resolve().parent.parent
BASE = (ROOT / "lab/config/bridge.properties").read_text()
WORK = ROOT / "target/variants"
CORS_HEADERS = ("access-control-allow-origin", "access-control-allow-methods", "access-control-allow-headers",
                "access-control-allow-credentials", "access-control-expose-headers", "access-control-max-age")
JAAS = "org.apache.kafka.common.security"
SASL = {"kafka.bootstrap.servers": "kafka:9094", "kafka.security.protocol": "SASL_SSL",
        "kafka.ssl.truststore.type": "PEM", "kafka.ssl.truststore.location": "/certs/ca.crt"}


def sasl(mechanism, password="bridge-secret"):
    module = "plain.PlainLoginModule" if mechanism == "PLAIN" else "scram.ScramLoginModule"
    return {**SASL, "kafka.sasl.mechanism": mechanism,
            "kafka.sasl.jaas.config": f'{JAAS}.{module} required username="bridge" password="{password}";'}


# The OAUTHBEARER listener and Keycloak, as both bridges reach them.
OAUTH = {"kafka.bootstrap.servers": "kafka:9096", "kafka.security.protocol": "SASL_PLAINTEXT",
         "kafka.sasl.mechanism": "OAUTHBEARER"}
KEYCLOAK = "http://keycloak:8080/realms/kbrs/protocol/openid-connect/token"
STRIMZI_HANDLER = "io.strimzi.kafka.oauth.client.JaasClientOauthLoginCallbackHandler"
NATIVE_HANDLER = f"{JAAS}.oauthbearer.OAuthBearerLoginCallbackHandler"


def jaas_options(options):
    return " ".join(f'{k}="{v}"' for k, v in options.items())


def strimzi(**options):
    """Strimzi OAuth library login, with its `oauth.*` options in the JAAS line."""
    options = {"oauth.token.endpoint.uri": KEYCLOAK, "oauth.username.claim": "preferred_username", **options}
    return {**OAUTH, "kafka.sasl.login.callback.handler.class": STRIMZI_HANDLER,
            "kafka.sasl.jaas.config": f"{JAAS}.oauthbearer.OAuthBearerLoginModule required {jaas_options(options)};"}


def native(props, **options):
    """Kafka client login, configured with `sasl.oauthbearer.*` settings."""
    return {**OAUTH, "kafka.sasl.login.callback.handler.class": NATIVE_HANDLER,
            "kafka.sasl.oauthbearer.token.endpoint.url": KEYCLOAK,
            **{f"kafka.{k}": v for k, v in props.items()},
            "kafka.sasl.jaas.config": f"{JAAS}.oauthbearer.OAuthBearerLoginModule required {jaas_options(options)};"}


# The GSSAPI listener, and the key tables and krb5.conf of the lab KDC, as both bridges see them.
KERBEROS = {"kafka.bootstrap.servers": "kafka:9097", "kafka.security.protocol": "SASL_PLAINTEXT",
            "kafka.sasl.mechanism": "GSSAPI"}
KERBEROS_FILES = f"{ROOT}/target/kerberos:/kerberos"


def krb5(service="kafka", **options):
    """Kerberos login with Krb5LoginModule: `options` go to its JAAS line, `service` to sasl.kerberos.service.name."""
    line = " ".join(f"{k}={v}" if isinstance(v, bool) else f'{k}="{v}"' for k, v in options.items()).replace("True", "true")
    return {**KERBEROS, **({"kafka.sasl.kerberos.service.name": service} if service else {}),
            "kafka.sasl.jaas.config": f"com.sun.security.auth.module.Krb5LoginModule required {line};"}


def keytab(name="bridge", principal=None, **options):
    return krb5(**options, useKeyTab=True, storeKey=True, keyTab=f"/kerberos/{name}.keytab",
                principal=principal or f"{name}@KBRS.TEST")


def java_opts(**props):
    """System properties for the bridge, as JAVA_OPTS in BRIDGE_ENV ("@" stands for a space)."""
    return "JAVA_OPTS=" + "@".join(f"-D{k}={v}" for k, v in props.items())


def keycloak(*form):
    """Asks Keycloak for tokens from inside the network, where their issuer is the one the bridges see."""
    args = [a for f in form for a in ("--data-urlencode", f)]
    p = subprocess.run(["podman", "run", "--rm", "--network", "kbrs-oauth", PROBE_IMAGE, "curl", "-sf", *args, KEYCLOAK],
                       capture_output=True, text=True, timeout=60)
    assert p.returncode == 0, p.stderr
    return json.loads(p.stdout)


def client_assertion(container):
    """A client assertion for bridge-jwt, signed with its key; Keycloak takes each one once. Its times come from the
    clock of the containers, which may differ from this machine's when the podman VM has slept."""
    b64 = lambda b: base64.urlsafe_b64encode(b).rstrip(b"=").decode()
    now = int(subprocess.run(["podman", "exec", container, "date", "+%s"], capture_output=True, text=True, check=True).stdout)
    claims = {"iss": "bridge-jwt", "sub": "bridge-jwt", "aud": "http://keycloak:8080/realms/kbrs",
              "iat": now, "exp": now + 600, "jti": str(uuid.uuid4())}
    signing = f"{b64(json.dumps({'alg': 'RS256', 'typ': 'JWT'}).encode())}.{b64(json.dumps(claims).encode())}"
    p = subprocess.run(["openssl", "dgst", "-sha256", "-sign", ROOT / "lab/certs/oauth-client.key"],
                       input=signing.encode(), capture_output=True, check=True)
    return f"{signing}.{b64(p.stdout)}"


HTTPS = {"http.ssl.enable": "true", "http.ssl.certificate.location": "/certs/bridge.crt",
         "http.ssl.key.location": "/certs/bridge.key"}
# OpenSSL client for TLS handshakes; the image is built by lab/dev.sh.
PROBE_IMAGE = "localhost/kbrs-toolchain"
JAEGER_LOCK = threading.Lock()


def ensure_jaeger():
    """Jaeger on both lab networks, as lab/observability.sh starts it."""
    with JAEGER_LOCK:
        running = subprocess.run(["podman", "container", "inspect", "-f", "{{.State.Running}}", "kbrs-jaeger"],
                                 capture_output=True, text=True).stdout.strip()
        if running != "true":
            subprocess.run(["podman", "rm", "-f", "kbrs-jaeger"], capture_output=True)
            subprocess.run(["podman", "run", "-d", "--name", "kbrs-jaeger", "--network", "kbrs-java", "--network",
                            "kbrs-rust", "-p", "127.0.0.1:16686:16686", "docker.io/jaegertracing/jaeger:latest"],
                           check=True, capture_output=True)
            time.sleep(5)


def jaeger_trace(trace, tries=20):
    """The spans of a trace, once Jaeger has them all (two reads in a row with the same count)."""
    last = None
    for _ in range(tries):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:16686/api/traces/{trace}", timeout=10) as r:
                spans = [s for t in json.loads(r.read())["data"] for s in t["spans"]]
        except urllib.error.HTTPError:
            spans = []
        if spans and last is not None and len(spans) == last:
            return spans
        last = len(spans) if spans else None
        time.sleep(1)
    return []


def jaeger_root_traces(service, operation):
    """IDs of the traces of a service whose root span has this name (Jaeger 2 searches with its v3 API)."""
    query = urllib.parse.urlencode({"query.service_name": service, "query.operation_name": operation,
                                    "query.start_time_min": "2000-01-01T00:00:00Z",
                                    "query.start_time_max": "2100-01-01T00:00:00Z", "query.search_depth": 100})
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:16686/api/v3/traces?{query}", timeout=10) as r:
            result = json.loads(r.read()).get("result", {})
    except urllib.error.HTTPError:
        return []
    return sorted({s["traceId"] for rs in result.get("resourceSpans", []) for ss in rs["scopeSpans"]
                   for s in ss["spans"] if s["name"] == operation and not s.get("parentSpanId")})


def describe_spans(spans, trace, producers, topic):
    """Spans by name, kind, parent, links, status and attributes, without IDs and times."""
    by_id = {s["spanID"]: s for s in spans}
    kept = {"span.kind", "otel.status_code", "error", "http.request.method", "http.response.status_code",
            "http.status_code",
            "url.path", "url.query", "url.scheme", "server.address", "server.port", "http.route",
            "network.protocol.version", "messaging.system", "messaging.operation", "messaging.destination.name",
            "messaging.kafka.message.key", "messaging.kafka.message.tombstone", "messaging.kafka.destination.partition",
            "messaging.kafka.consumer.group", "messaging.client_id", "messaging.message.payload_size_bytes"}
    out = []
    for s in spans:
        refs = []
        for ref in s.get("references", []):
            if ref["refType"] == "CHILD_OF" and ref["traceID"] == trace:
                parent = by_id.get(ref["spanID"])
                refs.append("parent " + (parent["operationName"] if parent else "remote"))
            else:
                refs.append("link " + producers.get((ref["traceID"], ref["spanID"]), "other"))
        tags = {}
        for t in s["tags"]:
            if t["key"] in ("otel.scope.name", "otel.scope.version", "internal.span.format", "otel.library.name",
                            "otel.library.version"):
                continue
            value = t["value"]
            if t["key"] == "messaging.client_id":
                value = re.sub(r"^producer-\d+$", "producer-N", str(value))
            tags[t["key"]] = value if t["key"] in kept else "<value>"
        name = s["operationName"].replace(topic, "<topic>")
        out.append(json.dumps({"name": name, "refs": sorted(refs), "tags": dict(sorted(tags.items()))},
                              sort_keys=True).replace(topic, "<topic>"))
    return sorted(out)
# What a client offers, in its order of preference. TLS 1.2 offers with groups allow ECDHE only, so the server cannot
# fall back to DHE, which only Java has.
OFFERS = {
    "tls12.aes128-first": ["-tls1_2", "-cipher", "ECDHE-RSA-AES128-GCM-SHA256:ECDHE-RSA-AES256-GCM-SHA384"],
    "tls12.aes256-first": ["-tls1_2", "-cipher", "ECDHE-RSA-AES256-GCM-SHA384:ECDHE-RSA-AES128-GCM-SHA256"],
    "tls12.aes256-only": ["-tls1_2", "-cipher", "ECDHE-RSA-AES256-GCM-SHA384"],
    "tls12.aes128-chacha": ["-tls1_2", "-cipher", "ECDHE-RSA-AES128-GCM-SHA256:ECDHE-RSA-CHACHA20-POLY1305"],
    "tls13.aes256-first": ["-tls1_3", "-ciphersuites", "TLS_AES_256_GCM_SHA384:TLS_AES_128_GCM_SHA256"],
    "tls13.aes128-first": ["-tls1_3", "-ciphersuites", "TLS_AES_128_GCM_SHA256:TLS_AES_256_GCM_SHA384"],
    "tls13.aes128-chacha": ["-tls1_3", "-ciphersuites", "TLS_AES_128_GCM_SHA256:TLS_CHACHA20_POLY1305_SHA256"],
    "tls12.p256-first": ["-tls1_2", "-cipher", "ECDHE-RSA-AES256-GCM-SHA384", "-groups", "prime256v1:secp384r1:X25519"],
    "tls12.x25519-first": ["-tls1_2", "-cipher", "ECDHE-RSA-AES256-GCM-SHA384", "-groups", "X25519:secp384r1:prime256v1"],
    "tls13.p384": ["-tls1_3", "-groups", "secp384r1"],
    "tls13.p256": ["-tls1_3", "-groups", "prime256v1"],
    "tls13.x25519": ["-tls1_3", "-groups", "X25519"],
    "tls13.p521": ["-tls1_3", "-groups", "secp521r1"],
    "tls13.x448": ["-tls1_3", "-groups", "X448"],
    "tls13.ffdhe2048": ["-tls1_3", "-groups", "ffdhe2048"],
    "tls13.mlkem": ["-tls1_3", "-groups", "X25519MLKEM768"],
    "tls12.p521-first": ["-tls1_2", "-cipher", "ECDHE-RSA-AES256-GCM-SHA384", "-groups", "secp521r1:X448:prime256v1"],
    "tls12.dhe-gcm": ["-tls1_2", "-cipher", "DHE-RSA-AES128-GCM-SHA256:DHE-RSA-AES256-GCM-SHA384"],
    "tls12.cbc-sha384": ["-tls1_2", "-cipher", "ECDHE-RSA-AES128-SHA:ECDHE-RSA-AES128-SHA256:ECDHE-RSA-AES256-SHA384"],
    "tls12.cbc-sha": ["-tls1_2", "-cipher", "DHE-RSA-AES256-SHA:ECDHE-RSA-AES128-SHA"],
    "tls12.rsa": ["-tls1_2", "-cipher", "AES128-SHA:AES256-SHA:AES128-GCM-SHA256"],
    "alpn.unknown": ["-alpn", "foo"],
    "alpn.http1-first": ["-alpn", "http/1.1,h2"],
}


class Variant(Runner):
    def record(self, case, value):
        methods = "header access-control-allow-methods"
        if value.get(methods):  # hash order in Java
            value[methods] = ",".join(sorted(value[methods].split(",")))
        super().record(case, value)

    def start(self, props, wait_ready=True, env=None, log4j=None, mounts=None):
        """(Re)starts the bridge with the shared configuration plus `props`, `env` as BRIDGE_ENV, the Log4j 2
        file `log4j` and `mounts` ("host-dir:container-dir ...")."""
        WORK.mkdir(parents=True, exist_ok=True)
        path = WORK / f"{self.name}.properties"
        path.write_text(BASE + "\n" + "\n".join(f"{k}={v}" for k, v in props.items()) + "\n")
        environ = {**os.environ, **({"BRIDGE_ENV": env} if env else {}), **({"BRIDGE_LOG4J": str(log4j)} if log4j else {}),
                   **({"BRIDGE_MOUNTS": mounts} if mounts else {})}
        p = subprocess.run([ROOT / "lab/stack.sh", "bridge", self.name, path], capture_output=True, text=True, env=environ)
        if wait_ready and p.returncode:
            raise RuntimeError(f"{self.name} did not start:\n{p.stderr}")
        self.fresh()
        return p.returncode == 0

    def new_topic(self, topic, partitions):
        """Creates a topic, trying again when the broker is slow to answer."""
        for _ in range(3):
            out = self.cli("kafka-topics.sh", "--create", "--topic", topic, "--partitions", str(partitions))
            if "Created topic" in out or "already exists" in out:
                return
            time.sleep(2)
        raise AssertionError(out)

    def secure_setup(self):
        for m in ("SCRAM-SHA-512", "SCRAM-SHA-256"):
            self.cli("kafka-configs.sh", "--alter", "--add-config", f"{m}=[password=bridge-secret]",
                     "--entity-type", "users", "--entity-name", "bridge")
        for principal in ("User:bridge", "User:CN=client", "User:service-account-bridge", "User:service-account-bridge-jwt",
                          "User:alice"):
            self.cli("kafka-acls.sh", "--add", "--allow-principal", principal, "--operation", "All",
                     "--resource-pattern-type", "prefixed", "--topic", "cf-", "--group", "ok-")
        self.create_topic("acl", 1)
        out = self.cli("kafka-topics.sh", "--create", "--topic", f"denied-{self.run}", "--partitions", "1")
        assert "Created topic" in out, out

    # -- variants ------------------------------------------------------------------------------------------
    def v_cors(self):
        self.start({"http.cors.enabled": "true", "http.cors.allowedOrigins": r"https://.*\\.ok\\.example",
                    "http.cors.allowedMethods": "GET,POST"})
        pre = {"Access-Control-Request-Method": "POST", "Access-Control-Request-Headers": "content-type"}
        for case, origin in (("allowed", "https://a.ok.example"), ("denied", "https://evil.example")):
            o = {"Origin": origin}
            self.http(f"cors.preflight-{case}", "OPTIONS", "/topics/x", headers={**o, **pre}, show_headers=CORS_HEADERS)
            self.http(f"cors.get-{case}", "GET", "/topics/missing-topic", headers=o, show_headers=CORS_HEADERS)
        ok = {"Origin": "https://a.ok.example"}
        self.http("cors.preflight-method", "OPTIONS", "/topics/x", headers={**ok, "Access-Control-Request-Method": "DELETE"},
                  show_headers=CORS_HEADERS)
        self.http("cors.no-origin", "GET", "/topics/missing-topic", show_headers=CORS_HEADERS)

    def v_disabled(self):
        self.start({"http.producer.enabled": "false"})
        self.http("disabled.producer", "POST", "/topics/x", {"records": [{"value": "a"}]}, TEXT)
        self.http("disabled.producer-partition", "POST", "/topics/x/partitions/0", {"records": [{"value": "a"}]}, TEXT)
        self.start({"http.consumer.enabled": "false"})
        self.http("disabled.consumer", "POST", "/consumers/g", {"name": "c"}, V2)
        self.http("disabled.consumer-poll", "GET", "/consumers/g/instances/c/records", headers={"Accept": JSON})

    def v_inactivity(self):
        self.start({"http.timeoutSeconds": "3"})
        self.create_topic("idle", 1)
        base = self.consumer("idle.create", f"idle-{self.run}", "c", "text")
        self.http("idle.subscribe", "POST", base + "/subscription", {"topics": [self.topic("idle")]}, V2)
        for _ in range(8):  # kept alive by use
            self.raw("GET", base + "/records?timeout=500", headers={"Accept": TEXT})
            time.sleep(0.5)
        self.http("idle.still-there", "GET", base + "/subscription")
        time.sleep(8)
        self.http("idle.gone", "GET", base + "/subscription")
        self.group_gone("idle.gone.side-effect", f"idle-{self.run}")

    def v_https(self):
        self.create_topic("https", 1)
        for case, extra in (("default", {}), ("tls13-only", {"http.ssl.enabled.protocols": "TLSv1.3"})):
            self.start({**HTTPS, **extra})
            for version in (ssl.TLSVersion.TLSv1_2, ssl.TLSVersion.TLSv1_3):
                ctx = ssl.create_default_context(cafile=ROOT / "lab/certs/ca.crt")
                ctx.minimum_version = ctx.maximum_version = version
                ctx.set_alpn_protocols(["h2", "http/1.1"])
                name = f"https.{case}.{version.name}"
                self.conn = http.client.HTTPSConnection("localhost", self.t["api"], timeout=30, context=ctx)
                try:
                    self.conn.connect()
                    self.record(name + ".handshake", {"alpn": self.conn.sock.selected_alpn_protocol()})
                except (ssl.SSLError, ConnectionError) as e:
                    self.record(name + ".handshake", {"refused": True})
                    continue
                ctx.set_alpn_protocols(["http/1.1"])
                self.conn = http.client.HTTPSConnection("localhost", self.t["api"], timeout=30, context=ctx)
                self.http(name + ".produce", "POST", f"/topics/{self.topic('https')}", {"records": [{"value": "a"}]}, TEXT)
                self.http(name + ".consumer", "POST", "/consumers/g", {"name": name}, V2)
                self.http(name + ".delete", "DELETE", f"/consumers/g/instances/{name}")
            p = subprocess.run(["curl", "-s", "--http2", "--cacert", ROOT / "lab/certs/ca.crt", "-w", "%{http_version} %{http_code}",
                                f"https://localhost:{self.t['api']}/topics/missing-topic"], capture_output=True, text=True)
            self.record(f"https.{case}.http2", {"answer": p.stdout})
            # Plain HTTP on the TLS port.
            plain = http.client.HTTPConnection("localhost", self.t["api"], timeout=5)
            try:
                plain.request("GET", "/topics")
                self.record(f"https.{case}.plain-http", {"status": plain.getresponse().status})
            except (OSError, http.client.HTTPException):
                self.record(f"https.{case}.plain-http", {"refused": True})

    def tls_probe(self, case, args):
        """Handshake with the API port from inside the stack's network: what was negotiated, or the alert."""
        for _ in range(10):
            p = subprocess.run(["podman", "run", "--rm", "--network", f"kbrs-{self.name}", PROBE_IMAGE, "openssl", "s_client",
                                "-connect", f"kbrs-bridge-{self.name}:8080", "-brief", *args],
                               stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=60)
            out = p.stdout + p.stderr
            # Podman's DNS can be away for a while when containers stop or start.
            if "Name or service not known" not in out and "Temporary failure in name resolution" not in out:
                break
            time.sleep(1)
        got = dict(re.findall(r"^(Protocol version|Ciphersuite|Peer Temp Key): (.*)$", out, re.M))
        if "Ciphersuite" in got:
            self.record(case, {"protocol": got["Protocol version"], "suite": got["Ciphersuite"], "key": got.get("Peer Temp Key")})
        else:
            alert = re.search(r"SSL alert number (\d+)", out)
            self.record(case, {"refused": f"alert {alert[1]}" if alert else "closed" if "unexpected eof" in out else out[-200:]})

    def v_httpstls(self):
        """Cipher suites and named groups of the API server, and which ones are chosen for a client."""
        configs = (
            ("default", {}, OFFERS),
            ("list", {"http.ssl.enabled.cipher.suites": "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,"
                      "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,TLS_AES_128_GCM_SHA256,TLS_AES_256_GCM_SHA384",
                      "http.ssl.named.groups": "secp256r1,secp384r1,x25519"}, OFFERS),
            ("tls12-suite", {"http.ssl.enabled.cipher.suites": "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"},
             ("tls12.aes256-first", "tls12.aes256-only", "tls13.aes256-first")),
            ("tls13-suite", {"http.ssl.enabled.cipher.suites": "TLS_AES_128_GCM_SHA256,TLS_CHACHA20_POLY1305_SHA256"},
             ("tls13.aes256-first", "tls13.aes128-chacha", "tls12.aes128-first")),
            ("dhe-cbc-suites", {"http.ssl.enabled.cipher.suites": "TLS_DHE_RSA_WITH_AES_128_GCM_SHA256,TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA,"
                                "TLS_RSA_WITH_AES_128_CBC_SHA"}, ("tls12.dhe-gcm", "tls12.cbc-sha", "tls12.rsa", "tls13.p384")),
            ("groups-x448-ffdhe", {"http.ssl.named.groups": "x448,ffdhe2048"}, ("tls13.x448", "tls13.ffdhe2048", "tls13.p384")),
            # The limits of the Kafka clients are not those of the server.
            ("kafka-limits", {"kafka.security.protocol": "SSL", "kafka.ssl.enabled.protocols": "TLSv1.3",
                              "kafka.ssl.cipher.suites": "TLS_AES_128_GCM_SHA256"}, ("tls12.aes128-first", "tls13.aes128-first", "tls13.aes128-chacha")),
            ("groups-p384", {"http.ssl.named.groups": "secp384r1,bogus"},
             ("tls13.p384", "tls13.p256", "tls13.x25519", "tls12.p256-first")),
            # Java splits lists without trimming: " x25519" is not a group.
            ("groups-space", {"http.ssl.named.groups": "secp384r1, x25519"}, ("tls13.p384", "tls13.x25519")),
        )
        for config, props, offers in configs:
            self.start({**HTTPS, **props})
            for offer in offers:
                self.tls_probe(f"httpstls.{config}.{offer}", OFFERS[offer])
        ready = self.start({**HTTPS, "http.ssl.enabled.cipher.suites": "TLS_AES_128_GCM_SHA256,BOGUS"}, wait_ready=False)
        self.record("httpstls.unknown-suite.ready", {"ready": ready})

    def round_trip(self, case):
        t, g = self.topic("acl"), f"ok-{self.run}-{case}"
        self.http(f"{case}.produce", "POST", f"/topics/{t}", {"records": [{"value": case}]}, TEXT,
                  body_mask=lambda b: re.sub(r'"offset":\d+', '"offset":<n>', b))
        base = self.consumer(f"{case}.create", g, "c", "text", **{"enable.auto.commit": False})
        self.http(f"{case}.subscribe", "POST", base + "/subscription", {"topics": [t]}, V2)
        got = []
        for _ in range(40):
            r, data = self.raw("GET", base + "/records?timeout=500", headers={"Accept": TEXT})
            if r.status != 200 or data != b"[]":
                got = [m["value"] for m in json.loads(data)] if r.status == 200 else data.decode()
                break
        self.record(f"{case}.poll", {"has own record": case in got, "error": got if isinstance(got, str) else None})
        self.http(f"{case}.commit", "POST", base + "/offsets")
        self.http(f"{case}.delete", "DELETE", base)

    def v_compression(self):
        """Records sent with each `compression.type`, as the broker stores them."""
        for codec in ("gzip", "snappy", "lz4", "zstd"):
            self.start({"kafka.producer.compression.type": codec})
            name = f"sent-{codec}"
            self.create_topic(name, 1)
            self.http(f"compression.{codec}.produce", "POST", f"/topics/{self.topic(name)}",
                      {"records": [{"key": f"k{i}", "value": f"value {i} " + "abcdefghij" * 20} for i in range(50)]}, TEXT)
            self.record(f"compression.{codec}.stored", {"codecs": self.codecs(name)})
            self.dump(f"compression.{codec}.records", name, 50)
        ready = self.start({"kafka.producer.compression.type": "bogus"}, wait_ready=False)
        self.record("compression.unknown.ready", {"ready": ready})

    def v_auth(self):
        self.secure_setup()
        for case, props in (("scram512", sasl("SCRAM-SHA-512")), ("scram256", sasl("SCRAM-SHA-256")), ("plain", sasl("PLAIN")),
                            ("mtls", {**SASL, "kafka.bootstrap.servers": "kafka:9095", "kafka.security.protocol": "SSL",
                                      "kafka.ssl.keystore.type": "PEM", "kafka.ssl.keystore.location": "/certs/client.pem"})):
            self.start(props)
            self.round_trip(case)

    def v_kafkatls(self):
        """TLS versions and cipher suites of the Kafka clients, in the names of the Java client."""
        self.secure_setup()
        works = (("tls12-suite", {"kafka.ssl.enabled.protocols": "TLSv1.2",
                                  "kafka.ssl.cipher.suites": "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384"}),
                 ("tls13-suite", {"kafka.ssl.enabled.protocols": "TLSv1.3", "kafka.ssl.cipher.suites": "TLS_AES_256_GCM_SHA384"}),
                 ("mixed-suites", {"kafka.ssl.cipher.suites": "TLS_AES_128_GCM_SHA256,TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"}),
                 ("protocol-tls12", {"kafka.ssl.protocol": "TLSv1.2"}))
        for case, props in works:
            self.start({**sasl("SCRAM-SHA-512"), **props})
            self.round_trip(f"kafkatls.{case}")
        # The broker has an RSA certificate; no common version with the second.
        fails = (("ecdsa-only", {"kafka.ssl.cipher.suites": "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256"}),
                 ("tls13-without-suite", {"kafka.ssl.enabled.protocols": "TLSv1.3",
                                          "kafka.ssl.cipher.suites": "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"}))
        for case, props in fails:
            ready = self.start({**sasl("SCRAM-SHA-512"), **props}, wait_ready=False)
            self.record(f"kafkatls.{case}.ready", {"ready": ready})
            self.http(f"kafkatls.{case}.produce", "POST", f"/topics/{self.topic('acl')}", {"records": [{"value": "a"}]}, TEXT)
            self.fresh()
            self.http(f"kafkatls.{case}.list", "GET", "/topics")

    def v_oauth(self):
        """OAUTHBEARER logins against Keycloak, with the Strimzi OAuth library and with the Kafka client's own."""
        self.secure_setup()
        secret = {"oauth.client.id": "bridge", "oauth.client.secret": "bridge-secret"}
        cases = [
            ("strimzi-secret", strimzi(**secret), None),
            ("strimzi-secret-https", strimzi(**secret, **{
                "oauth.token.endpoint.uri": KEYCLOAK.replace("http://keycloak:8080", "https://keycloak:8443"),
                "oauth.ssl.truststore.type": "PEM", "oauth.ssl.truststore.location": "/certs/ca.crt"}), None),
            ("strimzi-password", strimzi(**secret, **{"oauth.password.grant.username": "alice",
                                                      "oauth.password.grant.password": "alice-secret"}), None),
            ("strimzi-scope-audience", strimzi(**secret, **{"oauth.scope": "profile", "oauth.audience": "account"}), None),
        ]
        grant = ("client_id=bridge", "client_secret=bridge-secret")
        refresh = keycloak("grant_type=password", *grant, "username=alice", "password=alice-secret")["refresh_token"]
        access = keycloak("grant_type=client_credentials", *grant)["access_token"]
        cases += [
            ("strimzi-refresh-token", strimzi(**{"oauth.client.id": "bridge", "oauth.client.secret": "bridge-secret",
                                                 "oauth.refresh.token": refresh}), None),
            ("strimzi-access-token", strimzi(**{"oauth.access.token": access}), None),
            ("strimzi-client-assertion", strimzi(**{"oauth.client.id": "bridge-jwt",
                                                    "oauth.client.assertion": client_assertion(self.t["kafka"])}), None),
        ]
        for case, props, env in cases:
            self.start(props, env=env)
            self.round_trip(f"oauth.{case}")
        # The Kafka client's handler needs jose4j, which the Java bridge image lacks: it never gets ready there.
        allowed = java_opts(**{"org.apache.kafka.sasl.oauthbearer.allowed.urls": KEYCLOAK})
        natives = [
            ("native-secret", native({}, clientId="bridge", clientSecret="bridge-secret"), allowed),
            ("native-secret-settings", native({"sasl.oauthbearer.client.credentials.client.id": "bridge",
                                               "sasl.oauthbearer.client.credentials.client.secret": "bridge-secret",
                                               "sasl.oauthbearer.scope": "profile"}), allowed),
            ("native-signed-assertion", native({
                "sasl.oauthbearer.client.credentials.client.id": "bridge-jwt",
                "sasl.oauthbearer.assertion.private.key.file": "/certs/oauth-client.key",
                "sasl.oauthbearer.assertion.algorithm": "RS256",
                "sasl.oauthbearer.assertion.claim.iss": "bridge-jwt", "sasl.oauthbearer.assertion.claim.sub": "bridge-jwt",
                "sasl.oauthbearer.assertion.claim.aud": "http://keycloak:8080/realms/kbrs",
                "sasl.oauthbearer.assertion.claim.jti.include": "true"}),
             java_opts(**{"org.apache.kafka.sasl.oauthbearer.allowed.urls": KEYCLOAK,
                          "org.apache.kafka.sasl.oauthbearer.allowed.files": "/certs/oauth-client.key"})),
        ]
        for case, props, env in natives:
            ready = self.start(props, wait_ready=False, env=env)
            self.record(f"oauth.{case}.ready", {"ready": ready})
            if ready:
                self.round_trip(f"oauth.{case}")
        # The token endpoint refuses the login, or the URL is not allowed: Java never listens, Rust does not start.
        fails = (("wrong-secret", strimzi(**{**secret, "oauth.client.secret": "wrong"}), None),
                 ("native-url-not-allowed", native({}, clientId="bridge", clientSecret="bridge-secret"), None))
        for case, props, env in fails:
            ready = self.start(props, wait_ready=False, env=env)
            self.record(f"oauth.{case}.ready", {"ready": ready})

    def v_stores(self):
        """Java key and trust stores (JKS, PKCS#12) for the Kafka clients and the OAuth token endpoint."""
        self.secure_setup()
        trust = lambda kind, path, password="trust-pw": {
            "kafka.ssl.truststore.location": f"/certs/{path}",
            **({"kafka.ssl.truststore.type": kind} if kind else {}),
            **({"kafka.ssl.truststore.password": password} if password else {})}
        scram = {k: v for k, v in sasl("SCRAM-SHA-512").items() if not k.startswith("kafka.ssl.truststore.")}
        mtls = {"kafka.bootstrap.servers": "kafka:9095", "kafka.security.protocol": "SSL", **trust("JKS", "truststore.jks")}
        key = lambda kind, path, key_password=None: {
            "kafka.ssl.keystore.type": kind, "kafka.ssl.keystore.location": f"/certs/{path}",
            "kafka.ssl.keystore.password": "store-pw",
            **({"kafka.ssl.key.password": key_password} if key_password else {})}
        https = lambda kind, path: strimzi(**{
            "oauth.client.id": "bridge", "oauth.client.secret": "bridge-secret",
            "oauth.token.endpoint.uri": KEYCLOAK.replace("http://keycloak:8080", "https://keycloak:8443"),
            "oauth.ssl.truststore.type": kind, "oauth.ssl.truststore.location": f"/certs/{path}",
            "oauth.ssl.truststore.password": "trust-pw"})
        works = (("trust-jks", {**scram, **trust("JKS", "truststore.jks")}),
                 ("trust-p12", {**scram, **trust("PKCS12", "truststore.p12")}),
                 ("trust-jks-default-type", {**scram, **trust(None, "truststore.jks")}),
                 ("trust-jks-no-password", {**scram, **trust("JKS", "truststore.jks", None)}),
                 ("trust-p12-as-jks", {**scram, **trust("JKS", "truststore.p12")}),
                 ("trust-jks-as-p12", {**scram, **trust("PKCS12", "truststore.jks")}),
                 ("key-jks", {**mtls, **key("JKS", "client.jks", "key-pw")}),
                 ("key-p12", {**mtls, **key("PKCS12", "client.p12")}),
                 ("key-p12-legacy", {**mtls, **key("PKCS12", "client-legacy.p12")}),
                 ("key-p12-as-jks", {**mtls, **key("JKS", "client.p12")}),
                 ("oauth-trust-jks", https("JKS", "truststore.jks")),
                 ("oauth-trust-p12", https("PKCS12", "truststore.p12")))
        for case, props in works:
            self.start(props)
            self.round_trip(f"stores.{case}")
        fails = (("trust-wrong-password", {**scram, **trust("JKS", "truststore.jks", "wrong")}),
                 ("trust-p12-wrong-password", {**scram, **trust("PKCS12", "truststore.p12", "wrong")}),
                 ("trust-p12-no-password", {**scram, **trust("PKCS12", "truststore.p12", None)}),
                 ("trust-pem-as-jks", {**scram, **trust("JKS", "ca.crt")}),
                 ("key-wrong-key-password", {**mtls, **key("JKS", "client.jks", "wrong")}),
                 ("key-jks-without-key-password", {**mtls, **key("JKS", "client.jks")}),
                 ("key-p12-wrong-password", {**mtls, **key("PKCS12", "client.p12"), "kafka.ssl.keystore.password": "x"}),
                 ("oauth-trust-wrong-password", {**https("JKS", "truststore.jks"),
                                                 "kafka.sasl.jaas.config": https("JKS", "truststore.jks")[
                                                     "kafka.sasl.jaas.config"].replace('"trust-pw"', '"wrong"')}))
        for case, props in fails:
            ready = self.start(props, wait_ready=False)
            self.record(f"stores.{case}.ready", {"ready": ready})
            if ready:
                self.round_trip(f"stores.{case}")

    def log_lines(self):
        """Which request and response lines the bridge logged since the last call, by kind and operation."""
        out = subprocess.run(["podman", "logs", f"kbrs-bridge-{self.name}"], capture_output=True, text=True)
        # Each stream on its own: new lines of one would shift those of the other.
        streams = (out.stdout.splitlines(), out.stderr.splitlines())
        marks = getattr(self, "log_marks", (0, 0))
        self.log_marks = tuple(len(s) for s in streams)
        counts = {}
        for line in [l for s, m in zip(streams, marks) for l in s[m:]]:
            m = re.search(r"(ERROR|WARN|INFO|DEBUG).*\[\d+\] (?:([A-Z_]+) )?(Request|Response): (from|statusCode|headers)", line)
            if m:
                key = f"{m[1]} {m[2] or '-'} {m[3]} {m[4]}"
                counts[key] = counts.get(key, 0) + 1
        return dict(sorted(counts.items()))

    def v_tracing(self):
        """OpenTelemetry spans of requests, records sent and records consumed, read back from Jaeger. Each request
        carries its own trace, so that its spans can be fetched by trace ID."""
        ensure_jaeger()
        service = f"bridge-{self.name}-{self.run}"
        self.start({"bridge.tracing": "opentelemetry"},
                   env=f"OTEL_SERVICE_NAME={service} OTEL_EXPORTER_OTLP_ENDPOINT=http://kbrs-jaeger:4317 "
                       "OTEL_BSP_SCHEDULE_DELAY=200")
        topic = f"tracing-{self.run}"
        self.new_topic(topic, 2)
        traces = {}

        def traced(case, method, path, body=None, ctype=None, **kw):
            trace = uuid.uuid4().hex
            traces[case] = trace
            headers = {"traceparent": f"00-{trace}-{uuid.uuid4().hex[:16]}-01", **kw.pop("headers", {})}
            return self.http(case, method, path, body, ctype, headers=headers, **kw)

        records = [{"key": "k1", "value": "a", "partition": 0}, {"value": "b", "partition": 1},
                   {"key": "k3", "value": None, "partition": 0}]
        # JSON, where a record may have no value.
        traced("tracing.send", "POST", f"/topics/{topic}", {"records": records}, JSON)
        traced("tracing.send-tombstone", "POST", f"/topics/{topic}",
               {"records": [{"key": "a2V5", "value": None, "partition": 1}]}, "application/vnd.kafka.binary.v2+json")
        traced("tracing.send-partition", "POST", f"/topics/{topic}/partitions/1", {"records": [{"value": "c"}]}, TEXT)
        traced("tracing.send-unknown-topic", "POST", "/topics/tracing-missing-topic", {"records": [{"value": "x"}]}, TEXT)
        self.fresh()
        traced("tracing.send-invalid", "POST", f"/topics/{topic}", {"records": [{"nothing": 1}]}, TEXT)
        traced("tracing.list", "GET", "/topics", body_mask=lambda b: "")
        group, name = f"ok-tracing-{self.run}", "c1"
        base = f"/consumers/{group}/instances/{name}"
        traced("tracing.create", "POST", f"/consumers/{group}",
               {"name": name, "format": "text", "auto.offset.reset": "earliest"}, V2)
        traced("tracing.subscribe", "POST", base + "/subscription", {"topics": [topic]}, V2)
        # One poll may return the records of one partition only. To compare the same spans, read again from the beginning
        # until a single poll returns them all.
        for attempt in range(10):
            polls, got = {}, []
            for _ in range(20):
                trace = uuid.uuid4().hex
                r, data = self.raw("GET", f"{base}/records?timeout=1000",
                                   headers={"Accept": TEXT, "traceparent": f"00-{trace}-{uuid.uuid4().hex[:16]}-01"})
                if batch := json.loads(data) if r.status == 200 else []:
                    polls[f"tracing.poll{len(polls)}"] = trace
                    got += batch
                if len(got) >= 5:
                    break
            if len(polls) == 1:
                break
            self.raw("POST", base + "/positions/beginning", {"partitions": [{"topic": topic, "partition": p} for p in (0, 1)]}, V2)
        traces.update(polls)
        self.record("tracing.polled", {"records": len(got)})
        traced("tracing.commit", "POST", base + "/offsets", None, V2)
        traced("tracing.delete", "DELETE", base)
        # A request without a trace starts one; the response does not name it.
        r, _ = self.raw("POST", f"/topics/{topic}", {"records": [{"value": "root"}]}, TEXT)
        self.record("tracing.no-parent", {"status": r.status, "traceparent": r.getheader("traceparent")})
        # The trace context that each record carries, without its IDs: version and flags.
        out = self.cli("kafka-console-consumer.sh", "--topic", topic, "--from-beginning", "--timeout-ms", "8000",
                       "--property", "print.headers=true")
        contexts = sorted(re.sub(r"-[0-9a-f]{32}-[0-9a-f]{16}-", "-<trace>-<span>-", line)
                          for line in out.splitlines() if "traceparent" in line)
        self.record("tracing.record-headers", {"records": contexts})
        time.sleep(3)
        for _ in range(20):
            roots = jaeger_root_traces(service, "send")
            if roots:
                traces["tracing.no-parent"] = roots[0]
                break
            time.sleep(1)
        producers = {}  # span ID of each publish span, to name the links of consumer spans
        fetched = {case: jaeger_trace(trace) for case, trace in traces.items()}
        for spans in fetched.values():
            for s in spans:
                if s["operationName"].endswith(" publish"):
                    producers[(s["traceID"], s["spanID"])] = s["operationName"]
        for case, spans in fetched.items():
            self.record(case + ".spans", {"spans": describe_spans(spans, traces[case], producers, topic)})

    def v_logging(self):
        """Log4j 2 levels per logger, the loggers of operations, and changes applied while running."""
        directory = WORK / f"log4j-{self.name}"
        directory.mkdir(parents=True, exist_ok=True)
        file = directory / "log4j2.properties"
        appender = ("appender.console.type = Console\nappender.console.name = STDOUT\n"
                    "appender.console.layout.type = PatternLayout\n"
                    "appender.console.layout.pattern = %d{HH:mm:ss} %-5p [%t] %c{1}:%L - %m%n\n"
                    "rootLogger.appenderRef.console.ref = STDOUT\nmonitorInterval = 5\n")
        loggers = lambda levels: "".join(f"logger.l{i}.name = {name}\nlogger.l{i}.level = {level}\n"
                                         for i, (name, level) in enumerate(levels.items()))
        op = "http.openapi.operation."
        t = "missing-topic"

        def requests(phase):
            self.http(f"logging.{phase}.send", "POST", "/topics/log-topic", {"records": [{"value": "a"}]}, TEXT)
            self.http(f"logging.{phase}.list", "GET", "/topics", body_mask=lambda b: "")
            self.http(f"logging.{phase}.get", "GET", f"/topics/{t}")
            self.http(f"logging.{phase}.invalid", "POST", "/topics/log-topic", {"records": [{"nothing": 1}]}, TEXT)
            self.http(f"logging.{phase}.healthy", "GET", "/healthy", mgmt=True)
            time.sleep(1)
            self.record(f"logging.{phase}.lines", self.log_lines())

        self.start({})
        self.log_marks = (0, 0)
        self.log_lines()
        requests("default")
        file.write_text(appender + "rootLogger.level = INFO\n" + loggers({
            op + "send": "OFF", op + "listTopics": "WARN", op + "getTopic": "DEBUG", op + "healthy": "INFO"}))
        self.start({}, log4j=file)
        self.log_marks = (0, 0)
        self.log_lines()
        requests("per-operation")
        # The server logger rejects invalid requests; WARN on the bridge hides them.
        file.write_text(appender + "rootLogger.level = WARN\n" + loggers({
            "io.strimzi.kafka.bridge": "WARN", op + "send": "INFO", op + "getTopic": "OFF"}))
        time.sleep(12)
        self.log_lines()
        requests("reloaded")
        file.write_text(appender + "rootLogger.level = INFO\n" + loggers({"io.strimzi.kafka.bridge.http": "OFF"}))
        time.sleep(12)
        self.log_lines()
        requests("reloaded-again")

    def v_metrics(self):
        """Metrics of the Kafka clients, named by the JMX exporter rules or by Strimzi's metrics reporter. Java has
        more of them; only those that the Rust bridge measures are compared, with their labels and types."""
        jmx = "strimzi_bridge_kafka_"
        families = [
            "connection_count", "connection_creation_total", "connection_creation_rate", "connection_close_total",
            "connection_close_rate", "request_total", "request_rate", "response_total", "response_rate",
            "outgoing_byte_total", "outgoing_byte_rate", "incoming_byte_total", "incoming_byte_rate",
            "network_io_total", "network_io_rate", "request_latency_avg", "request_latency_max",
            "record_send_total", "record_send_rate", "record_error_total", "record_error_rate", "record_retry_total",
            "record_retry_rate", "batch_size_avg", "batch_size_max", "records_per_request_avg",
            "record_queue_time_avg", "record_queue_time_max", "produce_throttle_time_avg", "produce_throttle_time_max",
            "buffer_total_bytes", "buffer_available_bytes", "metadata_age", "requests_in_flight", "byte_total",
            "byte_rate", "records_consumed_total", "records_consumed_rate", "bytes_consumed_total",
            "bytes_consumed_rate", "fetch_total", "fetch_rate", "fetch_throttle_time_avg", "fetch_throttle_time_max",
            "records_lag", "records_lag_avg", "records_lag_max", "records_lead", "records_lead_avg",
            "records_lead_min", "assigned_partitions", "rebalance_total", "last_rebalance_seconds_ago", "join_total",
            "join_rate", "heartbeat_total", "heartbeat_rate", "commit_total", "commit_rate", "start_time_ms"]
        # Values that the workload fixes.
        exact = ("record_send_total", "records_consumed_total", "assigned_partitions", "records_lag", "records_lead")
        sample = re.compile(r"^(\w+)\{(.*)\} (\S+)$")

        def kafka_series(text, reporter):
            kinds, lines = {}, set()
            for line in text.splitlines():
                if line.startswith("# TYPE "):
                    _, _, name, kind = line.split()
                    kinds[name] = kind
                    continue
                m = sample.match(line)
                if not m:
                    continue
                name, labels, value = m.groups()
                metric = name.split("_metrics_", 1)[-1] if reporter else name[len(jmx):].split("_", 1)[-1]
                if not name.startswith("kafka_" if reporter else jmx) or metric not in families:
                    continue
                # Brokers are numbered by the cluster, clients by the bridge.
                labels = re.sub(r"node-?-?\+?\d+|node_id=\"[^\"]*\"", "node", labels)
                labels = re.sub(r"(producer|adminclient)-\d+", r"\1-N", labels)
                lines.add(f"{name}{{{labels}}} {kinds.get(name)}" + (f" {value}" if metric in exact else ""))
            return "\n".join(sorted(lines))

        others = re.compile(r"^(# (HELP|TYPE) )?(jvm|process|jmx|system|executor|java|jdk|vertx|strimzi_bridge_)")
        masks = ((r"node-?-?\+?\d+|node_id=\"[^\"]*\"", "node"), (r"(producer|adminclient)-\d+", r"\1-N"))
        # Java-only series: consumer records per request, retries per topic, the coordinator's own connection.
        java_only = re.compile(r"fetch_manager_metrics_records_per_request|topic_metrics_record_retry|\\\"node")

        def custom_series(text, keep, values=()):
            """The series of a custom configuration: names, labels and types, and the values of `values`."""
            kinds, lines = {}, set()
            for line in text.splitlines():
                if line.startswith("# TYPE "):
                    _, _, name, kind = line.split()
                    kinds[name] = kind
                    continue
                if line.startswith("#") or others.match(line) or java_only.search(line):
                    continue
                name, _, value = line.rpartition(" ")
                metric = name.split("{")[0]
                if not keep(metric):
                    continue
                for pattern, replacement in masks:
                    name = re.sub(pattern, replacement, name)
                lines.add(f"{name} {kinds.get(metric)}" + (f" {value}" if metric in values else ""))
            return "\n".join(sorted(lines))

        stripped = {f[:-len("_total")] if f.endswith("_total") else f for f in families}
        default_export = lambda m: m.startswith("kafka_") and (
            m.split("_metrics_", 1)[-1] in stripped or m.endswith(("app_info_start_time_ms", "app_info_StartTimeMs")))
        directory = WORK / f"metrics-config-{self.name}"
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "custom.yaml").write_text(r"""lowercaseOutputName: false
lowercaseOutputLabelNames: true
includeObjectNames: ["kafka.consumer:*"]
excludeObjectNames: ["kafka.consumer:type=consumer-node-metrics,*"]
rules:
  - pattern: kafka.consumer<type=consumer-fetch-manager-metrics, client-id=(.+)><>records-consumed-total
    name: Bridge_Consumed
    type: COUNTER
    help: consumed by $1
    labels: {Client: "$1", empty: ""}
  - pattern: kafka.consumer<type=consumer-fetch-manager-metrics, client-id=(.+), topic=(.+), partition=(.+)><>records-lag-max
    name: lag_ms
    valueFactor: 1000
    labels: {topic: "$2", partition: "$3"}
  - pattern: "kafka.consumer<type=consumer-coordinator-metrics, client-id=(.+)><>assigned-partitions: (.+)"
    name: assigned_x
    value: "$2"
    valueFactor: 10
    type: UNTYPED
  - pattern: kafka.consumer<type=consumer-coordinator-metrics, client-id=(.+)><>(commit|heartbeat)-total
    name: dup
    type: GAUGE
  - pattern: kafka.consumer<type=consumer-coordinator-metrics, client-id=(.+)><>commit-rate
    name: dup
    type: COUNTER
  - pattern: kafka.consumer<type=consumer-metrics, client-id=(.+)><>(request|response)-total
  - pattern: kafka.consumer<type=consumer-metrics, client-id=(.+)><>connection-count
    name: 9count-$1_info
    type: GAUGE
  - pattern: "kafka.consumer<type=app-info, id=(.+)><>StartTimeMs: \\d+"
    name: start_long
  - pattern: kafka.consumer<type=app-info, client-id=(.+)><>start-time-ms
    name: ""
""")
        (directory / "default-export.yaml").write_text("lowercaseOutputName: false\n")
        # The operator turns the resource's YAML into JSON.
        (directory / "operator.json").write_text(json.dumps({"lowercaseOutputName": True, "rules": [
            {"pattern": "kafka.(consumer|producer)<type=(.+), client-id=(.+)><>(records-consumed|record-send)-total",
             "name": "json_$1_$4", "type": "COUNTER", "labels": {"client": "$3"}}]}))
        (directory / "invalid.yaml").write_text("rules:\n  - name: x\n")
        mounts = f"{directory}:/metrics"
        jmx_config = lambda f: {"bridge.metrics": "jmxPrometheusExporter",
                                "bridge.metrics.exporter.config.path": f"/metrics/{f}"}
        for mode, file in (("invalid", "invalid.yaml"), ("missing", "missing.yaml")):
            self.record(f"metrics.config-{mode}.ready", {"ready": self.start(jmx_config(file), wait_ready=False,
                                                                             mounts=mounts)})

        reporters = {"kafka.metric.reporters": "io.strimzi.kafka.metrics.prometheus.ClientMetricsReporter",
                     "kafka.prometheus.metrics.reporter.allowlist": ".*"}
        for mode, props in (("jmx", {"bridge.metrics": "jmxPrometheusExporter"}),
                            ("reporter", {"bridge.metrics": "strimziMetricsReporter", **reporters}),
                            ("reporter-unset", {"bridge.metrics": "strimziMetricsReporter"}),
                            ("custom", jmx_config("custom.yaml")),
                            ("default-export", jmx_config("default-export.yaml")),
                            ("operator", jmx_config("operator.json"))):
            self.start(props, mounts=mounts)
            topic = f"metrics-{mode}-{self.run}"
            self.new_topic(topic, 2)
            for i in range(5):
                self.http(f"metrics.{mode}.send{i}", "POST", f"/topics/{topic}",
                          {"records": [{"value": f"a{i}", "partition": 0}, {"value": f"b{i}", "partition": 1}]}, TEXT)
            base = self.consumer(f"metrics.{mode}.create", f"ok-metrics-{mode}-{self.run}", "c1", "text",
                                 **{"auto.offset.reset": "earliest"})
            self.http(f"metrics.{mode}.subscribe", "POST", base + "/subscription", {"topics": [topic]}, V2)
            self.drain(f"metrics.{mode}.poll", base, TEXT, 10)
            self.http(f"metrics.{mode}.commit", "POST", base + "/offsets", None, V2)
            # Statistics arrive every 5 seconds, and the consumer takes them while polling.
            time.sleep(6)
            self.raw("GET", f"{base}/records?timeout=500", headers={"Accept": TEXT})
            _, data = self.raw("GET", "/metrics", mgmt=True)
            text = data.decode()
            if mode == "custom":
                series = custom_series(text, lambda m: True, ("Bridge_Consumed_total", "assigned_x", "lag_ms"))
            elif mode == "default-export":
                series = custom_series(text, default_export)
            elif mode == "operator":
                series = custom_series(text, lambda m: m.startswith("json_"), ("json_consumer_records_consumed_total",
                                                                               "json_producer_record_send_total"))
            else:
                series = kafka_series(text, mode != "jmx")
            self.record(f"metrics.{mode}.kafka", {"series": series})
            self.http(f"metrics.{mode}.delete", "DELETE", base)

    def v_acl(self):
        self.secure_setup()
        self.start(sasl("SCRAM-SHA-512"))
        d = f"denied-{self.run}"
        run = lambda b: b
        self.http("acl.list", "GET", "/topics", body_mask=lambda b: json.dumps("denied-" in b))
        self.http("acl.produce-denied", "POST", f"/topics/{d}", {"records": [{"value": "a"}]}, TEXT)
        self.fresh(); time.sleep(1)
        self.http("acl.produce-denied-async", "POST", f"/topics/{d}?async=true", {"records": [{"value": "a"}]}, TEXT)
        self.fresh(); time.sleep(1)
        self.http("acl.get-denied", "GET", f"/topics/{d}")
        self.http("acl.partitions-denied", "GET", f"/topics/{d}/partitions")
        self.http("acl.offsets-denied", "GET", f"/topics/{d}/partitions/0/offsets")
        self.http("acl.create-denied", "POST", "/admin/topics", {"topic_name": "denied-new"}, JSON)
        base = self.consumer("acl.topic.create", f"ok-{self.run}-acl", "c", "text")
        self.http("acl.topic.subscribe", "POST", base + "/subscription", {"topics": [d]}, V2)
        for i in range(10):
            r, data = self.raw("GET", base + "/records?timeout=1000", headers={"Accept": TEXT})
            if r.status != 200:
                break
        self.record("acl.topic.poll", {"status": r.status, "body": data.decode()})
        self.http("acl.topic.delete", "DELETE", base)
        # Not a member of the group: with a subscription Java answers this or "not part of an active group" by chance.
        base = self.consumer("acl.commit.create", f"ok-{self.run}-commit", "c", "text")
        self.http("acl.commit", "POST", base + "/offsets", {"offsets": [{"topic": d, "partition": 0, "offset": 0}]}, V2)
        self.http("acl.commit.delete", "DELETE", base)
        base = self.consumer("acl.group.create", f"no-{self.run}", "c", "text")
        self.http("acl.group.subscribe", "POST", base + "/subscription", {"topics": [self.topic("acl")]}, V2)
        for i in range(10):
            r, data = self.raw("GET", base + "/records?timeout=1000", headers={"Accept": TEXT})
            if r.status != 200:
                break
        self.record("acl.group.poll", {"status": r.status, "body": data.decode()})
        self.http("acl.group.poll-again", "GET", base + "/records?timeout=300", headers={"Accept": TEXT})
        self.http("acl.group.commit", "POST", base + "/offsets", {"offsets": [{"topic": self.topic("acl"), "partition": 0, "offset": 0}]}, V2)
        self.http("acl.group.delete", "DELETE", base)
        # Read from a given position, which needs no group, with more records waiting; then commit.
        base = self.consumer("acl.group.prefetched.create", f"no-{self.run}-prefetched", "c", "text", **{"enable.auto.commit": False})
        partition = {"topic": self.topic("acl"), "partition": 0}
        self.http("acl.group.prefetched.seed", "POST", f"/topics/{self.topic('acl')}", {"records": [{"value": f"v{i}"} for i in range(1200)]}, TEXT,
                  body_mask=lambda b: re.sub(r'"offset":\d+', '"offset":<n>', b))
        self.http("acl.group.prefetched.assign", "POST", base + "/assignments", {"partitions": [partition]}, V2)
        self.http("acl.group.prefetched.positions", "POST", base + "/positions", {"offsets": [{**partition, "offset": 0}]}, V2)
        next_offsets = []
        for step in ("first", "after-commit"):
            r, data = self.raw("GET", base + "/records?timeout=5000", headers={"Accept": TEXT})
            records = json.loads(data)
            self.record(f"acl.group.prefetched.{step}", {"status": r.status, "gap": next_offsets != [] and records[0]["offset"] != next_offsets[-1]}
                        if r.status == 200 else {"status": r.status, "body": data.decode()})
            if r.status == 200:
                next_offsets.append(records[-1]["offset"] + 1)
            self.http(f"acl.group.prefetched.{step}.commit", "POST", base + "/offsets", {"offsets": [{**partition, "offset": 1}]}, V2)
        self.http("acl.group.prefetched.delete", "DELETE", base)
        # Commits that are the first request of the consumer to the group, then one while closing with a position.
        base = self.consumer("acl.group.first-commit.create", f"no-{self.run}-first", "c", "text")
        self.http("acl.group.first-commit", "POST", base + "/offsets", {"offsets": [{"topic": self.topic("acl"), "partition": 0, "offset": 0}]}, V2)
        self.http("acl.group.first-commit.delete", "DELETE", base)
        base = self.consumer("acl.group.seek.create", f"no-{self.run}-seek", "c", "text")
        self.http("acl.group.seek.assign", "POST", base + "/assignments", {"partitions": [partition]}, V2)
        self.http("acl.group.seek.positions", "POST", base + "/positions", {"offsets": [{**partition, "offset": 0}]}, V2)
        t0 = time.time()
        self.http("acl.group.seek.delete", "DELETE", base)
        self.record("acl.group.seek.delete.fast", {"within 15s": time.time() - t0 < 15})
        self.dump_count("acl.side-effect", d)

    def dump_count(self, case, topic):
        out = self.cli("kafka-get-offsets.sh", "--topic", topic)
        self.record(case, {"offsets": out.strip()})

    def v_badpassword(self):
        ready = self.start(sasl("SCRAM-SHA-512", "wrong"), wait_ready=False)
        self.record("badpassword.ready", {"ready": ready})
        self.http("badpassword.produce", "POST", "/topics/x", {"records": [{"value": "a"}]}, TEXT)
        self.fresh()
        self.http("badpassword.list", "GET", "/topics")
        self.http("badpassword.get", "GET", "/topics/x")
        base = self.consumer("badpassword.create", "ok-bad", "c", "text")
        self.http("badpassword.subscribe", "POST", base + "/subscription", {"topics": ["x"]}, V2)
        for i in range(5):
            r, data = self.raw("GET", base + "/records?timeout=1000", headers={"Accept": TEXT})
            if r.status != 200:
                break
        self.record("badpassword.poll", {"status": r.status, "body": data.decode()})
        self.http("badpassword.delete", "DELETE", base)

    def v_kerberos(self):
        """GSSAPI logins against the lab KDC, with key tables, a ticket cache, and logins that fail."""
        self.secure_setup()
        conf = java_opts(**{"java.security.krb5.conf": "/kerberos/krb5.conf"})
        self.start(keytab(), env=conf, mounts=KERBEROS_FILES)
        self.round_trip("kerberos.keytab")
        # Tickets of bridge@KBRS.TEST last two minutes and the broker asks for a new login every minute.
        time.sleep(150)
        self.round_trip("kerberos.renewed")
        self.start(keytab(service=None, serviceName="kafka"), env=conf, mounts=KERBEROS_FILES)
        self.round_trip("kerberos.service-in-jaas")
        # The krb5.conf of the system, without the system property.
        self.start(keytab(), mounts=f"{KERBEROS_FILES} {ROOT}/target/kerberos/krb5.conf:/etc/krb5.conf")
        self.round_trip("kerberos.system-krb5-conf")
        cache = f"/keytabs/{self.name}.ccache"
        out = subprocess.run(["podman", "exec", "kbrs-kdc", "sh", "-c", f"kinit -k -t /keytabs/bridge.keytab -c {cache} "
                              f"bridge@KBRS.TEST && chmod 644 {cache}"], capture_output=True, text=True)
        assert out.returncode == 0, out.stderr
        self.start(krb5(useTicketCache=True, ticketCache=f"/kerberos/{self.name}.ccache"), env=conf, mounts=KERBEROS_FILES)
        self.round_trip("kerberos.ticket-cache")
        self.start(keytab("other"), env=conf, mounts=KERBEROS_FILES)
        self.http("kerberos.other.produce", "POST", f"/topics/{self.topic('acl')}", {"records": [{"value": "a"}]}, TEXT)
        self.http("kerberos.other.list", "GET", "/topics", body_mask=lambda b: json.dumps("cf-" in b))
        failures = {
            "stale-keytab": (keytab("stale", "bridge@KBRS.TEST"), conf),
            "unknown-principal": (keytab(principal="ghost@KBRS.TEST"), conf),
            "no-kdc": (keytab(), java_opts(**{"java.security.krb5.conf": "/kerberos/krb5-nokdc.conf"})),
            "no-service-name": (keytab(service=None), conf),
            "no-credentials": (krb5(principal="bridge@KBRS.TEST"), conf),
        }
        for case, (props, env) in failures.items():
            ready = self.start(props, wait_ready=False, env=env, mounts=KERBEROS_FILES)
            self.record(f"kerberos.{case}.ready", {"ready": ready})
            for name, args in (("produce", ("POST", f"/topics/{self.topic('acl')}", {"records": [{"value": "a"}]}, TEXT)),
                               ("list", ("GET", "/topics"))):
                self.fresh()
                try:
                    self.http(f"kerberos.{case}.{name}", *args)
                except OSError:  # the bridge stopped, or never listened
                    self.record(f"kerberos.{case}.{name}", {"status": "no connection"})

    def v_exit(self):
        """Exit codes: after other signals that stop the JVM, and when the bridge cannot start."""
        container = f"kbrs-bridge-{self.name}"

        def exit_code():
            try:
                subprocess.run(["podman", "wait", container], capture_output=True, timeout=60)
            except subprocess.TimeoutExpired:
                return "still running"
            out = subprocess.run(["podman", "inspect", "-f", "{{.State.ExitCode}}", container], capture_output=True,
                                 text=True)
            return out.stdout.strip()

        for signal_name in ("INT", "HUP"):
            self.start({})
            subprocess.run(["podman", "kill", "-s", signal_name, container], capture_output=True)
            self.record(f"exit.sig{signal_name.lower()}", {"code": exit_code()})
        failures = {"missing-exporter-config": {"bridge.metrics": "jmxPrometheusExporter",
                                                "bridge.metrics.exporter.config.path": "/nowhere.yaml"},
                    "invalid-port": {"http.port": "port"}}
        for case, props in failures.items():
            self.start(props, wait_ready=False)
            self.record(f"exit.{case}", {"code": exit_code()})

    def v_shutdown(self):
        """SIGTERM while a poll is waiting: is it answered, and are positions of auto-committing consumers kept?"""
        self.start({})
        self.create_topic("stop", 1)
        t, g = self.topic("stop"), f"stop-{self.run}"
        self.http("shutdown.seed", "POST", f"/topics/{t}", {"records": [{"value": "a"}, {"value": "b"}]}, TEXT)
        base = self.consumer("shutdown.create", g, "c", "text")
        self.http("shutdown.subscribe", "POST", base + "/subscription", {"topics": [t]}, V2)
        self.drain("shutdown.records", base, TEXT, 2)
        threading.Timer(0.5, lambda: subprocess.run(["podman", "stop", "-t", "30", f"kbrs-bridge-{self.name}"], capture_output=True)).start()
        t0 = time.time()
        try:
            r, data = self.raw("GET", base + "/records?timeout=3000", headers={"Accept": TEXT})
            answer = {"status": r.status}
        except (OSError, http.client.HTTPException):
            answer = {"dropped": True}
        self.record("shutdown.in-flight-poll", answer)
        subprocess.run(["podman", "wait", f"kbrs-bridge-{self.name}"], capture_output=True)
        code = subprocess.run(["podman", "inspect", "-f", "{{.State.ExitCode}}", f"kbrs-bridge-{self.name}"], capture_output=True, text=True)
        self.record("shutdown.exit", {"code": code.stdout.strip()})
        print(f"{self.name}: stopped {time.time() - t0 - 0.5:.1f}s after SIGTERM", file=sys.stderr)
        self.committed("shutdown.committed.side-effect", g)


def run(name, variants, run_id):
    v = Variant(name, run_id)
    for x in variants:
        v.t0 = time.time()
        getattr(v, "v_" + x)()
        v.run = run_id + x[:2]  # topics of the next variant
        print(f"{name}: {x} took {time.time() - v.t0:.0f}s", file=sys.stderr, flush=True)
    v.start({})
    return v.results


def main():
    every = [m[2:] for m in dir(Variant) if m.startswith("v_")]
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("variants", nargs="*", metavar="variant", help=", ".join(every))
    ap.add_argument("--shard", metavar="N/COUNT", help="run every COUNTth variant, starting with the Nth")
    a = ap.parse_args()
    variants = a.variants or every
    if unknown := set(variants) - set(every):
        ap.error(f"unknown variants: {', '.join(sorted(unknown))}")
    if a.shard:
        n, count = map(int, a.shard.split("/"))
        if not 1 <= n <= count <= len(variants):
            ap.error(f"invalid shard: {a.shard}")
        variants = variants[n - 1::count]
    print("variants: " + " ".join(variants), file=sys.stderr, flush=True)
    from expected import ACCEPTED
    run_id = format(int(time.time()), "x")
    with ThreadPoolExecutor() as pool:
        java, rust = pool.map(lambda n: run(n, variants, run_id), ("java", "rust"))
    WORK.joinpath("results.json").write_text(json.dumps({"java": java, "rust": rust}, indent=1))
    counts = {"identical": 0, "accepted": 0, "unexplained": 0}
    for case, j in java.items():
        r = rust.get(case)
        if j == r:
            counts["identical"] += 1
        elif case in ACCEPTED:
            counts["accepted"] += 1
            print(f"ACCEPT  {case}: {ACCEPTED[case]}")
        else:
            counts["unexplained"] += 1
            print(f"DIFF    {case}\n     java: {json.dumps(j)[:700]}\n     rust: {json.dumps(r)[:700]}")
    report_slow()
    print("\n" + ", ".join(f"{n} {k}" for k, n in counts.items()))
    return 1 if counts["unexplained"] else 0


if __name__ == "__main__":
    sys.exit(main())
