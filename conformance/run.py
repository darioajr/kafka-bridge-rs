#!/usr/bin/env python3
"""Differential conformance suite for the Kafka Bridge HTTP API.

Runs one scenario against the reference (Java) bridge and the candidate (Rust) bridge, each with its own
Kafka broker, and compares status code, content type and body byte for byte. Only values that cannot be equal
(UUIDs, broker-assigned timestamps) are masked. Side effects are read with Kafka's own CLI tools, not through
the bridge under test.

  conformance/run.py                      run both and compare
  conformance/run.py --only java --show   run one implementation and print what it answered
"""
import argparse, base64, http.client, json, re, subprocess, sys, time

TARGETS = {
    "java": {"api": 18080, "mgmt": 18081, "kafka": "kbrs-kafka-java"},
    "rust": {"api": 28080, "mgmt": 28081, "kafka": "kbrs-kafka-rust"},
}
V2 = "application/vnd.kafka.v2+json"
JSON = "application/vnd.kafka.json.v2+json"
BIN = "application/vnd.kafka.binary.v2+json"
TEXT = "application/vnd.kafka.text.v2+json"
HOST = "bridge.test:8080"
UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
# Timestamps set by the producer/broker at run time; explicit timestamps in the scenario are far from "now".
NOW_TS = re.compile(r'"timestamp":1[7-9]\d{11}')


# Duration of each request, by bridge and case.
SECONDS = {}


def report_slow():
    """Requests with the same answer that take much longer than in the Java bridge. Only a hint: machines vary."""
    for (name, case), java in SECONDS.items():
        rust = SECONDS.get(("rust", case))
        if name == "java" and rust is not None and rust > java + 5:
            print(f"SLOW    {case}: {rust:.1f}s, in Java {java:.1f}s")


def b64(s):
    return base64.b64encode(s.encode() if isinstance(s, str) else s).decode()


class Runner:
    def __init__(self, name, run_id):
        self.name, self.t, self.run = name, TARGETS[name], run_id
        self.results = {}
        self.conn = http.client.HTTPConnection("localhost", self.t["api"], timeout=60)

    # -- plumbing ------------------------------------------------------------------------------------------
    def topic(self, n):
        return f"cf-{self.run}-{n}"

    def raw(self, method, path, body=None, ctype=None, headers=None, mgmt=False):
        h = {"Host": HOST}
        if ctype:
            h["Content-Type"] = ctype
        h.update(headers or {})
        if body is not None and not isinstance(body, (bytes, str)):
            body = json.dumps(body)
        if isinstance(body, str):
            body = body.encode()
        conn = http.client.HTTPConnection("localhost", self.t["mgmt"], timeout=60) if mgmt else self.conn
        for attempt in (0, 1):
            try:
                conn.request(method, path, body=body, headers=h)
                r = conn.getresponse()
                data = r.read()
                return r, data
            except (http.client.RemoteDisconnected, ConnectionResetError, BrokenPipeError):
                conn.close()
                if attempt:
                    raise

    def fresh(self):
        """New connection. The Java bridge closes a connection's producer after an unknown-topic 404, and an
        immediate next produce on that connection is never answered (see docs/compatibility.md)."""
        self.conn.close()
        self.conn = http.client.HTTPConnection("localhost", self.t["api"], timeout=60)

    @staticmethod
    def mask(s):
        return NOW_TS.sub('"timestamp":<now>', UUID.sub("<uuid>", s))

    def record(self, case, value):
        assert case not in self.results, f"duplicate case {case}"
        self.results[case] = value

    def http(self, case, method, path, body=None, ctype=None, headers=None, mgmt=False, show_headers=(), body_mask=None):
        t0 = time.time()
        try:
            r, data = self.raw(method, path, body, ctype, headers, mgmt)
            SECONDS[self.name, case] = time.time() - t0
        except TimeoutError:
            self.fresh()
            self.record(case, {"status": "no response within 60s"})
            return None, b""
        text = self.mask(data.decode("utf-8", "replace"))
        if body_mask:
            text = body_mask(text)
        out = {"status": r.status, "content_type": r.getheader("content-type"), "body": text}
        for h in show_headers:
            out["header " + h] = r.getheader(h)
        self.record(case, out)
        return r, data

    def cli(self, script, *args, stdin=None):
        p = subprocess.run(["podman", "exec", "-i", self.t["kafka"], f"/opt/kafka/bin/{script}",
                            "--bootstrap-server", "localhost:9092", *args],
                           input=stdin, capture_output=True, text=True, timeout=90)
        return p.stdout + p.stderr

    def own_topics(self, body):
        return json.dumps(sorted(t for t in json.loads(body) if t.startswith(f"cf-{self.run}-")))

    def create_topic(self, n, partitions, *cfg):
        extra = [a for c in cfg for a in ("--config", c)]
        out = self.cli("kafka-topics.sh", "--create", "--topic", self.topic(n), "--partitions", str(partitions),
                       "--replication-factor", "1", *extra)
        assert "Created topic" in out, out

    def dump(self, case, n, count):
        """Records as Kafka holds them: partition, offset, timestamp, headers, key, value."""
        out = self.cli("kafka-console-consumer.sh", "--topic", self.topic(n), "--from-beginning",
                       "--timeout-ms", "6000", "--max-messages", str(count),
                       *[x for p in ("partition", "offset", "timestamp", "headers", "key", "value")
                         for x in ("--property", f"print.{p}=true")],
                       "--property", "null.literal=<NULL>")
        lines = [l for l in out.splitlines() if l.startswith(("CreateTime", "LogAppendTime"))]
        lines = [re.sub(r"CreateTime:1[7-9]\d{11}", "CreateTime:<now>", l) for l in lines]
        self.record(case, {"records": sorted(lines)})

    def committed(self, case, group):
        out = self.cli("kafka-consumer-groups.sh", "--describe", "--group", group, "--offsets")
        assert "TimeoutException" not in out, out
        rows = [l.split()[1:4] for l in out.splitlines() if l.startswith(group + " ")]
        self.record(case, {"committed": sorted(rows)})

    def group_gone(self, case, group):
        out = self.cli("kafka-consumer-groups.sh", "--describe", "--group", group, "--state")
        self.record(case, {"state": "Empty" if "Empty" in out else "Stable" if "Stable" in out else out})

    def consumer(self, case, group, name, fmt, **extra):
        self.http(case, "POST", f"/consumers/{group}", {"name": name, "format": fmt, **extra}, V2)
        return f"/consumers/{group}/instances/{name}"

    def drain(self, case, base, accept, want, tries=60, query="timeout=500"):
        """Polls until `want` records arrive. Batch boundaries are timing dependent, the records are not."""
        got, statuses, ctypes = [], set(), set()
        for _ in range(tries):
            r, data = self.raw("GET", f"{base}/records?{query}", headers={"Accept": accept})
            statuses.add(r.status)
            ctypes.add(r.getheader("content-type"))
            if r.status != 200:
                got.append(data.decode())
                break
            batch = json.loads(data)
            got += batch
            if len(got) >= want and (want or not batch):
                break
        if got and isinstance(got[0], dict):
            got.sort(key=lambda m: (m["topic"], m["partition"], m["offset"]))
        self.record(case, {"status": sorted(statuses), "content_type": sorted(ctypes),
                           "records": [self.mask(json.dumps(m, ensure_ascii=False, separators=(",", ":"))) for m in got]})
        return got

    # -- scenario ------------------------------------------------------------------------------------------
    def scenario(self):
        for s in ("info", "routing", "admin", "validation", "produce", "consume", "consumer_errors",
                  "json_text", "compression", "offsets", "by_duration", "seek", "subscriptions", "edge", "forwarded"):
            getattr(self, "s_" + s)()
        return self.results

    def s_info(self):
        self.http("info.version", "GET", "/")
        self.http("info.openapi", "GET", "/openapi")
        self.http("info.openapi-v3", "GET", "/openapi/v3")
        self.http("info.openapi-forwarded-path", "GET", "/openapi", headers={"X-Forwarded-Path": "/app/kafka"})
        self.http("info.openapi-forwarded-prefix", "GET", "/openapi", headers={"X-Forwarded-Prefix": "/pre"})
        self.http("mgmt.healthy", "GET", "/healthy", mgmt=True)
        self.http("mgmt.ready", "GET", "/ready", mgmt=True)
        self.http("mgmt.metrics-disabled", "GET", "/metrics", mgmt=True)
        self.http("mgmt.unknown", "GET", "/nope", mgmt=True)
        self.http("mgmt.api-path-on-mgmt-port", "GET", "/topics", mgmt=True)

    def s_routing(self):
        self.http("routing.unknown-path", "GET", "/unknown")
        self.http("routing.healthy-on-api-port", "GET", "/healthy")
        self.http("routing.method-not-allowed", "PUT", "/topics")
        self.http("routing.method-not-allowed-delete", "DELETE", "/topics/x")
        # Topics are listed in hash order, and the broker may hold topics of earlier runs.
        self.http("routing.trailing-slash", "GET", "/topics/", body_mask=lambda b: self.own_topics(b))
        self.http("routing.options", "OPTIONS", "/topics")
        self.http("routing.head", "HEAD", "/topics")

    def s_admin(self):
        t = self.topic("admin")
        self.http("admin.create", "POST", "/admin/topics",
                  {"topic_name": t, "partitions_count": 3, "replication_factor": 1}, JSON)
        time.sleep(1)
        self.http("admin.create-duplicate", "POST", "/admin/topics",
                  {"topic_name": t, "partitions_count": 3, "replication_factor": 1}, JSON)
        self.http("admin.create-defaults", "POST", "/admin/topics", {"topic_name": self.topic("admin-def")}, JSON)
        self.http("admin.create-nulls", "POST", "/admin/topics",
                  {"topic_name": self.topic("admin-null"), "partitions_count": None, "replication_factor": None}, JSON)
        self.http("admin.create-bad-replication", "POST", "/admin/topics",
                  {"topic_name": self.topic("admin-bad"), "partitions_count": 1, "replication_factor": 3}, JSON)
        self.http("admin.create-zero-partitions", "POST", "/admin/topics",
                  {"topic_name": self.topic("admin-bad"), "partitions_count": 0, "replication_factor": 1}, JSON)
        self.http("admin.create-invalid-name", "POST", "/admin/topics", {"topic_name": "bad name!"}, JSON)
        self.http("admin.create-missing-name", "POST", "/admin/topics", {"partitions_count": 1}, JSON)
        self.http("admin.create-empty-object", "POST", "/admin/topics", {}, JSON)
        self.http("admin.create-wrong-type", "POST", "/admin/topics", {"topic_name": t, "partitions_count": "x"}, JSON)
        self.http("admin.create-unknown-prop", "POST", "/admin/topics", {"topic_name": t, "foo": 1}, JSON)
        self.http("admin.create-wrong-content-type", "POST", "/admin/topics", {"topic_name": t}, V2)
        time.sleep(1)
        out = self.cli("kafka-topics.sh", "--describe", "--topic", t)
        self.record("admin.create.side-effect", {"partitions": len(re.findall(r"Partition: \d", out)),
                                                 "rf": re.findall(r"ReplicationFactor: (\d+)", out)})
        self.http("admin.get-partitions", "GET", f"/topics/{t}/partitions")
        self.http("admin.get-partition", "GET", f"/topics/{t}/partitions/2")
        self.http("admin.get-partition-out-of-range", "GET", f"/topics/{t}/partitions/3")
        self.http("admin.get-partition-negative", "GET", f"/topics/{t}/partitions/-1")
        self.http("admin.get-partition-nan", "GET", f"/topics/{t}/partitions/abc")
        self.http("admin.get-partition-float", "GET", f"/topics/{t}/partitions/1.5")
        self.http("admin.get-partition-overflow", "GET", f"/topics/{t}/partitions/99999999999")
        self.http("admin.get-partitions-missing-topic", "GET", "/topics/missing-topic/partitions")
        self.http("admin.get-partition-missing-topic", "GET", "/topics/missing-topic/partitions/0")
        self.http("admin.get-topic-missing", "GET", "/topics/missing-topic")
        self.http("admin.offsets-missing-topic", "GET", "/topics/missing-topic/partitions/0/offsets")
        self.http("admin.offsets-missing-partition", "GET", f"/topics/{t}/partitions/9/offsets")
        self.http("admin.offsets-empty", "GET", f"/topics/{t}/partitions/0/offsets")
        self.http("admin.offsets-nan", "GET", f"/topics/{t}/partitions/abc/offsets")
        # Topic configuration: names and values; order is a Java hash order, so it is compared as a set.
        r, data = self.raw("GET", f"/topics/{t}")
        j = json.loads(data)
        self.record("admin.get-topic", {"status": r.status, "content_type": r.getheader("content-type"),
                                        "keys": list(j), "name": j.get("name"), "partitions": j.get("partitions"),
                                        "configs": sorted(j.get("configs", {}).items())})
        r, data = self.raw("GET", "/topics")
        mine = [x for x in json.loads(data) if self.run in x or x.startswith("__")]
        self.record("admin.list-topics", {"status": r.status, "content_type": r.getheader("content-type"),
                                          "topics": sorted(mine)})

    def s_validation(self):
        t = self.topic("val")
        self.create_topic("val", 1)
        p = f"/topics/{t}"
        ok = {"records": [{"value": "x"}]}
        self.http("val.no-content-type", "POST", p, json.dumps(ok))
        self.http("val.unknown-content-type", "POST", p, ok, "application/json")
        self.http("val.v2-content-type", "POST", p, ok, V2)
        self.http("val.content-type-charset", "POST", p, ok, TEXT + "; charset=utf-8")
        self.http("val.content-type-uppercase", "POST", p, ok, TEXT.upper())
        self.http("val.empty-body", "POST", p, "", JSON)
        self.http("val.no-body", "POST", p, None, JSON)
        self.http("val.malformed-json", "POST", p, '{"records": [', JSON)
        self.http("val.not-json", "POST", p, "hello", JSON)
        self.http("val.array-body", "POST", p, "[]", JSON)
        self.http("val.string-body", "POST", p, '"x"', JSON)
        self.http("val.empty-object", "POST", p, "{}", JSON)
        self.http("val.empty-records", "POST", p, {"records": []}, JSON)
        self.http("val.records-not-array", "POST", p, {"records": {}}, JSON)
        self.http("val.record-not-object", "POST", p, {"records": ["x"]}, JSON)
        self.http("val.missing-value", "POST", p, {"records": [{"key": "k"}]}, JSON)
        self.http("val.unknown-root-prop", "POST", p, {"records": [{"value": "x"}], "foo": 1}, JSON)
        self.http("val.unknown-record-prop", "POST", p, {"records": [{"value": "x", "foo": 1}]}, JSON)
        self.http("val.partition-string", "POST", p, {"records": [{"value": "x", "partition": "0"}]}, JSON)
        self.http("val.partition-float", "POST", p, {"records": [{"value": "x", "partition": 0.5}]}, JSON)
        self.http("val.timestamp-string", "POST", p, {"records": [{"value": "x", "timestamp": "now"}]}, JSON)
        self.http("val.headers-not-array", "POST", p, {"records": [{"value": "x", "headers": {}}]}, JSON)
        self.http("val.header-missing-value", "POST", p, {"records": [{"value": "x", "headers": [{"key": "a"}]}]}, JSON)
        self.http("val.header-bad-base64", "POST", p,
                  {"records": [{"value": "x", "headers": [{"key": "a", "value": "%%%"}]}]}, JSON)
        self.http("val.json-number-value", "POST", p, {"records": [{"value": 42}]}, JSON)
        self.http("val.json-bool-value", "POST", p, {"records": [{"value": True}]}, JSON)
        self.http("val.json-null-key", "POST", p, {"records": [{"key": None, "value": "x"}]}, JSON)
        self.http("val.json-number-key", "POST", p, {"records": [{"key": 1, "value": "x"}]}, JSON)
        self.http("val.binary-not-base64", "POST", p, {"records": [{"value": "not base64!"}]}, BIN)
        self.http("val.binary-key-not-base64", "POST", p, {"records": [{"key": "!!", "value": b64("x")}]}, BIN)
        self.http("val.binary-object-value", "POST", p, {"records": [{"value": {"a": 1}}]}, BIN)
        self.http("val.binary-null-value", "POST", p, {"records": [{"value": None}]}, BIN)
        self.http("val.text-object-value", "POST", p, {"records": [{"value": {"a": 1}}]}, TEXT)
        self.http("val.text-object-key", "POST", p, {"records": [{"key": {"a": 1}, "value": "x"}]}, TEXT)
        self.http("val.text-null-value", "POST", p, {"records": [{"value": None}]}, TEXT)
        self.http("val.multiple-errors", "POST", p, {"records": [{"foo": 1}, {"value": 5, "partition": "a"}], "bar": 2}, JSON)
        self.http("val.partition-in-body-and-path", "POST", p + "/partitions/0",
                  {"records": [{"value": "x", "partition": 0}]}, JSON)
        self.http("val.partition-path-nan", "POST", p + "/partitions/abc", ok, JSON)
        self.http("val.partition-path-negative", "POST", p + "/partitions/-1", ok, JSON)
        self.http("val.partition-negative-in-body", "POST", p, {"records": [{"value": "x", "partition": -1}]}, JSON)
        self.http("val.timestamp-negative", "POST", p, {"records": [{"value": "x", "timestamp": -5}]}, JSON)
        self.http("val.async-not-boolean", "POST", p + "?async=maybe", ok, JSON)
        self.http("val.missing-topic", "POST", "/topics/missing-topic", ok, JSON)
        self.fresh()
        self.http("val.missing-partition", "POST", p + "/partitions/7", ok, JSON)
        self.fresh()
        self.http("val.missing-partition-in-body", "POST", p, {"records": [{"value": "a"}, {"value": "x", "partition": 7}]}, JSON)
        self.fresh()
        self.http("val.invalid-topic-name", "POST", "/topics/bad%20name", ok, JSON)
        self.fresh()
        self.http("val.too-large-record", "POST", p, {"records": [{"value": "z" * 1_100_000}]}, TEXT)
        self.http("val.batch-partially-bad", "POST", p,
                  {"records": [{"value": b64("a")}, {"value": "??"}]}, BIN)

    def s_produce(self):
        # Single-partition topics keep offsets deterministic.
        self.create_topic("json", 1)
        p = f"/topics/{self.topic('json')}"
        ts = 1500000000000
        self.http("produce.json-basic", "POST", p, {"records": [{"key": "k", "value": {"a": 1, "b": [1, 2]}}]}, JSON)
        self.http("produce.json-multi", "POST", p, {"records": [{"value": "s"}, {"value": [1, "x", None]}, {"value": None}]}, JSON)
        self.http("produce.json-timestamp-headers", "POST", p,
                  {"records": [{"key": {"id": 7}, "value": {}, "timestamp": ts,
                                "headers": [{"key": "h1", "value": b64("v1")}, {"key": "h1", "value": b64("v2")}]}]}, JSON)
        self.http("produce.json-numbers", "POST", p,
                  '{"records":[{"value":{"z":1.0,"a":1e5,"c":1.10,"big":12345678901234567890123,"d":12345678.9,'
                  '"s":0.00001,"n":-0.0,"i":9223372036854775807,"e":1E400}}]}'.replace(',"e":1E400', ""), JSON)
        self.http("produce.json-unicode", "POST", p,
                  '{"records":[{"value":{"u":"ação \\u00e9 \\ud83d\\ude80 日本","esc":"\\"\\\\\\/\\b\\f\\n\\r\\t\\u0001\\u001f\\u007f\\u2028"}}]}', JSON)
        self.http("produce.json-duplicate-keys", "POST", p, '{"records":[{"value":{"a":1,"a":2}}]}', JSON)
        self.http("produce.json-whitespace", "POST", p, '{ "records" : [ { "value" : { "a" : [ 1 , 2 ] } } ] }', JSON)
        self.dump("produce.json.side-effect", "json", 9)

        self.create_topic("text", 1)
        p = f"/topics/{self.topic('text')}"
        self.http("produce.text", "POST", p, {"records": [{"key": "k", "value": "hello"}, {"value": "ação 🚀"}, {"value": ""}]}, TEXT)
        self.dump("produce.text.side-effect", "text", 3)

        self.create_topic("bin", 1)
        p = f"/topics/{self.topic('bin')}"
        self.http("produce.binary", "POST", p, {"records": [{"key": b64("k"), "value": b64("raw")}, {"value": ""}]}, BIN)
        self.http("produce.binary-unpadded", "POST", p, {"records": [{"value": "YQ"}]}, BIN)
        self.http("produce.binary-urlsafe", "POST", p, {"records": [{"value": "-_-_"}]}, BIN)
        self.dump("produce.binary.side-effect", "bin", 3)

        self.create_topic("parts", 4)
        t = self.topic("parts")
        self.http("produce.to-partition-path", "POST", f"/topics/{t}/partitions/2", {"records": [{"value": "p2"}, {"value": "p2b"}]}, TEXT)
        self.http("produce.to-partition-body", "POST", f"/topics/{t}", {"records": [{"value": "p1", "partition": 1}, {"value": "p3", "partition": 3}]}, TEXT)
        # Key -> partition must use the same hash as the Java client (murmur2), or keyed data would be split.
        self.http("produce.keyed-partitioning", "POST", f"/topics/{t}",
                  {"records": [{"key": f"key-{i}", "value": str(i)} for i in range(40)]}, TEXT)
        self.http("produce.empty-key-partitioning", "POST", f"/topics/{t}", {"records": [{"key": "", "value": "e"}]}, TEXT)
        self.dump("produce.partitions.side-effect", "parts", 45)

        self.create_topic("async", 1)
        t = self.topic("async")
        self.http("produce.async", "POST", f"/topics/{t}?async=true", {"records": [{"value": "a1"}, {"value": "a2"}]}, TEXT)
        self.http("produce.async-false", "POST", f"/topics/{t}?async=false", {"records": [{"value": "a3"}]}, TEXT)
        self.dump("produce.async.side-effect", "async", 3)

        # Producing to a deleted record range / empty offsets is covered by the admin offsets endpoint.
        self.http("produce.offsets-after", "GET", f"/topics/{t}/partitions/0/offsets")

        self.create_topic("small", 1, "max.message.bytes=200")
        self.http("produce.broker-rejects-size", "POST", f"/topics/{self.topic('small')}", {"records": [{"value": "y" * 500}]}, TEXT)

    def s_consume(self):
        g = f"cg-{self.run}"
        for fmt, acc, n in (("json", JSON, 9), ("text", TEXT, 3), ("binary", BIN, 3)):
            src = {"json": "json", "text": "text", "binary": "bin"}[fmt]
            base = self.consumer(f"consume.{fmt}.create", f"{g}-{fmt}", "c1", fmt)
            self.http(f"consume.{fmt}.subscribe", "POST", base + "/subscription", {"topics": [self.topic(src)]}, V2)
            self.drain(f"consume.{fmt}.records", base, acc, n)
            self.http(f"consume.{fmt}.list-subscriptions", "GET", base + "/subscription")
            self.http(f"consume.{fmt}.empty-poll", "GET", base + "/records?timeout=200", headers={"Accept": acc})
            self.http(f"consume.{fmt}.delete", "DELETE", base)
            self.group_gone(f"consume.{fmt}.delete.side-effect", f"{g}-{fmt}")

        # Non-JSON payloads read by a JSON consumer.
        base = self.consumer("consume.mismatch.create", f"{g}-mm", "c1", "json")
        self.http("consume.mismatch.subscribe", "POST", base + "/subscription", {"topics": [self.topic("text")]}, V2)
        status = None
        for _ in range(30):
            r, data = self.raw("GET", base + "/records?timeout=500", headers={"Accept": JSON})
            status = r.status
            if r.status != 200 or json.loads(data):
                break
        self.record("consume.mismatch.poll", {"status": status, "content_type": r.getheader("content-type"),
                                              "error_code": json.loads(data).get("error_code")})
        self.http("consume.mismatch.next-poll", "GET", base + "/records?timeout=300", headers={"Accept": JSON})
        self.http("consume.mismatch.delete", "DELETE", base)

    def s_json_text(self):
        """JSON as other producers may have written it, read by a JSON consumer. Bodies are compared as text."""
        values = [
            '{"id":1,"active":true,"amount":12.5,"note":"plain é🚀"}',
            ' { "a" : [ 1 , 2.50 , null ] ,\r\n\t"b" : { } , "c" : [ ] } ',
            '[0,-0,-0.0,1e5,1E-7,0.001,12345678.9,1.10,123456789012345678901234567890]',
            '{"a":1,"b":0,"a":2}', '{"a":{"a":1},"b":[{"a":1},{"a":2}]}', '{"a":1,"\\u0061":2}',
            r'"tab \t slash \/ quote \" unicode \u00e9 \ud83d\ude80 control \u001f"', '"\u007f\u2028"', '""', "true", "42",
            json.dumps({f"k{i}": i for i in range(40)}), "[" * 70 + "]" * 70,
            json.dumps({"long": "abcdefghijklmnopqrstuvwxyz" * 40}),
        ]
        self.create_topic("json-text", 1)
        topic = self.topic("json-text")
        self.http("json-text.produce", "POST", f"/topics/{topic}",
                  {"records": [{"key": v, "value": v} for v in values]}, TEXT)
        base = self.consumer("json-text.create", f"jt-{self.run}", "c", "json", **{"auto.offset.reset": "earliest"})
        self.http("json-text.subscribe", "POST", base + "/subscription", {"topics": [topic]}, V2)
        text, count, status = [], 0, None
        for _ in range(60):
            r, data = self.raw("GET", base + "/records?timeout=500", headers={"Accept": JSON})
            status = r.status
            if status != 200:
                text.append(data.decode())
                break
            if data != b"[]":
                text.append(data.decode()[1:-1])
                count += len(json.loads(data))
            if count >= len(values):
                break
        self.record("json-text.records", {"status": status, "count": count, "text": self.mask(",".join(text))})
        self.http("json-text.delete", "DELETE", base)

    def s_compression(self):
        """Batches that other producers compressed, with each codec."""
        for codec in ("gzip", "snappy", "lz4", "zstd"):
            name = f"compressed-{codec}"
            self.create_topic(name, 1)
            lines = "".join(f"k{i}\tvalue {i} {'abcdefghij' * 20}\n" for i in range(100))
            self.cli("kafka-console-producer.sh", "--topic", self.topic(name), "--compression-codec", codec,
                     "--property", "parse.key=true", stdin=lines)
            assert self.codecs(name) == [codec], f"the topic is not compressed with {codec}: {self.codecs(name)}"
            base = self.consumer(f"compression.{codec}.create", f"cz-{self.run}-{codec}", "c", "text",
                                 **{"auto.offset.reset": "earliest"})
            self.http(f"compression.{codec}.subscribe", "POST", base + "/subscription", {"topics": [self.topic(name)]}, V2)
            self.drain(f"compression.{codec}.records", base, TEXT, 100)
            self.http(f"compression.{codec}.delete", "DELETE", base)

    def codecs(self, name):
        """Compression of the batches of partition 0, read from the broker's log file."""
        out = subprocess.run(["podman", "exec", self.t["kafka"], "sh", "-c",
                              f"/opt/kafka/bin/kafka-dump-log.sh --files $(find / -path '*/{self.topic(name)}-0/*.log' 2>/dev/null)"],
                             capture_output=True, text=True, timeout=90).stdout
        return sorted(set(re.findall(r"compresscodec: (\w+)", out)))

    def s_consumer_errors(self):
        g = f"ce-{self.run}"
        self.http("cons.create-no-body", "POST", f"/consumers/{g}", None, V2)
        self.http("cons.create-no-body-no-ctype", "POST", f"/consumers/{g}")
        self.http("cons.create-empty-object", "POST", f"/consumers/{g}", {}, V2)
        self.http("cons.create-bad-format", "POST", f"/consumers/{g}", {"name": "bad", "format": "avro"}, V2)
        self.http("cons.create-bad-reset", "POST", f"/consumers/{g}", {"name": "bad", "auto.offset.reset": "foo"}, V2)
        self.http("cons.create-bad-isolation", "POST", f"/consumers/{g}", {"name": "bad", "isolation.level": "foo"}, V2)
        self.http("cons.create-bad-fetch-min", "POST", f"/consumers/{g}", {"name": "bad", "fetch.min.bytes": -1}, V2)
        self.http("cons.create-autocommit-string", "POST", f"/consumers/{g}", {"name": "bad", "enable.auto.commit": "true"}, V2)
        self.http("cons.create-fetch-string", "POST", f"/consumers/{g}", {"name": "bad", "fetch.min.bytes": "1"}, V2)
        self.http("cons.create-unknown-prop", "POST", f"/consumers/{g}", {"name": "bad", "foo": "bar"}, V2)
        self.http("cons.create-wrong-ctype", "POST", f"/consumers/{g}", {"name": "bad"}, JSON)
        self.http("cons.create-malformed", "POST", f"/consumers/{g}", "{", V2)
        base = self.consumer("cons.create-full", g, "full", "json", **{
            "auto.offset.reset": "earliest", "enable.auto.commit": False, "fetch.min.bytes": 512,
            "consumer.request.timeout.ms": 30000, "isolation.level": "read_committed"})
        self.consumer("cons.create-duplicate", g, "full", "json")
        self.consumer("cons.create-same-name-other-group", g + "x", "full", "json")
        self.http("cons.delete-other-group", "DELETE", f"/consumers/{g}x/instances/full")
        self.http("cons.poll-not-subscribed", "GET", base + "/records", headers={"Accept": JSON})
        self.http("cons.subscribe-neither", "POST", base + "/subscription", {}, V2)
        self.http("cons.subscribe-both", "POST", base + "/subscription", {"topics": ["a"], "topic_pattern": "b"}, V2)
        self.http("cons.subscribe-wrong-type", "POST", base + "/subscription", {"topics": "a"}, V2)
        self.http("cons.subscribe-unknown-prop", "POST", base + "/subscription", {"topicz": ["a"]}, V2)
        self.http("cons.subscribe-no-body", "POST", base + "/subscription", None, V2)
        self.http("cons.subscribe-bad-pattern", "POST", base + "/subscription", {"topic_pattern": "(["}, V2,
                  body_mask=lambda s: re.sub(r'"message":".*"', '"message":"<regex error>"', s, flags=re.S))
        self.http("cons.subscribe", "POST", base + "/subscription", {"topics": [self.topic("text")]}, V2)
        self.http("cons.assign-after-subscribe", "POST", base + "/assignments",
                  {"partitions": [{"topic": self.topic("text"), "partition": 0}]}, V2)
        self.http("cons.poll-no-accept", "GET", base + "/records")
        self.http("cons.poll-wrong-accept", "GET", base + "/records", headers={"Accept": BIN})
        self.http("cons.poll-any-accept", "GET", base + "/records", headers={"Accept": "*/*"})
        self.http("cons.poll-bad-timeout", "GET", base + "/records?timeout=abc", headers={"Accept": JSON})
        self.http("cons.poll-bad-max-bytes", "GET", base + "/records?max_bytes=1.5", headers={"Accept": JSON})
        self.http("cons.delete", "DELETE", base)
        self.http("cons.delete-again", "DELETE", base)
        nf = f"/consumers/{g}/instances/ghost"
        part = {"partitions": [{"topic": "t", "partition": 0}]}
        off = {"offsets": [{"topic": "t", "partition": 0, "offset": 0}]}
        self.http("cons.404-poll", "GET", nf + "/records", headers={"Accept": JSON})
        self.http("cons.404-subscribe", "POST", nf + "/subscription", {"topics": ["a"]}, V2)
        self.http("cons.404-unsubscribe", "DELETE", nf + "/subscription")
        self.http("cons.404-list", "GET", nf + "/subscription")
        self.http("cons.404-assign", "POST", nf + "/assignments", part, V2)
        self.http("cons.404-commit", "POST", nf + "/offsets", off, V2)
        self.http("cons.404-commit-empty", "POST", nf + "/offsets")
        self.http("cons.404-seek", "POST", nf + "/positions", off, V2)
        self.http("cons.404-beginning", "POST", nf + "/positions/beginning", part, V2)
        self.http("cons.404-end", "POST", nf + "/positions/end", part, V2)
        self.http("cons.404-but-invalid-body", "POST", nf + "/positions", {"offsets": "x"}, V2)

        # Response larger than max_bytes: 422 and the records are lost for this consumer (position has advanced).
        base = self.consumer("cons.maxbytes.create", g + "mb", "c", "text")
        self.http("cons.maxbytes.assign", "POST", base + "/assignments", {"partitions": [{"topic": self.topic("text"), "partition": 0}]}, V2)
        for _ in range(30):
            r, data = self.raw("GET", base + "/records?timeout=500&max_bytes=10", headers={"Accept": TEXT})
            if data != b"[]":
                break
        self.record("cons.maxbytes.poll", {"status": r.status, "body": data.decode()})
        self.http("cons.maxbytes.next-poll", "GET", base + "/records?timeout=500", headers={"Accept": TEXT})
        self.http("cons.maxbytes.delete", "DELETE", base)

    def s_offsets(self):
        self.create_topic("off", 2)
        t = self.topic("off")
        for p in (0, 1):
            self.http(f"offsets.seed-{p}", "POST", f"/topics/{t}/partitions/{p}", {"records": [{"value": f"{p}-{i}"} for i in range(5)]}, TEXT)
        g = f"co-{self.run}"
        base = self.consumer("offsets.create", g, "c1", "text", **{"enable.auto.commit": False})
        self.http("offsets.assign", "POST", base + "/assignments",
                  {"partitions": [{"topic": t, "partition": 0}, {"topic": t, "partition": 1}]}, V2)
        self.http("offsets.list-assigned", "GET", base + "/subscription",
                  body_mask=lambda b: b.replace("[1,0]", "[0,1]"))  # hash order in Java
        self.drain("offsets.read-all", base, TEXT, 10)
        self.committed("offsets.nothing-committed.side-effect", g)
        self.http("offsets.commit-explicit", "POST", base + "/offsets",
                  {"offsets": [{"topic": t, "partition": 0, "offset": 3}]}, V2)
        self.committed("offsets.commit-explicit.side-effect", g)
        self.http("offsets.commit-empty-body", "POST", base + "/offsets")
        self.committed("offsets.commit-empty-body.side-effect", g)
        self.http("offsets.commit-empty-list", "POST", base + "/offsets", {"offsets": []}, V2)
        self.http("offsets.commit-missing-offset", "POST", base + "/offsets", {"offsets": [{"topic": t, "partition": 0}]}, V2)
        self.http("offsets.commit-negative", "POST", base + "/offsets", {"offsets": [{"topic": t, "partition": 0, "offset": -3}]}, V2)
        self.http("offsets.commit-metadata-prop", "POST", base + "/offsets",
                  {"offsets": [{"topic": t, "partition": 0, "offset": 1, "metadata": "m"}]}, V2)
        self.http("offsets.commit-past-end", "POST", base + "/offsets", {"offsets": [{"topic": t, "partition": 1, "offset": 100}]}, V2)
        self.committed("offsets.commit-past-end.side-effect", g)
        self.http("offsets.commit-unknown-topic", "POST", base + "/offsets", {"offsets": [{"topic": "missing-topic", "partition": 0, "offset": 1}]}, V2)
        self.http("offsets.restore", "POST", base + "/offsets",
                  {"offsets": [{"topic": t, "partition": 0, "offset": 3}, {"topic": t, "partition": 1, "offset": 5}]}, V2)
        self.http("offsets.delete", "DELETE", base)
        # A new member of the group resumes from the committed offsets.
        base = self.consumer("offsets.resume.create", g, "c2", "text", **{"enable.auto.commit": False})
        self.http("offsets.resume.subscribe", "POST", base + "/subscription", {"topics": [t]}, V2)
        self.drain("offsets.resume.records", base, TEXT, 2)
        self.http("offsets.resume.delete", "DELETE", base)
        self.committed("offsets.resume.no-autocommit.side-effect", g)
        # enable.auto.commit=true commits on close.
        g2 = g + "-auto"
        base = self.consumer("offsets.auto.create", g2, "c", "text", **{"enable.auto.commit": True})
        self.http("offsets.auto.subscribe", "POST", base + "/subscription", {"topics": [t]}, V2)
        self.drain("offsets.auto.records", base, TEXT, 10)
        self.http("offsets.auto.delete", "DELETE", base)
        self.committed("offsets.auto.side-effect", g2)
        # auto.offset.reset=latest only sees new records.
        base = self.consumer("offsets.latest.create", g + "-latest", "c", "text", **{"auto.offset.reset": "latest"})
        self.http("offsets.latest.assign", "POST", base + "/assignments", {"partitions": [{"topic": t, "partition": 0}]}, V2)
        self.drain("offsets.latest.nothing", base, TEXT, 0, tries=4)
        self.http("offsets.latest.produce", "POST", f"/topics/{t}/partitions/0", {"records": [{"value": "new"}]}, TEXT)
        self.drain("offsets.latest.records", base, TEXT, 1)
        self.http("offsets.latest.delete", "DELETE", base)

    def s_by_duration(self):
        """auto.offset.reset=by_duration: the first record not older than the duration, or the end."""
        g = f"cd-{self.run}"
        self.create_topic("dur", 2)
        self.create_topic("dur-empty", 1)
        t, empty = self.topic("dur"), self.topic("dur-empty")
        # Timestamps relative to the clock of the containers, which may differ from this machine's.
        now = int(subprocess.run(["podman", "exec", self.t["kafka"], "date", "+%s%3N"], capture_output=True, text=True,
                                 check=True).stdout)
        hour = 3_600_000
        records = lambda p, ages: {"records": [{"value": f"p{p}-{a}h", "partition": p, "timestamp": now - a * hour}
                                               for a in ages]}
        self.http("dur.seed-0", "POST", f"/topics/{t}", records(0, [3, 2]), TEXT)
        self.http("dur.seed-0-recent", "POST", f"/topics/{t}", {"records": [
            {"value": f"p0-{m}m", "partition": 0, "timestamp": now - m * 60_000} for m in (20, 10)]}, TEXT)
        self.http("dur.seed-1", "POST", f"/topics/{t}", records(1, [5]), TEXT)
        for case, duration, want in (("hour", "PT1H", 2), ("day", "P1D", 5), ("minute", "PT1M", 0),
                                     ("mixed", "PT2H30M", 3), ("trimmed", " PT15M", 1)):
            reset = f"by_duration:{duration}" if case != "trimmed" else " by_duration:PT15M "
            base = self.consumer(f"dur.{case}.create", f"{g}-{case}", "c", "text", **{"auto.offset.reset": reset})
            self.http(f"dur.{case}.subscribe", "POST", base + "/subscription", {"topics": [t]}, V2)
            self.drain(f"dur.{case}.records", base, TEXT, want, tries=60 if want else 6)
            self.http(f"dur.{case}.delete", "DELETE", base)
        # Nothing that recent, or nothing at all: the end, so only new records are read.
        base = self.consumer("dur.empty.create", f"{g}-empty", "c", "text", **{"auto.offset.reset": "by_duration:P7D"})
        self.http("dur.empty.subscribe", "POST", base + "/subscription", {"topics": [empty]}, V2)
        self.drain("dur.empty.nothing", base, TEXT, 0, tries=6)
        self.http("dur.empty.produce", "POST", f"/topics/{empty}", {"records": [{"value": "new"}]}, TEXT)
        self.drain("dur.empty.records", base, TEXT, 1)
        self.http("dur.empty.delete", "DELETE", base)
        # A committed offset wins over the policy.
        base = self.consumer("dur.committed.create", f"{g}-committed", "c", "text", **{"auto.offset.reset": "by_duration:P1D"})
        self.http("dur.committed.commit", "POST", base + "/offsets",
                  {"offsets": [{"topic": t, "partition": 0, "offset": 3}, {"topic": t, "partition": 1, "offset": 1}]}, V2)
        self.http("dur.committed.subscribe", "POST", base + "/subscription", {"topics": [t]}, V2)
        self.drain("dur.committed.records", base, TEXT, 1)
        self.http("dur.committed.delete", "DELETE", base)
        # Out of range: the policy applies again.
        base = self.consumer("dur.range.create", f"{g}-range", "c", "text", **{"auto.offset.reset": "by_duration:PT1H"})
        self.http("dur.range.assign", "POST", base + "/assignments", {"partitions": [{"topic": t, "partition": 0}]}, V2)
        self.drain("dur.range.records", base, TEXT, 2)
        self.http("dur.range.seek", "POST", base + "/positions", {"offsets": [{"topic": t, "partition": 0, "offset": 1000}]}, V2)
        self.drain("dur.range.again", base, TEXT, 2)
        self.http("dur.range.delete", "DELETE", base)
        base = self.consumer("dur.range-sub.create", f"{g}-range-sub", "c", "text", **{"auto.offset.reset": "by_duration:PT1H"})
        self.http("dur.range-sub.subscribe", "POST", base + "/subscription", {"topics": [t]}, V2)
        self.drain("dur.range-sub.records", base, TEXT, 2)
        self.http("dur.range-sub.seek", "POST", base + "/positions", {"offsets": [{"topic": t, "partition": 1, "offset": 1000}]}, V2)
        self.http("dur.range-sub.produce", "POST", f"/topics/{t}", {"records": [{"value": "p1-new", "partition": 1}]}, TEXT)
        self.drain("dur.range-sub.again", base, TEXT, 1)
        self.http("dur.range-sub.delete", "DELETE", base)
        for case, value in (("negative", "by_duration:PT-1H"), ("no-p", "by_duration:1H"), ("empty", "by_duration:"),
                            ("upper", "BY_DURATION:PT1H"), ("space", "by_duration: PT1H"), ("weeks", "by_duration:P1W"),
                            ("overflow", "by_duration:PT99999999999999999999H")):
            self.http(f"dur.invalid.{case}", "POST", f"/consumers/{g}", {"name": case, "auto.offset.reset": value}, V2)

    def s_seek(self):
        self.create_topic("seek", 1)
        t = self.topic("seek")
        self.http("seek.seed", "POST", f"/topics/{t}", {"records": [{"value": f"v{i}"} for i in range(6)]}, TEXT)
        base = self.consumer("seek.create", f"cs-{self.run}", "c1", "text")
        pos = lambda o, p=0, tt=t: {"offsets": [{"topic": tt, "partition": p, "offset": o}]}
        part = {"partitions": [{"topic": t, "partition": 0}]}
        self.http("seek.not-assigned", "POST", base + "/positions", pos(0), V2)
        self.http("seek.beginning-not-assigned", "POST", base + "/positions/beginning", part, V2)
        self.http("seek.end-not-assigned", "POST", base + "/positions/end", part, V2)
        self.http("seek.assign", "POST", base + "/assignments", part, V2)
        self.http("seek.before-first-poll", "POST", base + "/positions", pos(4), V2)
        self.drain("seek.before-first-poll.records", base, TEXT, 2)
        self.http("seek.offset", "POST", base + "/positions", pos(2), V2)
        self.drain("seek.offset.records", base, TEXT, 4)
        self.http("seek.beginning", "POST", base + "/positions/beginning", part, V2)
        self.drain("seek.beginning.records", base, TEXT, 6)
        self.http("seek.beginning2", "POST", base + "/positions/beginning", part, V2)
        self.http("seek.end", "POST", base + "/positions/end", part, V2)
        self.drain("seek.end.records", base, TEXT, 0, tries=4)
        self.http("seek.after-end", "POST", f"/topics/{t}", {"records": [{"value": "tail"}]}, TEXT)
        self.drain("seek.after-end.records", base, TEXT, 1)
        self.http("seek.negative", "POST", base + "/positions", pos(-1), V2)
        self.http("seek.other-partition", "POST", base + "/positions", pos(0, 9), V2)
        self.http("seek.other-topic", "POST", base + "/positions", pos(0, 0, "missing-topic"), V2)
        # Out of range: auto.offset.reset=earliest applies.
        self.http("seek.out-of-range", "POST", base + "/positions", pos(1000), V2)
        self.drain("seek.out-of-range.records", base, TEXT, 7)
        self.http("seek.missing-partition-prop", "POST", base + "/positions/beginning", {"partitions": [{"topic": t}]}, V2)
        self.http("seek.empty-body", "POST", base + "/positions", {}, V2)
        self.http("seek.empty-partitions", "POST", base + "/positions/beginning", {"partitions": []}, V2)
        self.http("seek.delete", "DELETE", base)

    def s_subscriptions(self):
        g = f"cu-{self.run}"
        a, b = self.topic("sub-a"), self.topic("sub-b")
        self.create_topic("sub-a", 1)
        self.create_topic("sub-b", 1)
        for t in (a, b):
            self.http(f"sub.seed-{t[-1]}", "POST", f"/topics/{t}", {"records": [{"value": t[-5:]}]}, TEXT)
        base = self.consumer("sub.create", g, "c1", "text")
        self.http("sub.list-empty", "GET", base + "/subscription")
        self.http("sub.pattern", "POST", base + "/subscription", {"topic_pattern": f"cf-{self.run}-sub-.*"}, V2)
        self.drain("sub.pattern.records", base, TEXT, 2)
        r, data = self.raw("GET", base + "/subscription")
        j = json.loads(data)
        self.record("sub.pattern.list", {"status": r.status, "keys": list(j), "topics": sorted(j["topics"]),
                                         "partitions": sorted(json.dumps(x) for x in j["partitions"])})
        self.http("sub.unsubscribe", "DELETE", base + "/subscription")
        self.http("sub.unsubscribe-again", "DELETE", base + "/subscription")
        self.http("sub.list-after-unsubscribe", "GET", base + "/subscription")
        self.http("sub.poll-after-unsubscribe", "GET", base + "/records", headers={"Accept": TEXT})
        self.http("sub.assign-after-unsubscribe", "POST", base + "/assignments", {"partitions": [{"topic": a, "partition": 0}]}, V2)
        self.http("sub.subscribe-after-assign", "POST", base + "/subscription", {"topics": [a]}, V2)
        self.http("sub.list-assigned", "GET", base + "/subscription")
        self.http("sub.assign-empty", "POST", base + "/assignments", {"partitions": []}, V2)
        self.http("sub.list-after-assign-empty", "GET", base + "/subscription")
        self.http("sub.poll-after-assign-empty", "GET", base + "/records?timeout=100", headers={"Accept": TEXT})
        self.http("sub.delete", "DELETE", base)
        base = self.consumer("sub2.create", g + "2", "c1", "text")
        self.http("sub2.empty-topics", "POST", base + "/subscription", {"topics": []}, V2)
        self.http("sub2.poll-after-empty-topics", "GET", base + "/records?timeout=100", headers={"Accept": TEXT})
        self.http("sub2.missing-topic", "POST", base + "/subscription", {"topics": ["missing-topic"]}, V2)
        self.http("sub2.poll-missing-topic", "GET", base + "/records?timeout=300", headers={"Accept": TEXT})
        self.http("sub2.resubscribe", "POST", base + "/subscription", {"topics": [b]}, V2)
        self.drain("sub2.resubscribe.records", base, TEXT, 1)
        self.http("sub2.delete", "DELETE", base)

    def s_edge(self):
        g = f"cx-{self.run}"
        self.create_topic("edge", 1)
        t = self.topic("edge")
        part = {"partitions": [{"topic": t, "partition": 0}]}
        for i in range(4):
            self.http(f"edge.seed-{i}", "POST", f"/topics/{t}", {"records": [{"value": f"v{i * 500 + j}"} for j in range(500)]},
                      TEXT, body_mask=lambda b: f"{b.count('offset')} offsets")
        # Seeking backwards while later records are already prefetched by the client.
        base = self.consumer("edge.prefetch.create", g, "c", "text", **{"enable.auto.commit": False})
        self.http("edge.prefetch.assign", "POST", base + "/assignments", part, V2)
        for _ in range(30):
            r, data = self.raw("GET", base + "/records?timeout=500", headers={"Accept": TEXT})
            if data != b"[]":
                break
        self.record("edge.prefetch.first-batch", {"records": len(json.loads(data))})
        self.http("edge.prefetch.seek", "POST", base + "/positions", {"offsets": [{"topic": t, "partition": 0, "offset": 10}]}, V2)
        for _ in range(30):
            r, data = self.raw("GET", base + "/records?timeout=500", headers={"Accept": TEXT})
            if data != b"[]":
                break
        first = [m["offset"] for m in json.loads(data)]
        self.record("edge.prefetch.after-seek", {"first": first[0], "ordered": first == list(range(10, 10 + len(first)))})
        # Committing without reading to the end commits the position, not what was prefetched.
        self.http("edge.prefetch.commit", "POST", base + "/offsets")
        self.committed("edge.prefetch.commit.side-effect", g)
        # positions/end is resolved by the next poll, so a record produced in between is skipped.
        self.http("edge.end.seek", "POST", base + "/positions/end", part, V2)
        self.http("edge.end.produce", "POST", f"/topics/{t}", {"records": [{"value": "between"}]}, TEXT)
        self.drain("edge.end.poll", base, TEXT, 0, tries=4)
        self.http("edge.prefetch.delete", "DELETE", base)

        # A consumer without records to read still has a position to commit.
        self.create_topic("edge-empty", 2)
        e = self.topic("edge-empty")
        self.http("edge.empty.seed", "POST", f"/topics/{e}/partitions/0", {"records": [{"value": "x"}]}, TEXT)
        base = self.consumer("edge.empty.create", g + "-e", "c", "text", **{"enable.auto.commit": False})
        self.http("edge.empty.subscribe", "POST", base + "/subscription", {"topics": [e]}, V2)
        self.drain("edge.empty.records", base, TEXT, 1)
        self.http("edge.empty.poll", "GET", base + "/records?timeout=500", headers={"Accept": TEXT})
        self.http("edge.empty.commit", "POST", base + "/offsets")
        self.committed("edge.empty.commit.side-effect", g + "-e")
        self.http("edge.empty.delete", "DELETE", base)

        # No committed offset and no reset policy.
        base = self.consumer("edge.none.create", g + "-n", "c", "text", **{"auto.offset.reset": "none"})
        self.http("edge.none.assign", "POST", base + "/assignments", part, V2)
        self.http("edge.none.poll", "GET", base + "/records?timeout=3000", headers={"Accept": TEXT})
        self.http("edge.none.delete", "DELETE", base)

        # Unsubscribing with automatic commit.
        base = self.consumer("edge.unsub.create", g + "-u", "c", "text", **{"enable.auto.commit": True})
        self.http("edge.unsub.subscribe", "POST", base + "/subscription", {"topics": [e]}, V2)
        self.drain("edge.unsub.records", base, TEXT, 1)
        self.http("edge.unsub.unsubscribe", "DELETE", base + "/subscription")
        self.committed("edge.unsub.side-effect", g + "-u")
        self.http("edge.unsub.delete", "DELETE", base)

        # Two members share the partitions, the survivor takes over without reading records twice.
        b1 = self.consumer("edge.group.create-1", g + "-g", "c1", "text", **{"enable.auto.commit": False})
        b2 = self.consumer("edge.group.create-2", g + "-g", "c2", "text", **{"enable.auto.commit": False})
        for i, b in enumerate((b1, b2)):
            self.http(f"edge.group.subscribe-{i + 1}", "POST", b + "/subscription", {"topics": [e]}, V2)
        assigned, deadline = [], time.time() + 40
        while time.time() < deadline:
            assigned = []
            for b in (b1, b2):
                self.raw("GET", b + "/records?timeout=300", headers={"Accept": TEXT})
                j = json.loads(self.raw("GET", b + "/subscription")[1])
                assigned.append(sum(len(v) for x in j["partitions"] for v in x.values()))
            if assigned == [1, 1]:
                break
        self.record("edge.group.assigned", {"partitions per member": assigned})
        self.http("edge.group.delete-1", "DELETE", b1)
        deadline = time.time() + 40
        while time.time() < deadline:
            self.raw("GET", b2 + "/records?timeout=300", headers={"Accept": TEXT})
            j = json.loads(self.raw("GET", b2 + "/subscription")[1])
            left = sum(len(v) for x in j["partitions"] for v in x.values())
            if left == 2:
                break
        self.record("edge.group.after-leave", {"partitions": left})
        self.http("edge.group.delete-2", "DELETE", b2)

        # Unusual values.
        self.create_topic("edge-odd", 1)
        o = self.topic("edge-odd")
        for case, rec in (("float-partition", {"value": "a", "partition": 0.0}), ("timestamp-zero", {"value": "a", "timestamp": 0}),
                          ("timestamp-negative", {"value": "a", "timestamp": -1}), ("empty-value", {"value": ""}),
                          ("empty-key", {"key": "", "value": "k"}), ("value-null", {"value": None}),
                          ("header-null", {"value": "h", "headers": [{"key": "a", "value": None}]}),
                          ("header-empty", {"value": "h", "headers": [{"key": "a", "value": ""}]}),
                          ("headers-duplicate", {"value": "h", "headers": [{"key": "a", "value": "MQ=="}, {"key": "a", "value": "Mg=="}]})):
            self.fresh()
            self.http(f"edge.odd.{case}", "POST", f"/topics/{o}", {"records": [rec]}, TEXT)
        self.dump("edge.odd.side-effect", "edge-odd", 9)
        base = self.consumer("edge.odd.create", g + "-o", "c", "json")
        self.http("edge.odd.assign", "POST", base + "/assignments", {"partitions": [{"topic": o, "partition": 0}]}, V2)
        self.http("edge.odd.seek", "POST", base + "/positions/beginning", {"partitions": [{"topic": o, "partition": 0}]}, V2)
        status = None
        for _ in range(30):
            r, data = self.raw("GET", base + "/records?timeout=500", headers={"Accept": JSON})
            if data != b"[]":
                break
        self.record("edge.odd.json-reader", {"status": r.status, "code": json.loads(data).get("error_code") if r.status != 200 else data.decode()})
        self.http("edge.odd.delete", "DELETE", base)

        # A topic created after the subscription is found by the next metadata refresh of the client.
        self.http("edge.get-missing-topic", "GET", f"/topics/{self.topic('never')}")
        out = self.cli("kafka-topics.sh", "--list")
        self.record("edge.get-missing-topic.side-effect", {"created": self.topic("never") in out})

    def s_forwarded(self):
        g = f"cx-{self.run}"
        def mk(case, name, headers, path=None):
            self.http(case, "POST", path or f"/consumers/{g}", {"name": name}, V2, headers=headers)
            self.raw("DELETE", f"/consumers/{g}/instances/{name}")
        mk("fwd.none", "a", {})
        mk("fwd.x-forwarded", "b", {"X-Forwarded-Host": "gw.example", "X-Forwarded-Proto": "https"})
        mk("fwd.x-forwarded-port", "c", {"X-Forwarded-Host": "gw.example:9000", "X-Forwarded-Proto": "http"})
        mk("fwd.x-host-only", "d", {"X-Forwarded-Host": "gw.example"})
        mk("fwd.forwarded", "e", {"Forwarded": "host=my-gw:443;proto=https"})
        mk("fwd.forwarded-incomplete", "f", {"Forwarded": "host=my-gw:443"})
        mk("fwd.forwarded-wins", "g", {"Forwarded": "host=w:1;proto=http", "X-Forwarded-Host": "l", "X-Forwarded-Proto": "https"})
        mk("fwd.path", "h", {"X-Forwarded-Path": "/my-bridge/consumers/" + g})
        mk("fwd.bad-proto", "i", {"X-Forwarded-Host": "gw", "X-Forwarded-Proto": "mqtt"})
        mk("fwd.trailing-slash", "j", {}, f"/consumers/{g}/")
        mk("fwd.host-no-port", "k", {"Host": "plain.example"})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", choices=list(TARGETS))
    ap.add_argument("--show", action="store_true")
    ap.add_argument("--section", help="run a single s_<section>")
    ap.add_argument("--json", help="write full results to this file")
    a = ap.parse_args()
    run_id = format(int(time.time()), "x")
    allres = {}
    for name in ([a.only] if a.only else list(TARGETS)):
        r = Runner(name, run_id)
        t0 = time.time()
        if a.section:
            getattr(r, "s_" + a.section)()
        else:
            r.scenario()
        print(f"{name}: {len(r.results)} cases in {time.time() - t0:.0f}s", file=sys.stderr)
        allres[name] = r.results
    if a.show:
        for name, res in allres.items():
            for c, v in res.items():
                s = json.dumps(v, ensure_ascii=False)
                print(f"{name} {c}: {s[:420]}")
    if a.json:
        with open(a.json, "w") as f:
            json.dump(allres, f, indent=1, ensure_ascii=False)
    if a.only:
        return 0
    from expected import ACCEPTED
    same = diff = accepted = 0
    for c, j in allres["java"].items():
        rr = allres["rust"].get(c)
        if j == rr:
            same += 1
            if c in ACCEPTED:
                print(f"STALE   {c}: listed as an accepted difference but matches")
        elif c in ACCEPTED:
            accepted += 1
            print(f"ACCEPT  {c}: {ACCEPTED[c]}")
        else:
            diff += 1
            print(f"DIFF    {c}")
            for k in sorted(set(j) | set(rr or {})):
                if rr is None or j.get(k) != rr.get(k):
                    print(f"   {k}\n     java: {str(j.get(k))[:600]}\n     rust: {str((rr or {}).get(k))[:600]}")
    report_slow()
    print(f"\n{same} identical, {accepted} accepted differences, {diff} unexplained differences, of {same + accepted + diff}")
    return 1 if diff else 0


if __name__ == "__main__":
    sys.exit(main())
