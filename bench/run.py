#!/usr/bin/env python3
"""Compares the Java and the Rust bridge under the same load.

One stack runs at a time: broker, bridge and load generator share the machine but not the CPUs (cpusets), and the
load generator talks to the bridge over the container network. CPU and memory are read from the bridge's cgroup in
the same window in which k6 measures latency.

  bench/run.py [--variants java,rust,...] [--cases produce-500,...] [--repeat 3] [--warmup 20] [--measure 40]
"""
import argparse, json, pathlib, re, statistics, subprocess, sys, threading, time

ROOT = pathlib.Path(__file__).resolve().parent.parent
RAW = ROOT / "bench/results/raw"
CPUS = {"bridge": "0-1", "kafka": "2-3", "k6": "4-5"}
MEMORY = "1g"
PROPS = """bridge.id=bench
kafka.bootstrap.servers=kafka:9092
kafka.producer.acks=1
kafka.consumer.auto.offset.reset=earliest
kafka.consumer.max.poll.records=100
http.host=0.0.0.0
http.port=8080
http.management.port=8081
"""
VARIANTS = {
    # name: (implementation, extra properties, environment)
    "java": ("java", "", ""),
    "java-g1": ("java", "", "JAVA_OPTS=-XX:+UseG1GC@-XX:MaxRAMPercentage=50"),
    "rust": ("rust", "", ""),
    "rust-per-connection": ("rust", "bridge.producer.mode=per-connection\n", ""),
}
CASES = {
    "produce-500": dict(SCENARIO="produce", RATE=500, VUS=50),
    "produce-2000": dict(SCENARIO="produce", RATE=2000, VUS=50),
    "produce-batch-200": dict(SCENARIO="produce", RATE=200, VUS=50, RECORDS=50),
    "produce-max": dict(SCENARIO="produce", RATE=0, VUS=200),
    "consume-paced": dict(SCENARIO="consume", RATE=10, VUS=10),
    "consume-max": dict(SCENARIO="consume", RATE=0, VUS=10),
}
SEED_RECORDS = 400_000


def sh(*args, check=True, **kw):
    p = subprocess.run([str(a) for a in args], capture_output=True, text=True, **kw)
    if check and p.returncode:
        raise RuntimeError(f"{args}: {p.stdout}{p.stderr}")
    return p.stdout


def cgroup(container):
    """CPU seconds used so far and current memory in bytes: anonymous, and all including page cache."""
    out = sh("podman", "exec", container, "cat", "/sys/fs/cgroup/cpu.stat", "/sys/fs/cgroup/memory.stat",
             "/sys/fs/cgroup/memory.current")
    stat = dict(l.split() for l in out.splitlines() if " " in l)
    return {"time": time.time(), "cpu": int(stat["usage_usec"]) / 1e6, "anon": int(stat["anon"]),
            "throttled": int(stat.get("throttled_usec", 0)) / 1e6, "total": int(out.split()[-1])}


def host_speed():
    """Milliseconds for a fixed loop on a bridge CPU and on a load generator CPU. The virtual CPUs have no fixed
    place on the host, so this shows whether the machine was equally fast for every run."""
    loop = "s=$(date +%s%N); i=0; while [ $i -lt 500000 ]; do i=$((i+1)); done; echo $(( ($(date +%s%N)-s)/1000000 ))"
    return [int(sh("podman", "run", "--rm", "--cpuset-cpus", CPUS[who][0], "--entrypoint", "sh",
                   "docker.io/apache/kafka:4.1.0", "-c", loop)) for who in ("bridge", "k6")]


def start(variant, extra_props=""):
    impl, props, env = VARIANTS[variant]
    RAW.mkdir(parents=True, exist_ok=True)
    path = RAW / "bridge.properties"
    path.write_text(PROPS + props + extra_props)
    envs = {"BRIDGE_CPUSET": CPUS["bridge"], "BRIDGE_CPUS": "2", "BRIDGE_MEM": MEMORY, "KAFKA_CPUSET": CPUS["kafka"],
            "BRIDGE_ENV": env, "PATH": "/usr/bin:/bin:/usr/local/bin:/opt/homebrew/bin:/opt/podman/bin",
            "HOME": str(pathlib.Path.home())}
    for i in ("java", "rust"):
        sh(ROOT / "lab/stack.sh", "down", i, env=envs)
    sh(ROOT / "lab/stack.sh", "up", impl, path, env=envs)
    kafka = f"kbrs-kafka-{impl}"
    for topic in ("bench", "seeded"):
        sh("podman", "exec", kafka, "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--create",
           "--topic", topic, "--partitions", "10", "--config", "retention.bytes=100000000", "--config", "segment.bytes=20000000")
    value = {"id": 1, "active": True, "amount": 12.5, "note": ("abcdefghijklmnopqrstuvwxyz0123456789 " * 30)[:974]}
    sh("podman", "exec", "-i", kafka, "sh", "-c", "cat > /tmp/value.json", input=json.dumps(value) + "\n")
    sh("podman", "exec", kafka, "/opt/kafka/bin/kafka-producer-perf-test.sh", "--topic", "seeded", "--num-records", SEED_RECORDS,
       "--payload-file", "/tmp/value.json", "--throughput", "-1",
       "--producer-props", "bootstrap.servers=localhost:9092", "batch.size=16384", "partitioner.adaptive.partitioning.enable=false")
    offsets = sh("podman", "exec", kafka, "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "localhost:9092", "--topic", "seeded")
    assert min(int(l.rsplit(":", 1)[1]) for l in offsets.split()) > 20_000, f"uneven seed data: {offsets}"
    return impl


def load(impl, case, warmup, measure, run):
    """Runs k6 and samples the containers at both ends of the measured window."""
    bridge, kafka = f"kbrs-bridge-{impl}", f"kbrs-kafka-{impl}"
    env = {**CASES[case], "WARMUP": warmup, "MEASURE": measure, "RUN": run, "URL": f"http://{bridge}:8080",
           "TOPIC": "seeded" if CASES[case]["SCENARIO"] == "consume" else "bench"}
    p = subprocess.Popen(["podman", "run", "--rm", "--name", "kbrs-k6", "--network", f"kbrs-{impl}", "--cpuset-cpus", CPUS["k6"],
                          "-v", f"{ROOT}/bench:/bench:ro", *[x for k, v in env.items() for x in ("-e", f"{k}={v}")],
                          "docker.io/grafana/k6:latest", "run", "--quiet", "/bench/load.js"],
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    samples, peak, log = {}, {"anon": 0, "total": 0}, []

    def sample(started):
        time.sleep(max(0, started + warmup - time.time()))
        samples["start"] = {c: cgroup(c) for c in (bridge, kafka, "kbrs-k6")}
        end = started + warmup + measure
        while time.time() < end - 1:
            now = cgroup(bridge)
            for k in peak:
                peak[k] = max(peak[k], now[k])
            time.sleep(1)
        time.sleep(max(0, end - time.time()))
        samples["end"] = {c: cgroup(c) for c in (bridge, kafka, "kbrs-k6")}

    sampler = result = None
    for line in p.stdout:
        log.append(line)
        if "LOAD_STARTED" in line and not sampler:
            sampler = threading.Thread(target=sample, args=(time.time(),))
            sampler.start()
        if line.startswith("RESULT "):
            result = json.loads(line[7:])
    p.wait()
    if sampler:
        sampler.join()
    if not result or "end" not in samples:
        raise RuntimeError("k6 failed:\n" + "".join(log[-20:]))
    used = {}
    for c, name in ((bridge, "bridge"), (kafka, "kafka"), ("kbrs-k6", "k6")):
        a, b = samples["start"][c], samples["end"][c]
        used[name] = (b["cpu"] - a["cpu"]) / (b["time"] - a["time"])
    rate = result["requests"] / result["window_s"]
    return {**result, "rps": rate, "cpu_cores": used, "cpu_us_per_request": used["bridge"] / rate * 1e6 if rate else None,
            "mb_per_s": result["bytes"] / result["window_s"] / 1e6, "memory_peak": peak,
            "throttled_s": samples["end"][bridge]["throttled"] - samples["start"][bridge]["throttled"]}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--variants", default=",".join(VARIANTS))
    ap.add_argument("--cases", default=",".join(CASES))
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--warmup", type=int, default=20)
    ap.add_argument("--measure", type=int, default=40)
    ap.add_argument("--rest", type=int, default=60, help="idle seconds before each case; after minutes of load the host gets slower")
    ap.add_argument("--props", default="", help="extra bridge properties, ';' separated")
    ap.add_argument("--out", default="load.json")
    a = ap.parse_args()
    variants, cases = a.variants.split(","), a.cases.split(",")
    results = []
    for n in range(a.repeat):
        # Alternate the order so that slow drift of the machine does not favour one side.
        for variant in variants if n % 2 == 0 else variants[::-1]:
            impl = start(variant, a.props.replace(";", "\n"))
            load(impl, "produce-max", 0, 30, f"w{n}")  # lets the JIT compile the hot paths
            load(impl, "consume-max", 0, 15, f"v{n}")
            for case in cases:
                time.sleep(a.rest)
                r = {"variant": variant, "case": case, "run": n, "host_ms": host_speed(), **load(impl, case, a.warmup, a.measure, f"{case}-{n}")}
                results.append(r)
                (ROOT / "bench/results" / a.out).write_text(json.dumps(results, indent=1))
                l = r["latency_ms"] or {}
                print(f"{n} {variant:20} {case:18} {r['rps']:8.0f} req/s  cpu {r['cpu_cores']['bridge']:.2f} (kafka "
                      f"{r['cpu_cores']['kafka']:.2f}, k6 {r['cpu_cores']['k6']:.2f})  {r['cpu_us_per_request']:7.0f} us/req  "
                      f"p50 {l.get('med', 0):6.2f} p95 {l.get('p(95)', 0):6.2f} p99 {l.get('p(99)', 0):6.2f} ms  "
                      f"mem {r['memory_peak']['anon'] / 1e6:5.0f} MB  failed {r['failed']} dropped {r['dropped']}  "
                      f"host {r['host_ms']}", flush=True)
    for i in ("java", "rust"):
        sh(ROOT / "lab/stack.sh", "down", i)


if __name__ == "__main__":
    main()
