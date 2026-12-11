#!/usr/bin/env python3
"""Start-up time, idle memory and image size. Writes bench/results/footprint.json."""
import json, statistics, subprocess, time, urllib.request

from run import ROOT, VARIANTS, cgroup, sh, start

IMAGES = {"java": "quay.io/strimzi/kafka-bridge:1.3.0", "rust": "localhost/kafka-bridge-rs:latest"}


def ready_after(container, port):
    sh("podman", "stop", "-t", "15", container)
    t0 = time.time()
    sh("podman", "start", container)
    while True:
        try:
            urllib.request.urlopen(f"http://localhost:{port}/ready", timeout=1).read()
            return time.time() - t0
        except OSError:
            time.sleep(0.01)


def main():
    out = {}
    for variant in VARIANTS:
        impl = start(variant)
        container, port = f"kbrs-bridge-{impl}", 18081 if impl == "java" else 28081
        times = [ready_after(container, port) for _ in range(7)]
        time.sleep(30)
        memory = cgroup(container)
        a = cgroup(container); time.sleep(20); b = cgroup(container)
        image = json.loads(sh("podman", "image", "inspect", IMAGES[impl]))[0]
        out[variant] = {"ready_s": statistics.median(times), "ready_all_s": times, "idle_anon_mb": memory["anon"] / 1e6,
                        "idle_cpu_cores": (b["cpu"] - a["cpu"]) / (b["time"] - a["time"]),
                        "image_mb": image["Size"] / 1e6, "arch": image["Architecture"]}
        # What a node downloads: compressed layers.
        archive = ROOT / "bench/results/raw/image.tar.gz"
        subprocess.run(f"podman save {IMAGES[impl]} | gzip -6 > {archive}", shell=True, check=True)
        out[variant]["image_compressed_mb"] = archive.stat().st_size / 1e6
        archive.unlink()
        print(variant, out[variant], flush=True)
    (ROOT / "bench/results/footprint.json").write_text(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
