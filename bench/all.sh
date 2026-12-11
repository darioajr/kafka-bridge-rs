#!/usr/bin/env bash
# The complete comparison (more than three hours). Leave the machine alone meanwhile.
set -euo pipefail
cd "$(dirname "$0")/.."
python3 bench/footprint.py
python3 bench/run.py --repeat 3 --warmup 15 --measure 30 --out load.json
# Without batching delay: the 5 ms linger that both clients use by default hides most of the bridge's own latency.
python3 bench/run.py --repeat 3 --warmup 15 --measure 30 --variants java,rust,rust-per-connection \
  --cases produce-500,produce-2000 --props "kafka.producer.linger.ms=0" --out load-linger0.json
