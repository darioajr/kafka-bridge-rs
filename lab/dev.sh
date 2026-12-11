#!/usr/bin/env bash
# Runs a command (default: a shell) in the toolchain image with the sources mounted and build caches kept in volumes.
#   lab/dev.sh cargo test
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
podman image exists localhost/kbrs-toolchain || podman build -q --target toolchain -t localhost/kbrs-toolchain -f "$ROOT/Containerfile" "$ROOT"
tty=(); [ -t 0 ] && tty=(-it)
exec podman run --rm ${tty[@]+"${tty[@]}"} -v "$ROOT:/src" -v kbrs-cargo:/root/.cargo -v kbrs-target:/src/target -w /src localhost/kbrs-toolchain "${@:-bash}"
