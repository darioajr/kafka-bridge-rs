#!/usr/bin/env bash
# Collects the license texts of everything linked into the binary.
#   image/licenses.sh <output directory>
set -euo pipefail
out="${1:?output directory}"
sources=("${CARGO_HOME:-$HOME/.cargo}"/registry/src/*/)
mkdir -p "$out"
cargo tree --locked --edges normal,build --prefix none --no-dedupe --format '{p}|{l}|{r}' \
  | grep -v '^kafka-bridge-rs ' | sed 's/ (proc-macro)//' | sort -u > "$out/INDEX"
while IFS='|' read -r package license _; do
  directory="${sources[0]}${package/ v/-}"
  [ -d "$directory" ] || { echo "no sources of $package" >&2; exit 1; }
  # Bundled C libraries (librdkafka, zstd, AWS-LC) have theirs in subdirectories.
  (cd "$directory" && find . -maxdepth 3 -type f \
    \( -iname 'LICENSE*' -o -iname 'LICENCE*' -o -iname 'COPYING*' -o -iname 'COPYRIGHT*' -o -iname 'NOTICE*' \) \
    -exec install -D -m 644 {} "$out/${package/ v/-}/{}" \;)
  [ -d "$out/${package/ v/-}" ] || echo "$package has no license file, its license is $license" >&2
done < "$out/INDEX"
