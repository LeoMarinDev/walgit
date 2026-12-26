#!/usr/bin/env bash
# Fetch the pinned TLA+ tools jar atomically and verify its release checksum.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
JAR="$ROOT/target/tla2tools.jar"
VERSION="tla2tools-cc8aa01"
# Upstream replaces its v1.8.0 asset with each build of master, so this pin
# reads an unchanged copy from an immutable release of this fork. The copy is
# the upstream build of cc8aa015febd8504d74f19b475da489848af9de9 (2026-12-24).
# A mismatch fails closed. To move the pin, inspect MANIFEST.MF, the upstream
# commit history and the asset digest, run the matrix, and publish a new
# release. Never accept an unverified replacement automatically.
SHA256="9b36e67cd0e1200c7c9cb7cb33ee3b23ace9df55d15e90a9a939f04a5a771ea1"
URL="https://github.com/LeoMarinDev/walgit/releases/download/$VERSION/tla2tools.jar"

command -v java >/dev/null || { echo "TLA+: Java 11+ is required" >&2; exit 2; }
if command -v sha256sum >/dev/null; then
  SHA_CHECK=(sha256sum -c -)
elif command -v shasum >/dev/null; then
  SHA_CHECK=(shasum -a 256 -c -)
else
  echo "TLA+: sha256sum or shasum is required" >&2
  exit 2
fi

check_sha256() {
  printf '%s  %s\n' "$SHA256" "$1" | "${SHA_CHECK[@]}" >/dev/null 2>&1
}

valid_jar() {
  [[ -f "$JAR" ]] && check_sha256 "$JAR"
}

valid_jar && exit 0
mkdir -p "$(dirname "$JAR")"

# Sibling worktrees usually hold a pin-matching jar already; copying one is
# faster than the download and works without a network. Still pin-verified:
# a sibling can seed bytes, never trust.
for sibling in "$ROOT"/../*/target/tla2tools.jar; do
  [[ -f "$sibling" && "$sibling" != "$JAR" ]] || continue
  if check_sha256 "$sibling"; then
    echo "TLA+: seeding $VERSION from $(cd "$(dirname "$sibling")/.." && pwd)"
    tmp="$(mktemp "${JAR}.tmp.XXXXXX")"
    cp "$sibling" "$tmp" && mv "$tmp" "$JAR"
    valid_jar && exit 0
  fi
done

command -v curl >/dev/null || { echo "TLA+: curl is required to fetch $VERSION" >&2; exit 2; }
tmp="$(mktemp "${JAR}.tmp.XXXXXX")"
trap 'rm -f "$tmp"' EXIT

echo "TLA+: downloading $VERSION to $JAR"
curl -fsSL -o "$tmp" "$URL"
if ! check_sha256 "$tmp"; then
  echo "TLA+: checksum mismatch for $VERSION; the file is not the pinned" >&2
  echo "TLA+: build. See the provenance recipe in $0" >&2
  exit 1
fi
mv "$tmp" "$JAR"
trap - EXIT
