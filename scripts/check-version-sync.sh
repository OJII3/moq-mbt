#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

module_version=$(sed -n 's/^version = "\([^"]*\)"$/\1/p' moon.mod | head -n 1)
implementation_version=$(sed -n 's/^pub let implementation_version : String = "\([^"]*\)"$/\1/p' src/protocol/version.mbt | head -n 1)

if [[ -z "$module_version" ]]; then
  echo "could not read version from moon.mod" >&2
  exit 1
fi
if [[ -z "$implementation_version" ]]; then
  echo "could not read implementation_version from src/protocol/version.mbt" >&2
  exit 1
fi
if [[ "$module_version" != "$implementation_version" ]]; then
  echo "version mismatch: moon.mod=$module_version src/protocol/version.mbt=$implementation_version" >&2
  exit 1
fi

# The scans below cover every source kind under src/: MoonBit sources and
# proofs, C native stubs, and JavaScript/TypeScript FFI. Generated interfaces
# (*.mbti) and moon.pkg build configuration are not scanned because they carry
# module import paths, not product names; Markdown under src/ is prose.
#
# Out of scope by design:
# - docs/ (including README.md and CHANGELOG.md) explains product names and
#   ALPN identifiers in prose.
# - scripts/ holds standalone bash/Node interop tooling outside the MoonBit
#   module; it cannot import protocol constants and is exercised by its own
#   checks.
#
# src/protocol/version.mbt is the single source of truth for the version,
# product names, and ALPN table, so it is excluded from every scan below.
source_includes=(
  --include='*.mbt'
  --include='*.mbtp'
  --include='*.c'
  --include='*.h'
  --include='*.js'
  --include='*.cjs'
  --include='*.mjs'
  --include='*.ts'
)

version_matches=$(grep -RInE "${source_includes[@]}" \
  '"moq-mbt[^"]*/[0-9]+\.[0-9]+\.[0-9]+"' src \
  | grep -v '^src/protocol/version.mbt:' || true)
if [[ -n "$version_matches" ]]; then
  echo "$version_matches" >&2
  echo "hardcoded implementation name/version found; use protocol implementation_name/implementation_version and the product name constants" >&2
  exit 1
fi

# Match a quoted product-name literal (for example "moq-mbt",
# "moq-mbt-relay", or b"moq-mbt\x00"). A quote directly before moq-mbt
# avoids module import paths such as "OJII3/moq-mbt/protocol" and prose
# inside other strings. version_test.mbt pins the literal product names and is
# the only source allowed to spell them out.
product_matches=$(grep -RInE "${source_includes[@]}" \
  "[\"']moq-mbt(-relay|-example)?" src \
  | grep -v '^src/protocol/version.mbt:' \
  | grep -v '^src/protocol/version_test.mbt:' || true)
if [[ -n "$product_matches" ]]; then
  echo "$product_matches" >&2
  echo "hardcoded product name found; use protocol native_probe_product_name, relay_product_name, or native_example_product_name" >&2
  exit 1
fi

# Tests may spell out the wire ALPN to exercise negotiation, so the ALPN scan
# keeps excluding *_test.mbt and *_wbtest.mbt.
alpn_matches=$(grep -RInE "${source_includes[@]}" \
  --exclude='*_test.mbt' --exclude='*_wbtest.mbt' \
  '"moqt-22"' src \
  | grep -v '^src/protocol/version.mbt:' || true)
if [[ -n "$alpn_matches" ]]; then
  echo "$alpn_matches" >&2
  echo "hardcoded ALPN found; use protocol alpn_for/alpn_bytes_for" >&2
  exit 1
fi

echo "version sync OK: $module_version"
