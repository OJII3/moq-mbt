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

if matches=$(grep -RInE --include='*.mbt' \
  '"moq-mbt[^"]*/[0-9]+\.[0-9]+\.[0-9]+"' src); then
  echo "$matches" >&2
  echo "hardcoded implementation name/version found; use protocol implementation_name/implementation_version" >&2
  exit 1
fi

if matches=$(grep -RInE --include='*.mbt' --exclude='*_test.mbt' --exclude='*_wbtest.mbt' \
  '"moqt-22"' src | grep -v '^src/protocol/version.mbt:' || true); then
  if [[ -n "$matches" ]]; then
    echo "$matches" >&2
    echo "hardcoded ALPN found; use protocol alpn_for/alpn_bytes_for" >&2
    exit 1
  fi
fi

echo "version sync OK: $module_version"
