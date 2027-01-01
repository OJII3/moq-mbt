#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
source scripts/lib/moon-packages.sh

usage() {
  echo "usage: $0 <js|wasm-gc|native>" >&2
}

if [[ $# -ne 1 ]]; then
  usage
  exit 2
fi

case "$1" in
  js|wasm-gc|native) ;;
  *)
    echo "unknown target: $1" >&2
    usage
    exit 2
    ;;
esac

list_packages_for_target "$1"
