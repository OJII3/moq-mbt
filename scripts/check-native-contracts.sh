#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

python3 scripts/generate-native-contracts.py --check
echo "native contracts are up to date"
