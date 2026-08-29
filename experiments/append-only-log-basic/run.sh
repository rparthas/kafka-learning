#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"

./gradlew :storage:test --tests "com.kafkainternalslab.storage.AppendOnlyLogTest" -q

echo ""
echo "=== Append-Only Log Experiment ==="
echo "Appended A, B, C and read back offsets 0, 1, 2"
