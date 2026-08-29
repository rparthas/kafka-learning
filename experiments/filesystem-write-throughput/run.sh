#!/usr/bin/env bash
set -euo pipefail

FILE="${TMPDIR:-/tmp}/kafka-lab-write-test.dat"
SIZE_MB="${SIZE_MB:-256}"
BLOCK_KB="${BLOCK_KB:-64}"

echo "=== Filesystem Write Throughput ==="
echo "File: $FILE"
echo "Size: ${SIZE_MB} MB"
echo "Block: ${BLOCK_KB} KB"
echo "Date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "OS: $(uname -s) $(uname -r)"
echo "Java: $(java -version 2>&1 | head -1)"
echo ""

rm -f "$FILE"

# Use dd for baseline measurement
START=$(python3 -c 'import time; print(time.time())')
dd if=/dev/zero of="$FILE" bs="${BLOCK_KB}k" count=$((SIZE_MB * 1024 / BLOCK_KB)) 2>/dev/null
END=$(python3 -c 'import time; print(time.time())')

ELAPSED=$(python3 -c "print(f'{$END - $START:.3f}')")
THROUGHPUT=$(python3 -c "print(f'{$SIZE_MB / ($END - $START):.2f}')")

echo "Elapsed: ${ELAPSED}s"
echo "Throughput: ${THROUGHPUT} MB/s"

rm -f "$FILE"
