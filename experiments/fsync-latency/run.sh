#!/usr/bin/env bash
set -euo pipefail

FILE="${TMPDIR:-/tmp}/kafka-lab-fsync-test.dat"
ITERATIONS="${ITERATIONS:-100}"

echo "=== fsync Latency ==="
echo "Iterations: $ITERATIONS"
echo ""

python3 << 'PY'
import os, time, statistics

path = os.environ.get("FILE", "/tmp/kafka-lab-fsync-test.dat")
iterations = int(os.environ.get("ITERATIONS", "100"))
latencies = []

with open(path, "wb") as f:
    for _ in range(iterations):
        f.write(b"x" * 4096)
        start = time.perf_counter()
        os.fsync(f.fileno())
        latencies.append((time.perf_counter() - start) * 1e6)

os.remove(path)

latencies.sort()
print(f"p50:  {statistics.median(latencies):.1f} µs")
print(f"p99:  {latencies[int(len(latencies)*0.99)]:.1f} µs")
print(f"max:  {max(latencies):.1f} µs")
PY
