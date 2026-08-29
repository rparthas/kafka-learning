# Kafka Internals Lab

A simplified Kafka-like distributed event streaming system built from scratch to understand Kafka internals through implementation.

This repository implements the [master plan](plan.md) stage by stage.

## Quick Start

```bash
# Build and test
./gradlew build

# Run an experiment
chmod +x experiment.sh experiments/*/setup.sh experiments/*/run.sh
./experiment.sh append-only-log-basic

# Start real Kafka for later protocol investigation (Stage 50+)
docker compose up -d
```

## Project Structure

| Module | Purpose | Status |
|--------|---------|--------|
| `common` | Config, structured logging, metrics | Stage 0 |
| `storage` | Append-only log, segments, indexes | Stages 1–4 |
| `protocol` | Wire protocol | Stage 8 (stub) |
| `broker` | Network + request handling | Stage 9 (stub) |
| `client` | Producer/consumer client | Stages 10–14 (stub) |
| `replication` | Replica fetcher, ISR | Stages 17–19 (stub) |
| `coordinator` | Group/txn coordination | Stages 24+ (stub) |
| `transaction` | Transaction state log | Stages 29+ (stub) |
| `consumer-group` | Consumer group protocol | Stage 24 (stub) |
| `tests` | Integration tests | Stage 0 |
| `failures` | Failure-injection tests | Stage 0 |
| `benchmarks` | JMH benchmarks | Stage 0 |
| `experiments` | Baseline measurements | Stage 0 |

## Implemented (v0.1)

### Stage 0 — Laboratory
- Gradle multi-module build (Java 21)
- JUnit 5 test framework
- Structured logging (SLF4J + Logback)
- Prometheus-style metrics registry
- Configuration loader
- Experiment runner (`./experiment.sh`)
- Docker Compose Kafka environment
- Baseline experiments: filesystem write, fsync latency

### Stage 1 — Append-Only Log
- `AppendOnlyLog`: append, read, size, close, recover
- Record format: `[length][payload][crc32]`
- Logical offsets + physical positions
- Crash recovery with partial-record truncation

### Stage 2 — Log Segments
- `LogSegment` + `PartitionLog`
- Segment rolling, active/closed segments, deletion
- Naming: `00000000000000000000.log`

### Stage 3 — Offset Index
- Sparse `OffsetIndex` with binary-search floor lookup

### Stage 4 — Time Index
- `TimeIndex` with `findOffsetByTimestamp`

## Learning Loop

For each subsystem, follow the loop in `plan.md`:

Question → Hypothesis → Design → Implement → Test → Break → Measure → Compare with Kafka → Document

## Version Tags (planned)

```
v0.1-log  v0.2-segments  v0.3-index  v0.4-protocol  ...
```

## Next Steps

1. **Stage 5** — Checksums and corruption detection experiments
2. **Stage 6** — Record batches
3. **Stage 8** — TCP protocol framing
4. **Stage 9** — Broker network architecture

Read `plan.md` for the full roadmap.
