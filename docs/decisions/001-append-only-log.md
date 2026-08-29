# Stage 1 — Append-Only Log

## Record Format

```
┌──────────┬─────────┬──────────┐
│ length   │ payload │ crc32    │
│ 4 bytes  │ N bytes │ 4 bytes  │
└──────────┴─────────┴──────────┘
```

## Recovery

On restart, the log scans from byte 0:

1. Read length header — if incomplete, truncate
2. Read payload + checksum — if incomplete, truncate
3. Verify CRC32 — if corrupt, truncate before this record
4. Advance logical offset

## Why Append-Only?

- Sequential writes maximize disk throughput
- No in-place updates → simpler concurrency
- Crash recovery = scan + truncate tail

## Kafka Comparison

| This lab | Apache Kafka |
|----------|--------------|
| `AppendOnlyLog` | `LocalLog` / `LogSegment.log` |
| CRC32 per record | Magic + attributes + batch CRC |
| Single file | Segmented files per partition |
