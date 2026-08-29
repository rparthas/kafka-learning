# Kafka Internals — Implementation-First Master Plan

## 0. Mission

Build a simplified Kafka-like distributed event streaming system from scratch while simultaneously reverse-engineering the corresponding mechanisms in Apache Kafka.

The objective is NOT to learn Kafka APIs.

The objective is to understand:

- why Kafka's architecture looks the way it does
- how Kafka actually stores records
- how the broker handles network requests
- how replication works
- how Kafka determines committed data
- how leader election and fencing work
- how consumer groups coordinate
- how transactions work internally
- how exactly-once semantics are implemented
- how Kafka recovers from failures
- how Kafka achieves high throughput
- how Kafka's design maps to distributed-systems principles

At the end, I should be able to:

1. Explain Kafka internals without relying on surface-level terminology.
2. Navigate the Kafka source code intelligently.
3. Predict Kafka behavior under failures.
4. Explain the trade-offs behind Kafka's architecture.
5. Reproduce important Kafka mechanisms in a smaller system.
6. Debug real Kafka production problems from first principles.

---

# 1. Learning Philosophy

Follow this loop for every subsystem:

    Question
       ↓
    Hypothesis
       ↓
    Design
       ↓
    Implement
       ↓
    Test
       ↓
    Break it deliberately
       ↓
    Measure
       ↓
    Inspect Kafka source
       ↓
    Compare
       ↓
    Explain the difference
       ↓
    Document

Do NOT teach me a feature first and then ask me to implement it.

Instead, make me implement the mechanism first whenever practical.

Do NOT give me large blocks of implementation without making me reason about the design.

Do NOT allow me to blindly copy Kafka source code.

The goal is understanding, not source-code reproduction.

---

# 2. Agent Behavior

The coding agent must behave as:

- distributed-systems mentor
- implementation partner
- code reviewer
- failure-injection engineer
- performance engineer
- Kafka source-code guide

The agent must NOT behave as:

- a code vending machine
- a tutorial that explains everything before I think
- an agent that implements entire milestones autonomously

## Before implementation

Ask me to explain:

- what I think should happen
- what state is required
- what can fail
- what consistency guarantees are required
- what the simplest design would be

If my design is wrong, do not immediately give me the answer.

Give me clues and counterexamples first.

## During implementation

Prefer small increments.

Every implementation should have:

- unit tests
- integration tests where applicable
- failure tests
- observability
- metrics
- logging
- documentation

## After implementation

Ask me questions such as:

- Why does this work?
- What assumptions does it make?
- What happens if the process crashes here?
- What happens if the network fails here?
- What state survives restart?
- What state is ephemeral?
- What is the consistency boundary?
- Where is backpressure applied?
- What happens with concurrent requests?
- What happens if two nodes disagree?
- Why does Kafka do it differently?

---

# 3. Technology Stack

Use:

- Java 21+
- Gradle
- JUnit 5
- JMH
- Docker
- Testcontainers
- Apache Kafka
- Kafka source code
- Linux
- tcpdump / Wireshark
- Java Flight Recorder
- async-profiler
- Prometheus-style metrics where useful

Use Java because Kafka itself is primarily implemented in Java/Scala and because the goal includes understanding:

- NIO
- FileChannel
- ByteBuffer
- memory mapping
- concurrency
- thread pools
- networking
- serialization
- JVM behavior
- GC
- filesystem interactions

Avoid external storage systems unless explicitly required for comparison.

Do not use:

- databases for the log
- RocksDB for the core log
- existing messaging libraries
- existing distributed-consensus libraries

The point is to implement the mechanisms ourselves.

---

# 4. Repository Structure

Create:

    kafka-internals-lab/
    │
    ├── README.md
    │
    ├── docs/
    │   ├── architecture/
    │   ├── experiments/
    │   ├── kafka-source/
    │   ├── distributed-systems/
    │   └── decisions/
    │
    ├── broker/
    ├── client/
    ├── protocol/
    ├── storage/
    ├── replication/
    ├── coordinator/
    ├── transaction/
    ├── consumer-group/
    ├── common/
    │
    ├── tests/
    ├── failures/
    ├── benchmarks/
    └── experiments/

Create Git tags:

    v0.1-log
    v0.2-segments
    v0.3-index
    v0.4-protocol
    v0.5-producer
    v0.6-consumer
    v0.7-replication
    v0.8-election
    v0.9-consumer-groups
    v1.0-transactions
    v1.1-eos
    v1.2-compaction
    v1.3-performance
    v1.4-kafka-source
    v2.0-final

---

# 5. Stage 0 — Build the Laboratory

## Objective

Create the environment for experimentation.

## Implement

Create:

- build system
- test framework
- structured logging
- metrics
- configuration
- experiment runner
- Docker environment
- Kafka test environment

Create:

    ./experiment.sh <experiment-name>

Every experiment must have:

    README.md
    setup.sh
    run.sh
    expected.md
    observations.md

## First experiments

Measure:

- local filesystem write throughput
- sequential read throughput
- random read throughput
- fsync latency
- network throughput
- TCP round-trip latency

Document:

- hardware
- OS
- filesystem
- JVM
- Java version

This establishes a baseline.

---

# 6. Stage 1 — Append-Only Log

## Objective

Understand Kafka's fundamental storage abstraction.

Build:

    AppendOnlyLog

API:

    append(record)
    read(offset)
    size()
    close()
    recover()

Initially use a single file.

Record format:

    length
    payload
    checksum

Maintain:

    logical offset
    physical byte position

## Experiments

### Experiment 1

Append:

    A
    B
    C

Read:

    offset 0
    offset 1
    offset 2

### Experiment 2

Kill the process during append.

Restart.

Determine:

- what survives
- what is corrupted
- how to recover

### Experiment 3

Create partial records.

Example:

    valid record
    valid record
    partial record

Implement truncation during recovery.

## Questions

Answer:

- Why append-only?
- Why sequential I/O?
- Why logical offsets?
- Why not store offsets inside every lookup structure?
- What does durability actually mean?
- What does fsync guarantee?
- What can the OS page cache do?

---

# 7. Stage 2 — Log Segments

## Objective

Understand why Kafka splits logs into segments.

Implement:

    Segment
    Log

Example:

    partition-0/
        00000000000000000000.log
        00000000000000100000.log
        00000000000000200000.log

Implement:

- segment rolling
- active segment
- closed segments
- segment lookup
- segment deletion

## Experiments

Vary:

    segment.bytes

Measure:

- startup time
- recovery time
- lookup time
- disk usage

## Questions

Why not use one giant file?

Why not create one file per record?

What is the optimal segment size?

What operations become easier because of segmentation?

---

# 8. Stage 3 — Offset Index

## Objective

Understand Kafka's sparse indexing strategy.

Implement:

    OffsetIndex

Do NOT index every record.

Example:

    offset 0      → position 0
    offset 1000   → position 137000
    offset 2000   → position 291000

Lookup:

    requested offset
        ↓
    binary search
        ↓
    nearest lower indexed offset
        ↓
    sequential scan

## Experiments

Compare:

1. dense index
2. sparse index

Measure:

- memory
- lookup latency
- startup time
- index size

Vary index density.

Plot:

    memory usage vs lookup latency

## Questions

Why is approximate indexing acceptable?

Why is sequential scanning after the index efficient?

Why is this especially appropriate for append-only logs?

---

# 9. Stage 4 — Time Index

Implement:

    timestamp → approximate offset

Support:

    findOffsetByTimestamp(timestamp)

Experiment with:

- sparse timestamps
- out-of-order timestamps
- segment boundaries

Understand the relationship:

    timestamp
       ↓
    time index
       ↓
    offset index
       ↓
    log scan

---

# 10. Stage 5 — Checksums and Corruption

Implement checksums for records/batches.

Create corruption experiments:

- flipped bit
- truncated record
- corrupted length
- corrupted checksum

Broker must detect corruption.

Determine recovery behavior.

Document:

- what can be recovered
- what must be discarded
- why checksums exist
- why corruption detection is different from durability

---

# 11. Stage 6 — Record Batches

Move from individual records to batches.

Implement:

    RecordBatch

Fields should include concepts corresponding to Kafka:

- base offset
- batch length
- attributes
- timestamps
- producer ID
- producer epoch
- sequence information
- records

Do not blindly copy Kafka's format initially.

First design your own.

Then compare with Kafka.

## Questions

Why batch records?

Why does batching improve:

- network efficiency
- compression
- disk throughput
- CPU efficiency

---

# 12. Stage 7 — Compression

Implement:

- none
- gzip
- lz4
- zstd

Measure:

    compression ratio
    CPU
    producer latency
    broker CPU
    network bandwidth
    consumer latency

Test:

- small batches
- large batches
- compressible data
- random data

Document the trade-off.

---

# 13. Stage 8 — TCP Protocol

## Objective

Stop using direct method calls.

Create a real broker process.

Architecture:

    Client
       |
      TCP
       |
    Broker

Define binary protocol messages:

    ProduceRequest
    ProduceResponse
    FetchRequest
    FetchResponse
    MetadataRequest
    MetadataResponse

Implement:

- request header
- request body
- response header
- correlation ID
- serialization
- deserialization
- protocol version

## Experiment

Send malformed requests.

Test:

- incomplete request
- invalid length
- unknown API
- unknown version
- oversized request

Broker must not crash.

---

# 14. Stage 9 — Broker Network Architecture

Implement:

    Acceptor
       ↓
    Network processors
       ↓
    Request queue
       ↓
    Request handlers
       ↓
    Response queue
       ↓
    Network processors

Experiment with:

    1 network processor
    2
    4
    8

Measure:

- throughput
- latency
- CPU
- queue depth

Understand:

- network threads
- request processing
- backpressure
- queues
- concurrency

Then compare this architecture with Kafka.

---

# 15. Stage 10 — Producer

Build:

    Producer
       ↓
    RecordAccumulator
       ↓
    Batch
       ↓
    NetworkSender
       ↓
    Broker

Implement:

- batching
- partition selection
- retries
- acknowledgements
- timeouts
- metadata

Support:

    acks=0
    acks=1
    acks=all

Do not simply reproduce configuration names.

Implement the actual semantics.

---

# 16. Stage 11 — Producer Batching

Implement:

    batch.size
    linger.ms
    max.in.flight

Experiment with combinations.

Measure:

- records/sec
- MB/sec
- p50
- p95
- p99
- CPU
- network usage

Determine:

Why can increasing batching sometimes reduce overall latency under load?

---

# 17. Stage 12 — Producer Retries

Create:

    request sent
        ↓
    broker processes request
        ↓
    response lost
        ↓
    producer timeout
        ↓
    retry

Observe duplicate records.

Document the fundamental problem:

    "Did the broker fail to process the request,
     or did only the response fail?"

This introduces distributed-systems ambiguity.

---

# 18. Stage 13 — Idempotent Producer

Implement:

- producer ID
- producer epoch
- sequence numbers
- duplicate detection
- out-of-order detection

Example:

    seq=0
    seq=1
    seq=2
    seq=2
    seq=3

Broker must recognize duplicate sequence 2.

Test:

- duplicate request
- delayed request
- out-of-order request
- producer restart
- producer epoch change

Understand exactly what idempotence solves and what it does not solve.

---

# 19. Stage 14 — Consumer

Build:

    Consumer
       ↓
    FetchRequest
       ↓
    Broker
       ↓
    Partition
       ↓
    Log

Implement:

    fetch(offset)

Then:

    fetch(offset, maxBytes)

Then:

    minBytes
    maxWait

Implement long-polling behavior.

Experiment with:

- polling aggressively
- waiting for batches

Measure request rate and throughput.

---

# 20. Stage 15 — Consumer Offsets

Distinguish:

    consumer position
    committed offset
    log start offset
    log end offset
    high watermark

Create scenarios where all five differ.

Example:

    log start = 50
    position  = 90
    committed = 85
    HW        = 100
    LEO       = 105

Explain what each means.

This is a mandatory conceptual checkpoint.

---

# 21. Stage 16 — High Watermark

Implement:

    LEO
    HW

Example:

    Leader LEO = 100

    Follower A = 100
    Follower B = 97

    HW = 97

Understand why consumers cannot necessarily see everything at the leader's log end.

Create failure experiments around HW.

---

# 22. Stage 17 — Replication

Create three brokers:

    B1
    B2
    B3

Partition:

    P0

Leader:

    B1

Followers:

    B2
    B3

Implement follower-pull replication:

    Follower
       ↓
    FetchRequest
       ↓
    Leader
       ↓
    records
       ↓
    Follower

Do NOT initially implement leader push replication.

---

# 23. Stage 18 — Replica Fetcher

Implement:

    ReplicaFetcher

Each follower maintains:

    fetch offset

Leader returns records after that offset.

Experiment with:

- slow follower
- temporarily unavailable follower
- follower restart
- follower corruption

---

# 24. Stage 19 — ISR

Implement:

    ISR = {B1, B2, B3}

Create:

    B3 falls behind

Remove:

    ISR = {B1, B2}

Then allow B3 to catch up.

Add it back.

Experiment with:

- time-based lag
- offset-based lag

Understand what "in sync" actually means.

---

# 25. Stage 20 — Leader Election

Introduce a controller.

Maintain:

    partition → leader

Example:

    P0 → B1
    P1 → B2
    P2 → B3

Kill B1.

Elect a new leader from eligible replicas.

Test:

- leader failure
- follower failure
- multiple simultaneous failures
- restarting old leader

---

# 26. Stage 21 — Leader Epoch

Implement:

    leaderEpoch

Example:

    Epoch 5
    Leader B1

Then:

    B1 partitioned

    Epoch 6
    Leader B2

When B1 returns:

    B1(epoch=5)

must not act as leader.

Implement fencing.

This is a mandatory distributed-systems exercise.

---

# 27. Stage 22 — Split Brain

Create network partition:

    B1  X  B2/B3

Test what happens when B1 continues believing it is leader.

Then implement fencing/leadership validation.

Questions:

- How does a stale leader get prevented from writing?
- Why are epochs useful?
- What happens to records written by an invalid leader?
- How does Kafka reconcile divergent logs?

---

# 28. Stage 23 — Replica Recovery

Kill a follower.

While it is down:

    Leader receives records.

Restart follower.

Implement recovery.

Compare:

    incremental recovery
    full recovery

Determine when each is appropriate.

Experiment with:

- small gap
- huge gap
- corrupted local log
- missing segment

---

# 29. Stage 24 — Consumer Groups

Implement:

    GroupCoordinator

Support:

    JoinGroup
    SyncGroup
    Heartbeat
    LeaveGroup
    OffsetCommit
    OffsetFetch

Start with:

    3 partitions
    2 consumers

Then:

    2 partitions
    5 consumers

Then:

    10 partitions
    3 consumers

---

# 30. Stage 25 — Partition Assignment

Implement an assignment strategy.

Start with:

    range assignment

Then:

    round-robin

Then:

    sticky assignment

Compare:

- balance
- movement during rebalance
- complexity

---

# 31. Stage 26 — Heartbeats

Implement:

    heartbeat.interval
    session.timeout

Create:

    Consumer
        ↓
    heartbeat
        ↓
    Coordinator

Kill the consumer.

Measure detection time.

Then create a consumer that:

- heartbeats successfully
- stops processing

Understand the difference between:

    liveness
    progress

---

# 32. Stage 27 — Rebalancing

Implement:

    consumer joins
    consumer leaves
    consumer crashes

Trigger rebalancing.

Measure:

- rebalance duration
- partition movement
- consumption pause
- duplicate processing

---

# 33. Stage 28 — Cooperative Rebalancing

Implement two strategies.

### Eager

    stop everything
       ↓
    revoke all
       ↓
    assign everything

### Cooperative

    revoke only necessary partitions
       ↓
    incremental reassignment

Measure downtime.

Understand why Kafka moved toward incremental/cooperative approaches.

---

# 34. Stage 29 — Transactions: Producer Identity

Start the transaction module.

Implement:

    producerId
    producerEpoch

Understand the relationship between:

    producer identity
    idempotence
    transactions
    fencing

Create:

    Producer P epoch 5

Then coordinator assigns:

    epoch 6

Old producer must be fenced.

---

# 35. Stage 30 — Transaction Coordinator

Build:

    TransactionCoordinator

Maintain:

    transactionId
    producerId
    producerEpoch
    transaction state
    participating partitions
    timeout

Implement state machine:

    EMPTY
      ↓
    ONGOING
      ↓
    PREPARE_COMMIT
      ↓
    COMPLETE_COMMIT

And:

    ONGOING
      ↓
    PREPARE_ABORT
      ↓
    COMPLETE_ABORT

Do not simplify the state machine into a boolean.

---

# 36. Stage 31 — Transaction State Log

Implement an internal topic equivalent to:

    __transaction_state

Persist coordinator state.

Experiment:

    transaction begins
        ↓
    coordinator crashes
        ↓
    coordinator restarts

Coordinator must reconstruct state.

Questions:

- What state is persisted?
- What state is cached?
- Why use a Kafka topic?
- How is the state partitioned?
- How does ownership of transaction IDs work?

---

# 37. Stage 32 — Add Partitions to Transaction

Implement:

    AddPartitionsToTxn

Example:

    Transaction T1

        P0
        P1
        P7

Maintain:

    T1 → {P0, P1, P7}

Test adding:

- one partition
- multiple partitions
- duplicate partition
- partition after transaction begins

---

# 38. Stage 33 — Transactional Record Batches

Add transactional metadata to record batches.

Implement the equivalent concepts of:

    transactional flag
    producer ID
    producer epoch
    sequence numbers

Understand how transactions interact with idempotent production.

---

# 39. Stage 34 — Transaction Markers

Implement:

    COMMIT marker
    ABORT marker

Example:

    data
    data
    data
    COMMIT

or:

    data
    data
    data
    ABORT

Understand that Kafka does not simply erase aborted records.

---

# 40. Stage 35 — Last Stable Offset

Implement:

    LEO
    HW
    LSO

Example:

    LEO = 150
    HW  = 145
    LSO = 120

Create transactions that remain open.

Determine why:

    read_uncommitted

and:

    read_committed

must behave differently.

This is a mandatory checkpoint.

---

# 41. Stage 36 — read_committed

Implement:

    read_uncommitted
    read_committed

Create:

    T1
      record A
      record B
      ABORT

Verify:

    read_uncommitted
        → A
        → B

    read_committed
        → nothing

Then repeat with COMMIT.

---

# 42. Stage 37 — Transaction Timeout

Implement:

    transaction.timeout.ms

Scenario:

    transaction starts
       ↓
    records written
       ↓
    producer disappears

Coordinator eventually aborts the transaction.

Test:

- short timeout
- long timeout
- coordinator restart
- producer restart

---

# 43. Stage 38 — Transaction Coordinator Failure

Scenario:

    Producer
       ↓
    Coordinator A
       X
      crash
       ↓
    Coordinator B

Coordinator B must reconstruct transaction state.

Test crashes during:

- transaction start
- partition registration
- commit
- abort
- marker generation

Determine the final visible state.

---

# 44. Stage 39 — Exactly-Once Processing

Build:

    Topic A
       ↓
    Consumer
       ↓
    Process
       ↓
    Topic B

Make:

    consume A
    process
    produce B
    commit offset A

part of one transaction.

Then inject crashes after every step.

Test:

1. after consume
2. after processing
3. after produce
4. before transaction commit
5. after transaction commit
6. before offset commit
7. after offset commit
8. after broker response is lost

For every scenario determine:

    input duplicates?
    output duplicates?
    offset committed?
    transaction committed?
    read_committed result?

---

# 45. Stage 40 — Exactly-Once Semantics

Document carefully:

    exactly-once processing
    exactly-once Kafka writes
    external side effects

These are NOT automatically equivalent.

Build an external side-effect example:

    Kafka
      ↓
    database
      ↓
    external API

Demonstrate why Kafka transactions alone cannot automatically make arbitrary external side effects exactly once.

Understand:

    atomicity boundary

---

# 46. Stage 41 — Log Compaction

Implement:

    cleaner

Input:

    A → 1
    B → 2
    A → 3
    C → 4
    B → 5

Eventually:

    A → 3
    B → 5
    C → 4

Implement:

- tombstones
- delete retention
- segment selection
- compaction
- replacement
- crash recovery

---

# 47. Stage 42 — Compaction Concurrency

Run producers while compaction occurs.

Test:

    producer writes
        +
    cleaner compacts

Questions:

- What is the active segment?
- Which segments are eligible?
- How is atomic replacement achieved?
- What happens if compaction crashes?
- How are indexes rebuilt?

---

# 48. Stage 43 — Retention

Implement:

    retention.ms
    retention.bytes

Delete old segments.

Important:

Do not delete individual records.

Experiment with:

- active segment
- closed segment
- time-based retention
- size-based retention

Understand why Kafka's segment model makes retention efficient.

---

# 49. Stage 44 — Backpressure

Introduce slow components:

- slow producer
- slow broker
- slow follower
- slow consumer
- slow disk

Trace where queues grow.

Measure:

    queue depth
    memory
    latency
    throughput

Identify every backpressure boundary.

---

# 50. Stage 45 — Page Cache

Measure:

    write → read

Then:

    write → drop cache → read

Compare.

Understand:

    Kafka
       ↓
    filesystem
       ↓
    Linux page cache
       ↓
    disk

Investigate:

- sequential I/O
- page faults
- fsync
- read caching
- memory pressure

---

# 51. Stage 46 — Zero Copy

Implement two fetch paths.

### Normal

    disk
      ↓
    kernel
      ↓
    user space
      ↓
    network buffer

### Zero-copy style

    disk
      ↓
    kernel
      ↓
    network

Use appropriate Java/Linux mechanisms.

Benchmark:

- CPU
- throughput
- latency
- memory copies

Understand why zero-copy matters for Kafka.

---

# 52. Stage 47 — Memory-Mapped Index

Implement index using:

    MappedByteBuffer

Compare against:

    FileChannel

Measure:

- startup
- lookup
- memory usage
- page faults
- latency

Document the trade-offs.

---

# 53. Stage 48 — JVM Performance

Use:

    JFR
    async-profiler
    JMH

Profile:

- allocation
- serialization
- compression
- network processing
- log append
- fetch
- indexing

Identify:

    CPU hotspots
    allocation hotspots
    lock contention
    GC pressure

---

# 54. Stage 49 — Concurrency

Identify all shared state.

For each state structure document:

    owner
    readers
    writers
    synchronization
    visibility guarantees
    persistence

Test:

- concurrent producers
- concurrent fetches
- replication + append
- coordinator + heartbeat
- transaction commit + producer activity

Look for:

- races
- deadlocks
- starvation
- visibility problems

---

# 55. Stage 50 — Real Kafka Protocol Investigation

Now use real Kafka.

Capture traffic with:

    tcpdump
    Wireshark

Observe:

- ProduceRequest
- FetchRequest
- MetadataRequest
- OffsetCommit
- group coordination
- transactional requests

Map:

    wire protocol
        ↓
    your implementation
        ↓
    Kafka source code

---

# 56. Stage 51 — Kafka Source Code Deep Dive

Only now perform systematic source exploration.

For every subsystem:

1. Find entry point.
2. Trace one operation end-to-end.
3. Build call graph.
4. Identify state.
5. Identify persistence.
6. Identify concurrency boundaries.
7. Identify failure handling.
8. Compare with your implementation.

Important source areas to investigate include concepts/classes corresponding to:

    UnifiedLog
    LocalLog
    LogSegment
    OffsetIndex
    TimeIndex
    ReplicaManager
    Partition
    ReplicaFetcher
    SocketServer
    Processor
    RequestChannel
    GroupCoordinator
    GroupMetadataManager
    TransactionCoordinator
    TransactionStateManager

Do not simply summarize classes.

Trace real execution paths.

---

# 57. Stage 52 — Kafka Storage Source Reading

Trace:

    ProduceRequest
        ↓
    broker request handler
        ↓
    ReplicaManager
        ↓
    Partition
        ↓
    LocalLog
        ↓
    LogSegment
        ↓
    file append

Then answer:

- Where is the record appended?
- Where is the offset assigned?
- When is the index updated?
- When is data considered durable?
- How does recovery work?
- Where is the high watermark updated?

---

# 58. Stage 53 — Kafka Fetch Source Reading

Trace:

    FetchRequest
        ↓
    request handler
        ↓
    ReplicaManager
        ↓
    Partition
        ↓
    Log
        ↓
    fetch records
        ↓
    response

Then understand:

- HW
- LSO
- isolation level
- fetch waiting
- max bytes
- throttling

---

# 59. Stage 54 — Kafka Replication Source Reading

Trace:

    follower fetch
        ↓
    leader
        ↓
    replica state
        ↓
    ISR
        ↓
    HW

Then investigate:

- replica lag
- ISR changes
- leader epochs
- fetch sessions
- replica recovery

---

# 60. Stage 55 — Kafka Consumer Group Source Reading

Trace:

    JoinGroup
        ↓
    GroupCoordinator
        ↓
    group state
        ↓
    assignment
        ↓
    SyncGroup

Then:

    Heartbeat
        ↓
    coordinator
        ↓
    member liveness

Then:

    member failure
        ↓
    rebalance

---

# 61. Stage 56 — Kafka Transaction Source Reading

Trace:

    beginTransaction
        ↓
    coordinator
        ↓
    transaction state
        ↓
    participating partitions
        ↓
    commit/abort
        ↓
    markers
        ↓
    consumer isolation

Pay special attention to:

    producerId
    producerEpoch
    transactionId
    transaction state
    transaction timeout
    transaction markers
    LSO
    read_committed
    fencing

---

# 62. Stage 57 — Real Kafka Failure Experiments

Run a real multi-broker Kafka cluster.

Experiment:

### Broker crash

Kill leader.

Observe:

- election
- metadata
- producer errors
- consumer behavior

### Slow follower

Throttle follower.

Observe:

- ISR
- HW
- producer latency

### Network partition

Partition leader from followers.

Observe:

- leader behavior
- fencing
- election

### Producer crash

Crash during transaction.

Observe:

- transaction timeout
- abort
- markers

### Coordinator crash

Restart transaction coordinator.

Observe:

- state recovery

---

# 63. Stage 58 — Build an Observability Layer

Expose metrics:

## Broker

    append_rate
    fetch_rate
    request_latency
    queue_depth
    bytes_in
    bytes_out
    fsync_latency

## Storage

    active_segments
    segment_rolls
    index_size
    recovery_time
    compaction_rate

## Replication

    ISR_size
    replica_lag
    HW
    LEO

## Consumer groups

    members
    rebalance_count
    rebalance_duration
    heartbeat_failures

## Transactions

    active_transactions
    committed_transactions
    aborted_transactions
    transaction_duration
    fencing_events

---

# 64. Stage 59 — Benchmark Suite

Create repeatable benchmarks.

## Producer benchmark

Measure:

    records/sec
    MB/sec
    p50
    p95
    p99
    CPU
    memory
    network

## Consumer benchmark

Measure:

    records/sec
    MB/sec
    fetch latency
    CPU
    memory

## Replication benchmark

Measure:

    replication throughput
    follower lag
    recovery time

## Transactions

Measure:

    transaction throughput
    transaction latency
    abort rate
    coordinator overhead

---

# 65. Stage 60 — Architecture Comparison

For every major subsystem create:

    My implementation
            vs
    Kafka implementation

Compare:

| Area | My implementation | Kafka |
|---|---|---|
| Storage | | |
| Index | | |
| Protocol | | |
| Networking | | |
| Replication | | |
| Election | | |
| Consumer groups | | |
| Transactions | | |
| Compaction | | |
| Recovery | | |
| Performance | | |

For every difference answer:

> Why did Kafka make a different choice?

---

# 66. Mandatory Failure Matrix

Create automated tests for:

| Failure | Expected investigation |
|---|---|
| Crash during append | recovery |
| Partial record | truncation |
| Corrupted record | checksum |
| Producer timeout | retry |
| Lost response | duplicate |
| Duplicate request | idempotence |
| Producer epoch change | fencing |
| Slow follower | ISR |
| Follower crash | recovery |
| Leader crash | election |
| Old leader returns | epoch fencing |
| Network partition | split brain |
| Consumer crash | rebalance |
| Consumer stall | heartbeat |
| Coordinator crash | state recovery |
| Transaction timeout | abort |
| Transaction crash | recovery |
| Commit response loss | transaction state |
| Compaction crash | cleaner recovery |
| Disk pressure | retention/backpressure |

Every failure should have:

    setup
    failure injection
    expected behavior
    observed behavior
    explanation
    Kafka comparison

---

# 67. Distributed Systems Concepts To Extract

While implementing Kafka, explicitly map mechanisms to distributed-systems concepts.

## Durability

    fsync
    page cache
    log recovery

## Replication

    leader/follower
    ISR
    HW

## Consensus-like coordination

    controller
    epochs
    leadership

## Fencing

    leader epochs
    producer epochs

## Idempotence

    producer sequence numbers

## Failure detection

    heartbeats
    timeouts

## State machines

    consumer groups
    transactions

## Atomicity

    transactions
    commit markers

## Ordering

    partition ordering
    sequence numbers

## Backpressure

    batching
    fetch
    queues
    replication

## Recovery

    replay
    checkpointing
    state logs

---

# 68. Final Project — Mini Kafka

At the end, the system should support:

    Topics
    Partitions
    Producers
    Consumers
    Consumer groups
    Replication
    Leader election
    ISR
    High watermark
    Log segments
    Sparse indexes
    Retention
    Compaction
    Idempotent production
    Transactions
    read_committed
    Exactly-once consume-process-produce
    Recovery
    Metrics

It does NOT need to implement every Kafka feature.

Depth matters more than breadth.

---

# 69. Final Capstone Experiments

## Experiment A — Million Record Test

Produce:

    1,000,000 records

Measure:

- throughput
- disk usage
- index size
- CPU
- memory

---

## Experiment B — Broker Failure

Run:

    3 brokers
    3 replicas

Kill leader during production.

Measure:

- election time
- unavailable period
- producer errors
- consumer behavior
- data loss

---

## Experiment C — Slow Follower

Throttle follower.

Measure:

    ISR
    HW
    producer latency
    follower lag

---

## Experiment D — Transaction Failure

Perform:

    consume
       ↓
    process
       ↓
    produce
       ↓
    crash

Recover.

Determine exactly what happened.

---

## Experiment E — Coordinator Failure

Kill transaction coordinator during commit.

Recover.

Determine final transaction state.

---

## Experiment F — Network Partition

Create:

    B1  X  B2/B3

Observe leadership and fencing.

---

## Experiment G — Compaction Under Load

Run:

    producers
       +
    consumers
       +
    cleaner

Measure:

- throughput
- CPU
- disk
- correctness

---

# 70. Final Knowledge Test

At the end, the agent should interview me.

Do NOT provide answers initially.

Ask questions such as:

### Storage

1. Why does Kafka use append-only logs?
2. Why are logs segmented?
3. Why are indexes sparse?
4. Why can Kafka rely heavily on the page cache?
5. What happens after a partial write?
6. How does recovery work?

### Producer

7. Why are records batched?
8. What happens when an acknowledgement is lost?
9. How does idempotence detect duplicates?
10. Why are producer epochs required?

### Replication

11. What is LEO?
12. What is HW?
13. What is ISR?
14. Why does Kafka use follower pull?
15. What happens when a follower falls behind?
16. Why are leader epochs necessary?

### Consumer groups

17. What causes a rebalance?
18. What does a heartbeat actually prove?
19. Why can a consumer be alive but not making progress?
20. Why does cooperative rebalancing reduce disruption?

### Transactions

21. What is the transaction coordinator?
22. Why does transaction state need durable storage?
23. What is the transaction state machine?
24. What are transaction markers?
25. What is LSO?
26. Why can read_uncommitted see records that read_committed cannot?
27. How does producer fencing work?
28. What happens if the coordinator dies?
29. What happens if the producer dies during a transaction?
30. What exactly does Kafka's exactly-once guarantee cover?

### Performance

31. Why is sequential I/O important?
32. Why does batching improve throughput?
33. Why does compression sometimes improve performance?
34. Why is zero-copy useful?
35. Where does backpressure exist?
36. What causes p99 latency?

---

# 71. Final Architecture Review

The agent should ask me to draw this without documentation:

                    PRODUCER
                       |
                       v
                 Record Batch
                       |
                       v
                 Network Layer
                       |
                       v
                    BROKER
                       |
             +---------+---------+
             |                   |
          Storage             Replica
             |                   |
          Segment             Followers
             |                   |
          Index                 ISR
             |                   |
             +---------+---------+
                       |
                       v
                      HW
                       |
                       v
                   CONSUMER
                       |
                       v
                Consumer Group
                       |
                       v
                  Coordinator


And separately:

                    PRODUCER
                       |
                       v
               Transaction
                 Coordinator
                       |
             +---------+---------+
             |                   |
         Transaction          Partitions
            State                 |
             Log                  |
             |                    |
             +---------+----------+
                       |
                 Commit/Abort
                    Marker
                       |
                       v
                  Consumer
                       |
                 read_committed
                       |
                       v
                      LSO


If I cannot explain these diagrams, I am not finished.

---

# 72. Completion Criteria

Do not declare the project complete because all code compiles.

Declare it complete only when I can:

- implement a simplified Kafka broker
- explain the storage engine
- explain segment/index design
- explain producer retries
- explain idempotence
- explain replication
- explain ISR
- explain HW/LEO/LSO
- explain leader election
- explain epochs and fencing
- explain consumer group coordination
- explain rebalancing
- explain transactions
- explain transaction markers
- explain transaction state recovery
- explain exactly-once semantics
- explain compaction
- explain retention
- explain page-cache behavior
- explain zero-copy
- explain Kafka's source-code structure
- diagnose failure scenarios
- interpret performance measurements

Most importantly:

For every major Kafka mechanism, I should be able to answer:

    "What problem does this solve?"

    "What would break if we removed it?"

    "What happens when it fails?"

    "Why did Kafka choose this design?"

---

# 73. Anti-Surface-Level Rule

If I say:

> "Kafka uses ISR."

Do not accept this as an answer.

Ask:

> "What invariant does ISR maintain?"

If I say:

> "Kafka has transactions."

Ask:

> "Show me the state transition and tell me where that state is persisted."

If I say:

> "Kafka provides exactly-once."

Ask:

> "Exactly once across which atomicity boundary?"

If I say:

> "Kafka is fast because of sequential I/O."

Ask:

> "Show me the I/O path and tell me where the page cache participates."

If I say:

> "Kafka uses leader epochs."

Ask:

> "Construct a stale-leader failure where the epoch prevents corruption."

Never reward terminology without mechanism.

---

# 74. Learning Artifacts

For every major subsystem produce:

    1. Implementation
    2. Architecture diagram
    3. State machine
    4. Failure scenarios
    5. Benchmark
    6. Kafka source-code map
    7. Design comparison
    8. Personal explanation

The final repository should therefore become a personal:

    Kafka Internals Handbook

rather than simply a code repository.

---

# 75. Final Goal

The end state is not:

    "I completed a Kafka tutorial."

The end state is:

    "I understand Kafka as a distributed log system."

I should be able to reason from:

    application behavior
          ↓
    Kafka protocol
          ↓
    broker state
          ↓
    partition state
          ↓
    replicated log
          ↓
    filesystem
          ↓
    operating system
          ↓
    failure/recovery behavior

And I should be able to move in the opposite direction:

    production symptom
          ↓
    metric
          ↓
    subsystem
          ↓
    state transition
          ↓
    source code
          ↓
    root cause

That is the standard for completing this curriculum.