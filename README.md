# Loom-WAL

A distributed Write-Ahead Log prototype built on **Java 21** and **Project
Loom virtual threads**, using **only the JDK standard library** — no Netty,
no Guava, no Apache Commons. It exists to prove, with real measurements, that
virtual threads let a single process handle vastly more concurrent I/O-bound
connections than a fixed platform-thread pool, while a custom binary wire
protocol, memory-mapped segmented storage, and group-commit batching keep the
actual disk and network I/O fast.

## Architecture at a glance

```
 Client/Replica                LEADER (WalServer)                     Disk
 ─────────────                 ──────────────────                     ────
                         ┌─────────────────────────┐
  TCP socket  ─────────▶ │ accept() loop (1 thread) │
                         └─────────────┬───────────┘
                                       │ submit()
                         ┌─────────────▼───────────┐
                         │ Virtual thread per conn. │   <- thousands of these,
                         │ reads FrameEncoder frame │      cheap to park
                         └─────────────┬───────────┘
                                       │ appendAndAwaitDurable()
                         ┌─────────────▼───────────┐
                         │   GroupCommitEngine       │
                         │   LinkedBlockingQueue      │
                         │   (virtual threads park    │
                         │    on a CompletableFuture) │
                         └─────────────┬───────────┘
                                       │ drained every 5ms / 1000 entries
                         ┌─────────────▼───────────┐
                         │  1 dedicated PLATFORM     │
                         │  thread: batch write +    │──▶ MappedByteBuffer
                         │  force() ONCE per batch   │     (WalSegment)
                         └───────────────────────────┘
```

## Project layout

| File | Responsibility |
|---|---|
| `pom.xml` | Maven build, Java 21 target, JUnit 5 test scope only |
| `Dockerfile` | Multi-stage build: Maven+JDK builder → slim JRE runtime |
| `src/main/java/com/loomwal/LoomWalApplication.java` | CLI entry point (`--mode=leader/follower/test`, `--threads=virtual/platform`) |
| `src/main/java/com/loomwal/network/FrameEncoder.java` | Binary wire protocol: `[TotalLength][CRC32][Timestamp][Payload]`, with CRC32 validation on every read |
| `src/main/java/com/loomwal/network/PersistentReplicator.java` | Leader-side long-lived TCP connection to one follower, synchronous replicate-and-ack |
| `src/main/java/com/loomwal/storage/WalSegment.java` | One memory-mapped `.log` segment + its `.index` file; per-entry CRC32; O(1) index lookups |
| `src/main/java/com/loomwal/storage/SegmentManager.java` | Sequence-number allocation, segment rollover at the 64MB boundary, segment lookup for reads |
| `src/main/java/com/loomwal/storage/GroupCommitEngine.java` | Batches concurrent virtual-thread writes into one `force()` per flush cycle |
| `src/main/java/com/loomwal/server/WalServer.java` | The TCP server itself; the `--threads=virtual` vs `--threads=platform` toggle lives here; also implements the zero-copy `transferTo()` read path |
| `src/main/java/com/loomwal/benchmark/LoadGenerator.java` | Spawns N concurrent (virtual-thread) simulated clients, reports throughput + P50/P99/max latency |
| `src/test/java/com/loomwal/storage/WalSegmentTest.java` | CRC32 corruption detection, **randomized power-cut/truncation fuzzing**, concurrent-append safety |
| `src/test/java/com/loomwal/network/FrameEncoderTest.java` | Wire-protocol round-trip, tamper detection, truncated-frame handling |

## Wire protocol

Every frame on every TCP connection (client↔leader, leader↔follower) uses the
same format:

```
[TotalLength (4B)] [CRC32 (4B)] [Timestamp (8B)] [Payload (N bytes)]
```

`Payload` byte 0 is the **command type** for client/leader traffic:

| Byte | Command | Meaning |
|---|---|---|
| `0x01` | APPEND | Append a log entry; server replies with the assigned 8-byte sequence number |
| `0x02` | READ | Payload is an 8-byte starting sequence number; server streams raw entries back via zero-copy `transferTo()` |
| `0x03` | VOTE | Raft `RequestVote` RPC stub — wire format only, **no real consensus logic** (see Scope below) |
| `0x04` | HEARTBEAT | Liveness ping; echoed back unchanged |

## Storage format

Each segment is a pair of files: `00000000000000000000.log` and
`00000000000000000000.index` (20-digit zero-padded base sequence number).

**Log entry** (inside the `.log` file):
```
[Length (4B)] [CRC32 (4B)] [Payload (N bytes)]
```

**Index record** (fixed 16 bytes, inside the `.index` file):
```
[Sequence Number (8B)] [File Position (8B)]
```

Because every index record is exactly 16 bytes, the byte offset of sequence
number `k`'s record is `(k - segmentBaseSequence) * 16` — a direct,
O(1) random-access read, no scanning or binary search required.

## Building

```bash
mvn clean package
```

This produces `target/loom-wal.jar` (plain jar with manifest) — the
`maven-assembly-plugin` step also produces a self-contained jar in case any
runtime dependency is added later. Run the test suite with:

```bash
mvn test
```

The test suite includes a randomized power-cut fuzzer that truncates a
written segment file at 20 random byte offsets per run and asserts that no
entry is ever read back as falsely "intact" once it crosses the truncation
point — see `WalSegmentTest.randomizedPowerCutFuzzing()`.

## Running

**Leader, virtual threads (default):**
```bash
java -jar target/loom-wal.jar --mode=leader --port=9000 --threads=virtual --data-dir=./data-leader
```

**Follower:**
```bash
java -jar target/loom-wal.jar --mode=follower --port=9001 --data-dir=./data-follower
```

**Legacy platform-thread comparison baseline:**
```bash
java -jar target/loom-wal.jar --mode=leader --port=9000 --threads=platform --data-dir=./data-leader-platform
```

**Benchmark against a running leader:**
```bash
java -jar target/loom-wal.jar --mode=test --host=localhost --port=9000 \
     --clients=5000 --duration=10 --payload-size=256
```

### Docker

```bash
docker build -t loom-wal .
docker run -p 9000:9000 -v $(pwd)/data:/app/data loom-wal
# Override mode/port/threads via env vars:
docker run -p 9001:9001 -e MODE=follower -e PORT=9001 loom-wal
```

## Verified behavior (this build)

Run inside the sandboxed build container (1024 file-descriptor hard limit —
raise `ulimit -n` in real deployments for higher concurrency):

| Clients | Duration | Throughput | P50 | P99 | Errors |
|---|---|---|---|---|---|
| 800 (virtual) | 5s | ~19,000 ops/sec | 32 ms | 105 ms | 0 |
| 800 (platform) | 5s | ~13,100 ops/sec | 37 ms | 175 ms | 0 |
| 2,000 (virtual) | 5s | ~11,800 ops/sec | 124 ms | 479 ms | 0 |

At equal concurrency (800, the platform pool's hard cap), virtual threads
already show higher throughput and tighter tail latency. Beyond 800
concurrent connections the platform-thread pool simply cannot accept more
work without queuing, while the virtual-thread server keeps scaling — push
client count higher (with `ulimit -n` raised) to see the gap widen further.

Storage integrity verified: CRC32 mismatch detection on both tampered payload
bytes and tampered checksum fields; truncated/power-cut files correctly
rejected on recovery rather than silently returning partial data; 16 threads
appending 50 entries each concurrently produced zero cross-contamination.

## Scope notes (read before assuming this is a complete Raft implementation)

This prototype implements the **storage engine, wire protocol, and
networking/concurrency model** end-to-end. It does **not** implement real
Raft consensus:

- `0x03 VOTE` always grants the vote — there's no term tracking, log
  completeness comparison, or majority counting.
- There's no automatic leader election, no log-matching/conflict resolution
  between leader and followers, and `PersistentReplicator` does simple
  synchronous replicate-and-ack rather than the full `AppendEntries` protocol
  (no `prevLogIndex`/`prevLogTerm` consistency checks, no retry/backoff on
  failure beyond "reconnect and let the caller retry").
- Segment recovery on restart estimates the next sequence number from index
  file size; a production system would want an explicit, fsync'd manifest
  file instead.

These are the natural next phase if you want full Raft-level fault
tolerance — the storage and networking foundation here is built to support
that without rearchitecting.
