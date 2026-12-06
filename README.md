# Velora

Velora is a C-based, event-driven TCP protocol engine built around Linux `epoll`, non-blocking sockets, per-connection state, dynamic ring buffers, and a custom binary protocol.

The repository contains a working **single-threaded protocol/runtime engine**. It is not yet a distributed broker, RPC framework, or multi-worker runtime. The current milestone is a fast, testable baseline for packet parsing, buffering, reactor behavior, connection scaling, and future multicore/networking experiments.

## Current Status

| Area | Current state |
|---|---|
| Transport | Non-blocking TCP |
| Event model | Single-threaded Linux `epoll` + `EPOLLET` |
| Connection state | Per-connection object + pointer-based manager |
| Receive buffering | Dynamic ring buffer; `recvmsg()` fills two physical regions directly; 256 KiB per-wakeup read budget |
| Parser | Incremental header/payload FSM; zero-copy packet views over receive ring |
| Write buffering | Ring buffer with `reserve`/`commit` + contiguous serialization |
| Backpressure | Bounded write ring, parked response, stalled-read resume |
| Protocol | 8-byte binary header, 9 packet types, flags, per-connection stream bookkeeping |
| Streams | 256-bit bitmap (`uint64_t streams_bitmap[4]`), up to 255 live streams per connection |
| Tests | 1.7 M unit checks, 50 functional, 12 fuzz, 15 stress checks, 14 runner steps, 11/11 injected bugs caught |
| Concurrency validation | 10,000 concurrent live connections |
| Multithreading | Not implemented |
| Broker/pub-sub | Not implemented |
| Kernel bypass | Not implemented |

Test results are green on release and ASan+UBSan builds, with four checks tracking documented known issues.

**Cloud benchmark results (1 shared vCPU):**

- ~6.1 M confirmed PUBLISH packets/s (64 B payload, 100 connections).
- ~298 k PING/PONG transactions/s at 10,000 connections.

These are black-box loopback measurements, not hardware-independent limits. The benchmark methodology and additional results are documented below.

---

## What Changed

| Change | Implementation | Effect |
|---|---|---|
| Zero-copy packet views | `parser.c`, `packet.h`, `ring_buffer.c` | Handler receives a non-owning `vr_packet_view_t` pointing into the receive ring instead of a heap-copied packet |
| Ring pinning | `ring_buffer.c` | Ring refuses `consume`, `pop`, and `grow` while a view is outstanding |
| Backpressure | `reactor.c`, `conn.h` | Full write ring parks the response and pauses parsing until it can resume |
| Read budget | `reactor.c` | Limits reads to 256 KiB per connection per wakeup |
| `STREAM_CLOSE` semantics | `protocol.c` | Successful close is silent; stream 0 and unopened streams return `ERROR` |
| Test updates | `tests/` | `parser_walk.sh` updated for silent `STREAM_CLOSE`; `rx_stall.sh` covers backpressure |

## Architecture

```mermaid
flowchart TB
    MAIN["src/main.c"] --> MANAGER["connection manager"]
    MAIN --> REACTOR["single-threaded reactor"]
    REACTOR --> EPOLL["Linux epoll / EPOLLET"]
    REACTOR --> LISTENER["TCP listener"]

    LISTENER --> ACCEPT["accept()"]
    ACCEPT --> CONN["vr_connection_t"]

    CONN --> READBUF["read_buf"]
    CONN --> WRITEBUF["write_buf"]
    CONN --> PARSERSTATE["parser state"]
    CONN --> PROTOSTATE["protocol state"]
    CONN --> STREAMS["streams_bitmap[4]"]
    CONN --> PENDING["pending_response / rx_pending"]

    EPOLL --> IN["EPOLLIN"]
    EPOLL --> OUT["EPOLLOUT"]

    IN --> READ["reactor_service_reads()"]
    READ --> READBUF
    READBUF --> PARSER["vr_parser_poll_view()"]
    PARSER --> PROTOCOL["vr_protocol_handle_packet(view)"]
    PROTOCOL --> RELEASE["vr_parser_release_view()"]

    PROTOCOL --> RESPONSE["response packet"]
    RESPONSE --> ENQUEUE["reactor_enqueue_response()"]
    ENQUEUE -->|"ring full"| PENDING
    ENQUEUE --> WRITEBUF
    WRITEBUF --> OUT
    OUT --> WRITE["reactor_drain_writes()"]
    WRITE -->|"drained: resume parked work"| READ
```

### Runtime Data Path

```mermaid
flowchart TD
    A["epoll_wait()"] --> B{"ready object"}

    B -->|"listener"| C["accept + connection creation"]
    C --> D["EPOLL ADD: EPOLLIN | EPOLLET"]

    B -->|"client"| E["reactor_handle_client_event()"]

    E --> F["EPOLLIN (or rx_pending)"]
    F --> G["reactor_service_reads()"]
    G --> H["recvmsg()/recv() into ring"]
    H --> J["reactor_process_packets()"]
    J --> K["vr_parser_poll_view()"]
    K --> L["vr_protocol_handle_packet()"]

    L --> M{"response?"}
    M -->|"yes"| N["reactor_enqueue_response()"]
    N -->|"write ring full"| W["park response; stop parsing"]
    N -->|"ok"| O["write_buf"]
    O --> P["EPOLL_CTL_MOD: EPOLLIN | EPOLLOUT"]
    P --> Q["reactor_drain_writes()"]
    Q --> S["send() until EAGAIN"]
    S --> T["consume(sent bytes)"]
    T --> U["restore EPOLLIN"]
    T -->|"parked work"| G

    F -->|"disconnect/error/bad packet"| X["close connection"]
    Q -->|"write error"| X
```

Core reactor invariants:

```text
EPOLLIN  -> read until EAGAIN, ring-full or 256 KiB budget; parse; enqueue replies
EPOLLOUT -> write until EAGAIN; when drained, resume parked work
A reply is never dropped because of a full write ring; it is parked and retried.
```

Replies are currently sent on a subsequent `EPOLLOUT` event, not inline. See [Finding 6](#finding-6-replies-are-not-sent-inline).

---

## Packet Format

Velora uses a fixed 8-byte header:

```text
+--------+---------+------+----------+-------+-------------+
| magic  | version | type | stream_id| flags | payload_len |
| 2 B    | 1 B     | 1 B  | 1 B      | 1 B   | 2 B         |
+--------+---------+------+----------+-------+-------------+
```

```text
VR_MAGIC            = 0x5789
VR_PROTOCOL_VERSION = 1
```

`payload_len` is 16-bit, allowing payloads up to 65,535 bytes (maximum wire packet: 65,543 bytes). Multi-byte fields are big-endian.

### Packet Types

| Value | Packet | Server behavior when established |
|---:|---|---|
| 1 | `VR_PKT_CONNECT` | In `INIT`: reply `CONNECT_ACK`; otherwise `ERROR` |
| 2 | `VR_PKT_CONNECT_ACK` | Client sending this gets `ERROR` |
| 3 | `VR_PKT_PING` | Reply `PONG`, echoing stream ID |
| 4 | `VR_PKT_PONG` | Client sending this gets `ERROR` |
| 5 | `VR_PKT_STREAM_OPEN` | Allocate lowest free stream ID; reply `STREAM_OPEN_ACK` |
| 6 | `VR_PKT_STREAM_OPEN_ACK` | Client sending this gets `ERROR` |
| 7 | `VR_PKT_STREAM_CLOSE` | Success is silent; invalid close returns `ERROR` |
| 8 | `VR_PKT_PUBLISH` | Accepted, no reply; stream ID is not validated |
| 9 | `VR_PKT_ERROR` | Accepted, no reply |

Before `CONNECT`, packets are silently ignored and the connection remains open.

### Flags

```text
VR_FLAG_NONE       = 0
VR_FLAG_COMPRESSED = 1 << 0
VR_FLAG_ACK_REQ    = 1 << 1
```

Unknown flag bits (`flags & ~0x03`) are rejected as protocol violations.

---

## Packet / Parser FSM

TCP does not preserve application packet boundaries, so parsing is incremental.

```mermaid
stateDiagram-v2
    [*] --> HEADER_WAIT

    HEADER_WAIT --> HEADER_WAIT: fewer than 8 bytes
    HEADER_WAIT --> VALIDATE: header available

    VALIDATE --> ERROR: bad magic/version/type/flags
    VALIDATE --> HEADER_WAIT: valid + payload_len == 0
    VALIDATE --> PAYLOAD_WAIT: valid + payload_len > 0

    PAYLOAD_WAIT --> PAYLOAD_WAIT: incomplete payload
    PAYLOAD_WAIT --> VIEW_OUTSTANDING: payload available

    VIEW_OUTSTANDING --> HEADER_WAIT: vr_parser_release_view()
    ERROR --> [*]
```

### Current Parser Path: Zero-Copy Packet Views

```text
HEADER_WAIT
    |
    +-- contiguous header --> deserialize directly from ring
    |
    +-- wrapped header ----> peek_n() + small stack buffer
    |
    +-- consume header once (stored by value in the view)
    v
VALIDATE
    |
    +-- invalid --> VR_ERROR -> reactor closes connection
    |
    v
PAYLOAD_WAIT
    |
    +-- incomplete payload --> VR_EMPTY
    |
    +-- contiguous payload --> view points into ring (no malloc/memcpy)
    |
    +-- wrapped payload --> reusable scratch-buffer fallback
    |
    +-- pin payload bytes in ring
    v
VIEW_OUTSTANDING
    |
    +-- protocol handler reads view
    |
    +-- vr_parser_release_view()
         (unpin + consume, exactly once)
    v
HEADER_WAIT
```

### Packet Storage Contract

`vr_packet_view_t` is a non-owning, read-only view of a complete received packet. Its header is stored by value; its payload is referenced by pointer. `vr_packet_t` remains the owning type used to build and serialize responses.

- A view is valid from successful `vr_parser_poll_view()` until `vr_parser_release_view()`.
- While outstanding, the receive ring refuses `consume`, `pop`, and `grow`; another poll on the parser fails.
- Release happens exactly once. Double release and release of the wrong view are rejected without side effects.
- The handler must not free, modify, or retain the payload.
- The header is consumed at validation, not with the payload. This avoids stalling on a maximum frame larger than the 65,536-byte ring capacity.
- Wrapped payloads are copied once into a lazily allocated, reusable per-connection scratch buffer.
- The contract assumes the current single-threaded synchronous reactor. Async or multithreaded processing requires independently retained storage.

---

## Protocol FSM

Protocol state is stored per connection.

```text
VR_PROTO_INIT
VR_PROTO_CONNECTING
VR_PROTO_ESTABILISHED
VR_PROTO_CLOSED
```

The normal server-side flow begins in `INIT` and enters the established state after `CONNECT`. `CONNECTING` and `CLOSED` are defensive states and are not reached in normal server operation.

```mermaid
stateDiagram-v2
    [*] --> INIT

    INIT --> INIT: any packet except CONNECT (ignored)
    INIT --> ESTABLISHED: CONNECT / CONNECT_ACK

    ESTABLISHED --> ESTABLISHED: PING / PONG
    ESTABLISHED --> ESTABLISHED: STREAM_OPEN / OPEN_ACK or ERROR
    ESTABLISHED --> ESTABLISHED: STREAM_CLOSE / silent or ERROR
    ESTABLISHED --> ESTABLISHED: PUBLISH, ERROR / no reply
    ESTABLISHED --> ESTABLISHED: CONNECT, CONNECT_ACK, PONG, OPEN_ACK / ERROR
```

### Streams

Each connection contains:

```c
uint8_t active_streams;
uint64_t streams_bitmap[4];
```

The bitmap provides 256 stream IDs. Bit 0 is reserved as the default stream and set on `CONNECT`.

- `STREAM_OPEN` allocates the lowest free ID. Closed IDs are reused, lowest first.
- At most 255 streams can be live, including stream 0. Therefore, at most 254 additional streams exist; ID 255 is never allocated.
- Successful `STREAM_CLOSE` of a non-zero open stream clears its bit and decrements `active_streams`. It produces no response.
- Closing stream 0 or an unopened stream returns `ERROR`.

---

## Ring Buffers

Each connection owns:

```text
read_buf
write_buf
```

The ring representation tracks:

```text
data
capacity
count
read_pos
write_pos
state
```

Capacities:

```text
initial = 4096 bytes
maximum = 65536 bytes
```

Growth is geometric up to 64 KiB. `grow` and `reserve` fail cleanly at the ceiling without modifying the ring. Empty rings rewind their positions to zero. Buffers are allocated lazily, so idle connections only need their state structure.

### Receive Path

The socket receive helper writes directly into up to two physical ring regions using `recvmsg()`:

```mermaid
flowchart LR
    K["kernel TCP data"] --> R["recvmsg()"]
    R --> A["ring region 1"]
    R --> B["ring region 2"]
    A --> RB["read_buf"]
    B --> RB
    RB --> P["parser"]
```

### Bulk Ring API

```text
vr_conn_ring_buf_contiguous_read()
vr_conn_ring_buf_consume()

vr_conn_ring_buf_peek_n()
vr_conn_ring_buf_contiguous_write()
vr_conn_ring_buf_commit()
vr_conn_ring_buf_reserve()
```

Hot paths operate on spans and byte counts rather than repeated `push()`/`pop()` calls.

---

## Write Path and Backpressure

```mermaid
flowchart LR
    A["response packet"] --> B["packet_size"]
    B --> C["reserve(packet_size)"]

    C --> D{"fits?"}
    D -->|"no: ring at 64 KiB cap"| PARK["park in pending_response; pause parsing"]

    D -->|"yes: contiguous"| E["serialize directly into write ring"]
    E --> F["commit(packet_size)"]

    D -->|"yes: wraps"| G["serialize to staging buffer"]
    G --> H["copy region 1 + commit"]
    H --> J["copy region 2 + commit"]

    F --> L["EPOLLOUT"]
    J --> L
    L --> M["drain_writes()"]
    M --> N["send() until EAGAIN"]
    N --> O["consume(sent bytes)"]
    O --> R["retry parked response, then resume"]
```

The fast path serializes directly into its final ring location. The wrap path uses a staging buffer and at most two bulk copies.

When a client pipelines requests without reading replies, the write ring fills to its 64 KiB cap. The next response is parked, and parsing pauses until the client reads again. Responses are not dropped, and memory per connection remains bounded. A test verifies that a stalled client eventually receives every valid PONG.

---

## Connection Management

`vr_connection_t` contains:

```text
vr_net_conn_t
status
type
slot
read_buf
write_buf
parser
proto_state
active_streams
streams_bitmap[4]
pending_response, rx_pending
```

The connection manager stores stable pointers:

```c
vr_connection_t **slots;
```

The reactor stores the connection pointer in `epoll`:

```c
ev.data.ptr = conn;
```

On teardown, the connection is removed from `epoll`, its socket is closed, ring-buffer storage is freed, and manager slot bookkeeping is updated. The slot array grows on demand; the practical connection limit is the process file-descriptor limit.

---

## Tests

The test suite is layered and runnable independently. `make test` runs the full suite.

```bash
make test          # release: unit + functional + fuzz + legacy + stress
make test-asan     # sanitizer build
make bench         # benchmark sweep -> tests/results/bench_*.json
make plots         # graphs -> docs/benchmarks/
make mutation      # inject 11 bugs; suite must catch all
```

Requirements: GCC, Make, Python 3. `matplotlib` is only required for plots.

### Test Results at a Glance

| Layer | What it covers | Result |
|---|---|---|
| Unit: packet views | Pinning, release, wrapped payloads, allocation counting | 29,895 checks, 0 failed |
| Unit: core | Ring buffer, `recvmsg()`, codec, protocol FSM | 1,685,799 checks, 0 failed |
| Functional | Black-box protocol conformance over TCP | 50 checks: 48 pass, 2 known issues |
| Fuzz | Header sweeps, model-based sessions, mutation/garbage | 12/12 pass |
| Stress | Scale, leaks, churn, overload, shutdown, fd exhaustion | 15 checks: 13 pass, 2 known issues |
| Legacy scripts | Smoke, regression, churn, slowloris, backpressure | All pass |
| Mutation | 11 deliberate bugs | 11/11 killed |
| Sanitizers | Real server under ASan, UBSan and LSan | Clean |

Four checks track documented known issues. They are reported as `XFAIL`, not ordinary failures, and will become `XPASS` when the corresponding defects are fixed.

### Unit Tests

`tests/unit_core_test.c` covers:

- Ring geometry, wrap, bounds, growth, maximum capacity and randomized differential operations.
- Two-region `recvmsg()` behavior, full ring and EOF.
- Packet codec round trips and argument guards.
- Exhaustive parser header validation.
- Protocol state transitions and stream allocation/reuse.

`tests/packet_view_test.c` covers:

- Contiguous and wrapped packet views.
- Scratch-buffer reuse.
- Pinning, exactly-once release and stale/wrong view rejection.
- Maximum payloads, fragmentation and multiple packets per burst.
- Allocation counting and view lifetime.

### Functional Tests

`tests/functional.py` tests real TCP protocol behavior:

- Handshake and byte-exact responses.
- PING/PONG and stream ID handling.
- Stream allocation, exhaustion, close and reuse.
- PUBLISH payloads from 0 to 65,535 bytes.
- Fragmentation at every byte offset and pipelining.
- Invalid headers, flags, garbage and lifecycle behavior.
- Concurrent connection isolation and slow-client behavior.

Notable workloads include 20,000 pipelined PINGs, 20 maximum-size PUBLISH frames followed by PING, and 4,000 randomized frames.

### Fuzz Tests

`tests/fuzz.py` includes:

- Header oracle sweeps over types, flags, versions and magic values.
- Random header combinations.
- 150 model-checked valid sessions, verifying 31,579 replies.
- Bit-flipped streams, random garbage, length-field lies and connection storms.

### Stress Tests

`tests/stress.py` validates:

| Workload | Result |
|---|---|
| 10,000 concurrent connections | All opened, handshaken and responsive |
| Per-connection memory | ~231 B idle; ~8.3 KiB active |
| Connection churn | RSS plateaus; file descriptors return to baseline |
| 20,000 sequential sessions | ~17,720 sessions/s (Python client-limited) |
| 5,000-connection RST storm | Server healthy; no fd leaks |
| 2,000 slow-drip clients | Fast-client p99 RTT: 0.033 ms |
| Non-reading client | Memory bounded; replies intact once it reads |
| 500 non-reading clients | ~77 KiB per connection |
| Flooding client + 100 quiet clients | Quiet-client p99: 0.18 ms |
| SIGTERM/SIGINT | Clean exit |
| FD exhaustion | No crash; existing clients unaffected |

### Legacy Scripts

| Script | Purpose |
|---|---|
| `overall_single.sh` | Single-connection protocol smoke test |
| `parser_walk.sh` | Fragmentation, pipelining, large payload, FSM and invalid headers |
| `rx_stall.sh` | Backpressure regression |
| `churn.sh`, `concurrent_churn.sh` | Sequential and concurrent connection churn |
| `conn_count.sh` | Hold connections until interrupted |
| `slowloris.sh` | Protocol-aware fragmented-packet workload |
| `throughput.sh` | Older throughput tool |

### Mutation Testing

`tests/mutation.py` injects deliberate bugs into a scratch copy of the source. The repository itself is not modified.

The 11 mutants cover parser validation, stream limits and bookkeeping, PONG fields, ring growth, consume wrap handling, and commit overflow.

**11/11 injected bugs were detected** by the unit, functional and fuzz suites. This is a hand-picked mutation set, not exhaustive mutation analysis.

---

## Benchmarks

All benchmark results below were produced using `make bench` and `make plots`. Raw results are in `tests/results/bench_*.json`; summaries are in `tests/results/summary.json`.

### Methodology

| | |
|---|---|
| CPU | Intel Xeon @ 2.10 GHz, 1 logical CPU |
| Kernel / compiler | Linux 6.18.44; GCC 13.3 |
| Memory | 3992 MiB |
| Topology | Server and client share one CPU over loopback TCP |
| Build | `make release` (`-O3`), logging disabled |
| Procedure | Fresh server per data point; 3 × 3-second repetitions; median reported |
| Reference | Minimal single-threaded epoll server; a hardware ceiling, not a competing implementation |

Important caveats:

- Client and server share the CPU, so absolute rates are lower than a dedicated-server-core result.
- Run-to-run noise is approximately ±10%.
- Loopback is not a physical network; line-rate results are projections.
- These results are not directly comparable to earlier measurements on different hardware.

### 1. Throughput vs. Packet Size

100 connections, PUBLISH sequences followed by a PING marker.

| Payload | Pkts/sequence | Velora packets/s | Goodput |
|---:|---:|---:|---:|
| 0 B | 64 | **6.65 M** | 0.4 Gbit/s |
| 16 B | 64 | **6.29 M** | 1.2 Gbit/s |
| 64 B | 64 | **6.11 M** | 3.5 Gbit/s |
| 256 B | 64 | **4.97 M** | 10.5 Gbit/s |
| 1,024 B | 64 | **2.51 M** | 20.7 Gbit/s |
| 4,096 B | 31 | **970 K** | 31.8 Gbit/s |
| 16,384 B | 7 | **240 K** | 31.5 Gbit/s |
| 65,535 B | 1 | **39 K** | 20.4 Gbit/s |

Small packets are CPU-bound at roughly 100 ns of server CPU per packet. Larger payloads become increasingly bandwidth/copy-bound. Measured goodput peaks around 4–16 KiB payloads.

### 2. Line-Rate Projection

| Payload | Measured wire-equivalent | Links filled |
|---:|---:|---|
| 0 B | 0.5 Gbit/s | Below 1 GbE |
| 16 B | 1.3 Gbit/s | 1 GbE |
| 64 B | 3.7 Gbit/s | 1 GbE |
| 256 B | 11.1 Gbit/s | 1, 10 GbE |
| 1,024 B | 22.0 Gbit/s | 1, 10 GbE |
| 4,096 B | 33.8 Gbit/s | 1, 10, 25 GbE |
| 16,384 B | 33.5 Gbit/s | 1, 10, 25 GbE |
| 65,535 B | 21.7 Gbit/s | 1, 10 GbE |

These are loopback-derived projections. A real NIC introduces DMA, interrupt and cache effects that this benchmark does not measure.

### 3. Connection Scaling

PUBLISH uses 64 B payloads and 64 packets per sequence. PING/PONG uses 16 outstanding requests per connection.

| Connections | PUBLISH packets/s | PING/PONG transactions/s |
|---:|---:|---:|
| 1 | 5.54 M | 728 K |
| 10 | 6.15 M | 794 K |
| 100 | 6.08 M | 725 K |
| 1,000 | 5.27 M | 765 K |
| 5,000 | 3.40 M | 427 K |
| 10,000 | 3.28 M | 298 K |

Throughput remains relatively flat up to around 1,000 connections, then declines as the working set grows. All connections remained healthy, with zero errors.

### 4. Pipelining Depth

100 connections, 64 B payload.

| PUBLISH packets per sequence | Packets/s |
|---:|---:|
| 1 | 144 K |
| 2 | 300 K |
| 4 | 561 K |
| 8 | 1.12 M |
| 16 | 2.25 M |
| 32 | 4.15 M |
| 64 | 5.75 M |
| 128 | 8.40 M |
| 256 | 11.58 M |

Pipelining amortizes per-wakeup and per-syscall costs. The highest measured PUBLISH rate was **11.58 M packets/s**.

### 5. Latency

Closed-loop PING/PONG, one outstanding request per connection.

| Connections | RTT p50 | p99 | p99.9 | Round trips/s |
|---:|---:|---:|---:|---:|
| 1 | 7.5 µs | 25.0 µs | 82.5 µs | 113 K |
| 10 | 67.5 µs | 148.5 µs | 428.5 µs | 148 K |
| 100 | 644 µs | 1.26 ms | 2.25 ms | 154 K |
| 1,000 | 7.66 ms | 12.62 ms | 14.20 ms | 131 K |
| 10,000 | 139.52 ms | 188.98 ms | 193.19 ms | 68 K |

Latency increases with connection count on the single shared CPU. Under a 1,000-connection PUBLISH flood, a quiet probe sees 12.05 ms p50 and 18.98 ms p99 RTT. This points to event-loop scheduling and delayed reply transmission as an optimization target.

### 6. Soak Test

60 seconds, 1,000 connections, 256 B payload, 16 packets per sequence.

| Metric | Result |
|---|---:|
| Mean throughput | **1.57 M packets/s** |
| One-second window range | 1.10–2.05 M |
| Coefficient of variation | 12.9% |
| RSS first → last | 17,996 → 17,996 KiB |
| FDs first → last | 1,005 → 1,005 |
| Errors | 0 |

Memory and file descriptors remained flat throughout the run.

### Benchmark Metric Definitions

Keep these metrics separate:

```text
PING/PONG throughput
    = completed application request/response transactions

PUBLISH packet throughput
    = confirmed PUBLISH packets in
      PUBLISH...PUBLISH -> PING -> PONG sequences

Connection concurrency
    = simultaneously established TCP connections

Latency
    = closed-loop PING -> PONG RTT

Slow-client resilience
    = ability to maintain many connections
      while data arrives incrementally
```

### Reproducing Benchmarks

```bash
make release tools
make bench
make plots

python3 tests/bench/bench.py payload --server velora --reps 3 --secs 3
python3 tests/bench/bench.py payload --server ref
python3 tests/bench/bench.py conns
python3 tests/bench/bench.py pipeline
python3 tests/bench/bench.py latency
python3 tests/bench/bench.py soak
```

Raise the file-descriptor limit for 10,000-connection runs:

```bash
ulimit -n 65536
```

---

## Findings

The test suite identified the following issues in the current implementation. These findings are documented and reproducible; fixes have not yet been applied.

| # | Finding | Severity |
|---:|---|---|
| 1 | Stalled, still-sending client causes a 100% CPU busy-spin | High |
| 2 | Half-close can discard received requests and queued replies | Medium |
| 3 | `EINTR` from `epoll_wait()` can terminate the server | Low–Medium |
| 4 | FD exhaustion can strand the accept backlog | Medium |
| 5 | Startup failure can exit with status 0 | Low |
| 6 | Replies are not sent inline | Performance |

### Finding 1: Busy-Spin on a Stalled Client

A client that continues sending but never reads replies can pin the reactor at 100% CPU. Memory remains bounded, but CPU usage and latency for other clients suffer.

**Cause:** When the write ring is full and a response is parked, the reactor continues to arm `EPOLLIN | EPOLLOUT`. The unread kernel receive buffer keeps `EPOLLIN` ready, causing repeated service attempts.

**Fix sketch:** While blocked on the write ring, monitor `EPOLLOUT` only. Restore `EPOLLIN` when the write ring drains.

Reproduce:

```bash
python3 tests/stress.py "spin"
```

### Finding 2: Half-Close Loses Data

When a client sends requests and then calls `shutdown(SHUT_WR)`, the server can discard requests already in the read ring and replies already queued in the write ring.

**Cause:** `recv() == 0` is treated as an immediate close.

**Fix sketch:** Record peer EOF, finish parsing buffered data, flush queued replies, then close.

Reproduce:

```bash
python3 tests/functional.py half-close
```

### Finding 3: `EINTR` Terminates the Server

An interrupted idle `epoll_wait()` can cause the main loop to exit, including when attaching or detaching a debugger.

**Cause:** `vr_reactor_wait()` maps `EINTR` to `VR_ERROR`.

**Fix sketch:** Retry on `EINTR` unless shutdown has been requested.

Reproduce:

```bash
python3 tests/functional.py SIGSTOP
```

### Finding 4: FD Exhaustion Strands the Accept Backlog

When `accept()` fails with `EMFILE`, the accept loop stops. Because the listener is edge-triggered, queued connections may not be announced again after descriptors become available.

**Fix sketch:** Keep a reserved spare FD to accept-and-close under `EMFILE`, or explicitly re-arm/retry the listener.

Reproduce:

```bash
python3 tests/stress.py "fd exhaustion"
```

### Finding 5: Startup Failure Exits 0

Starting a second instance while the port is occupied prints the bind error but returns status 0.

**Fix sketch:** Return non-zero when reactor bootstrap fails.

### Finding 6: Replies Are Not Sent Inline

After processing requests, the reactor queues responses and enables `EPOLLOUT`. The actual `send()` happens on the next event-loop pass.

This adds an extra event-loop pass and syscalls per response batch. Under a 1,000-connection flood, the quiet probe sees approximately 12 ms median RTT.

**Fix sketch:** Attempt `send()` immediately after enqueueing and arm `EPOLLOUT` only on `EAGAIN`. The expected gain has not yet been measured.

### Documented Behaviors, Not Bugs

- Packets before `CONNECT` are silently ignored.
- `PUBLISH` to an unopened stream is accepted.
- There is no idle timeout.
- A protocol violation closes the connection immediately.
- Stream ID 255 is never allocated.

---

## Repository Layout

```text
Velora/
├── include/
│   ├── shared/utilities.h
│   └── velora/
│       ├── common.h
│       ├── conn.h
│       ├── error.h
│       ├── logger.h
│       ├── net.h
│       ├── packet.h
│       ├── parser.h
│       ├── protocol.h
│       ├── reactor.h
│       └── socket_utils.h
├── src/
│   ├── conn/       conn.c  ring_buffer.c
│   ├── core/       error.c  logger.c
│   ├── event_loop/ reactor.c
│   ├── net/        socket_utils.c  tcp_server.c
│   ├── protocol/   packet.c  parser.c  protocol.c
│   ├── shared/     utilities.c
│   └── main.c
├── tests/
│   ├── run_all.sh
│   ├── mutation.py
│   ├── packet_view_test.c
│   ├── unit_core_test.c
│   ├── functional.py
│   ├── fuzz.py
│   ├── stress.py
│   ├── lib/
│   ├── bench/
│   ├── results/
│   └── *.sh
├── docs/benchmarks/
├── Makefile
├── LICENSE
└── README.md
```

---

## Build

```bash
make debug      # -DVR_DEBUG -g, verbose logging
make release    # -O3, logging compiled out
make asan       # ASan + UBSan + LSan server
make tools      # benchmark and test clients
make unit       # C unit tests under ASan + UBSan
```

Common compiler flags:

```text
-Wall -Wextra -Iinclude -pthread
```

## Run

```bash
make release
./build/velora
```

The server listens on `0.0.0.0:22409` (currently hard-coded).

Run tests:

```bash
make test
make test-asan
python3 tests/functional.py
python3 tests/fuzz.py --seed 7 --scale 2
```

The test suites start their own server on port 22409. Stop manually started servers before running them.

---

## Known Limitations

The current engine does not yet include:

```text
worker-thread runtime
MPSC queues
multicore reactor scaling
broker/pub-sub subsystem
RPC subsystem
general backpressure policies
memory pools / arenas
two-span (wrap-free) packet views
custom scheduler
kernel-bypass networking
AF_XDP / DPDK integration
multi-node routing
distributed state
production-grade observability
configurable port / limits
```

Protocol and data-path limitations:

```text
maximum ring capacity: 65536 bytes
maximum wire packet: 65543 bytes
PUBLISH produces no application response
STREAM_CLOSE has no acknowledgement type
wrapped payloads require one scratch-buffer copy
responses are heap-allocated per request
at most 255 live streams per connection
```

Testing limitations:

```text
no physical NIC testing; benchmarks use loopback
no multi-core server testing
soak test is 60 seconds, not hours
mutation testing covers 11 hand-picked bugs
no IPv6, TLS, or non-Linux coverage
```

The six findings above remain open.

---

## Development Direction

The current baseline is optimized incrementally:

```mermaid
flowchart LR
    A["Correct single-threaded baseline"]
    --> B["Bulk ring-buffer paths"]
    --> C["Zero-copy packet views"]
    --> D["Benchmark, profile, fix findings"]
    --> E["Multicore execution"]
    --> F["Backpressure policies + broker"]
    --> G["Zero-copy message pipeline"]
    --> H["Kernel-bypass experiments"]
```

The engineering loop:

```text
measure
  ↓
identify bottleneck
  ↓
change one subsystem
  ↓
regression test
  ↓
benchmark
  ↓
compare against baseline
```

`make test` is the regression gate. `make bench && make plots` regenerates the performance baseline. The known-issue checks track the remaining findings as they are fixed.

The single-threaded reactor remains the control implementation for future multicore and networking experiments.

## Status

**Current milestone: optimized single-threaded protocol/runtime baseline with zero-copy packet views, bounded backpressure, and a comprehensive regression, fuzz, stress, sanitizer and benchmark suite.**

```text
✓ non-blocking TCP
✓ edge-triggered epoll reactor
✓ stable per-connection state
✓ dynamic ring buffers
✓ direct kernel -> ring receive path
✓ zero-copy packet views (pinned ring payloads)
✓ bulk response enqueue path
✓ incremental packet FSM
✓ protocol FSM and finalized STREAM_CLOSE semantics
✓ 256-bit stream bookkeeping
✓ bounded write ring + parked-response backpressure
✓ per-wakeup read budget
✓ malformed packet rejection
✓ fragmented and pipelined packet handling
✓ 10,000-connection validation
✓ 1.7 M unit checks, functional, fuzz and stress suites
✓ 11/11 injected bugs caught
✓ clean ASan + UBSan + LSan runs
✓ throughput, scaling, pipeline, latency and soak benchmarks
✗ 5 correctness/robustness findings + 1 performance observation open
```

The next major step is to address the CPU-spin and reply-scheduling findings before introducing multicore execution.