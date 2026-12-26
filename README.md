# Velora

**A small, fast networking engine in C, built to be the baseline for kernel-bypass experiments.**

Velora is an event-driven TCP server using Linux `epoll`, non-blocking sockets, per-connection ring buffers and a compact binary protocol. It runs one reactor per thread, and the threads share nothing on the data path.

## Where Velora is going

Today a machine often runs separate servers for HTTP, gRPC, GraphQL and streaming. The goal for Velora is **one engine you start once**: every application on the machine sends its packets to Velora, and Velora handles connections, delivery and streaming.

That is the destination, not what ships today.

| | Today | Goal |
|---|---|---|
| Accept many clients and speak Velora's binary protocol | Yes | Yes |
| Open and close streams on a connection | ID bookkeeping only | Real data streams |
| `PUBLISH` | Validated, then discarded | Delivered to subscribers |
| Application-to-application messaging | No | Routing and pub/sub |
| Request/response calls | `PING`/`PONG` only | A general request layer |
| Client libraries | No | Yes |
| Authentication and encryption | No | Required before use on untrusted networks |
| HTTP, gRPC or GraphQL clients | Not supported | Open design question: gateway, or Velora clients only |

## Current status

| Area | State |
|---|---|
| Transport | Non-blocking TCP, port `22409` |
| Event model | Edge-triggered `epoll`, one reactor per thread (`--threads N`, default 1) |
| Connection spread | `SO_REUSEPORT`, hashed by the kernel |
| Receive path | `recvmsg()` straight into a ring buffer, 64 KiB read budget per turn |
| Parsing | Incremental; packet views point into the ring (wrapped payloads are copied once) |
| Send path | Replies sent from a bounded write ring; `EPOLLOUT` only when needed |
| Backpressure | A full write ring parks the reply and pauses parsing |
| Scale tested | 10,000 concurrent connections |
| Kernel bypass | Not started |

## Quick start

Requires Linux, GCC and Make. Tests also need Python 3, and plots need `matplotlib`.

```bash
make release          # -O3 with LTO; logging compiled out
./build/velora        # single reactor
./build/velora --threads 2
```

> Plain `make` builds the **debug** server, which logs on the packet path. Use `make release` for any measurement.

The server listens on all interfaces with no authentication or TLS. Run it only on a trusted machine or behind a firewall.

## Architecture

```mermaid
flowchart TB
    MAIN["main.c: options, signals, threads"] --> R1["reactor thread 1"]
    MAIN --> RN["reactor thread N"]

    subgraph ONE["inside each reactor (nothing shared with other threads)"]
        L["SO_REUSEPORT listener"] --> C["connection manager"]
        E["epoll"] --> IO["read / write"]
        IO <--> RB["per-connection ring buffers"]
        RB --> P["parser"]
        P --> H["protocol handler"]
        H --> RB
    end

    R1 --> ONE
```

The threads share a stop flag, a shutdown `eventfd`, the process file-descriptor limit and the debug logger.

| Layer | Source | Job |
|---|---|---|
| Sockets | `src/net/` | Listener, accept, vectored receive, send |
| Event loop | `src/event_loop/` | Loop, events, I/O and reactor setup |
| Connections | `src/conn/` | Connection manager and ring buffers |
| Protocol | `src/protocol/` | Codec, parser and protocol state machine |

These layers are the starting point for kernel bypass. There is not yet a transport interface: the event loop and connections still use sockets and `epoll` directly.

## Protocol

An 8-byte header followed by up to 65,535 bytes of payload. Multi-byte fields are big-endian.

```text
+--------+---------+------+-----------+-------+-------------+
| magic  | version | type | stream_id | flags | payload_len |
| 2 B    | 1 B     | 1 B  | 1 B       | 1 B   | 2 B         |
+--------+---------+------+-----------+-------+-------------+
magic = 0x5789, version = 1
```

| Value | Type | Behavior on an established connection |
|---:|---|---|
| 1 | `CONNECT` | Before the handshake, replies `CONNECT_ACK`; afterwards, `ERROR` |
| 2 | `CONNECT_ACK` | `ERROR` if sent by a client |
| 3 | `PING` | Replies `PONG` with the same stream ID |
| 4 | `PONG` | `ERROR` if sent by a client |
| 5 | `STREAM_OPEN` | Allocates the lowest free ID and replies `STREAM_OPEN_ACK` |
| 6 | `STREAM_OPEN_ACK` | `ERROR` if sent by a client |
| 7 | `STREAM_CLOSE` | Silent on success; `ERROR` for stream 0 or an unopened stream |
| 8 | `PUBLISH` | Accepted without reply; stream ID is not validated |
| 9 | `ERROR` | Accepted without reply |

- Packets sent before `CONNECT` are ignored.
- Flags are `COMPRESSED` (1) and `ACK_REQ` (2). They are accepted but not acted on. Unknown bits close the connection.
- A bad magic number, version, type or flag closes the connection.
- Stream 0 is the default stream. IDs 1–254 can be opened; 255 is never allocated.

## Design notes

**Packet views.** The parser hands the handler a read-only view into the receive ring. A view is valid only until it is released, and the handler must not keep the payload pointer. Anything asynchronous, or on another thread, needs its own copy.

**Ring buffers.** They are allocated when first needed, start at 4 KiB and grow to at most 64 KiB.

**Backpressure.** Replies are not dropped when a client stops reading. Parsing pauses until there is room.

**File descriptors.** Each reactor keeps a spare descriptor so it can accept and close surplus clients at the limit. With several threads, one extra slot per thread is left unused.

## Testing

```bash
make test         # unit, functional, fuzz, script and stress tests
make test-asan    # AddressSanitizer and UBSan
make unit         # C unit tests only
make mutation     # inject deliberate bugs; the suite should catch them
```

Stop any running server first: the tests start their own on port 22409.

One stress check, the fd-exhaustion shed test, assumes a single accept queue. With several threads it can report connections as hanging when they were accepted normally.

## Benchmarks

Measured with the **single-threaded** server, before multicore was added.

| | |
|---|---|
| CPU | Intel i3-7020U @ 2.30 GHz (2 cores, 4 threads) |
| Software | Linux 7.3.9-arch1-1, GCC 16.2.1 |
| Setup | Server and load generator on the same machine, over loopback |

**Payload size** (100 connections, 64 packets per sequence unless the payload is too large for that):

| Payload | `PUBLISH` packets/s | Server CPU per packet |
|---:|---:|---:|
| 0 B | 5.76 M | 118 ns |
| 16 B | 4.81 M | 130 ns |
| 64 B | 4.90 M | 139 ns |

**Connections** (64 B `PUBLISH`; `PING`/`PONG` with requests in flight):

| Connections | `PUBLISH` packets/s | `PING`/`PONG` per second |
|---:|---:|---:|
| 1 | 1.79 M | 345 K |
| 100 | 5.37 M | 433 K |
| 1,000 | 4.82 M | 424 K |
| 10,000 | 3.30 M | 370 K |

**Pipelining** raises throughput from 94 K packets/s at depth 1 to 12.4 M at depth 256.

**Soak:** 60 s with 1,000 connections averaged 1.32 M packets/s with flat memory and descriptor counts, and no errors.

At 16–64 KiB payloads, Velora spends noticeably more CPU than the minimal reference server. Copying wrapped payloads is a known contributor.

Multicore throughput has **not been benchmarked yet**. These are loopback results, not NIC or line-rate measurements.

Graphs are in [`docs/benchmarks/`](docs/benchmarks/). Reproduce with `make bench && make plots`; raw results are written to `tests/results/`.

## Roadmap

1. **Multicore measurements**, with the load generator on separate hardware.
2. **Wrap-free receive buffers**, to remove the large-payload copy.
3. **A transport boundary**, so socket and bypass backends can share the protocol layers.
4. **AF_XDP experiments**, compared against this socket implementation. AF_XDP delivers raw frames, so this needs a userspace TCP stack or a different transport.
5. **Messaging:** real streams, routing, pub/sub and request/response.
6. **Usability and safety:** client libraries, configuration, authentication, encryption and observability.

## Known limitations

- Linux and IPv4 only.
- No TLS, authentication or idle timeout.
- The port and connection limits are compile-time values.
- A busy connection stays on the thread it was hashed to.
- No testing on a physical NIC.

## License

GPL-3.0. See [LICENSE](LICENSE).
