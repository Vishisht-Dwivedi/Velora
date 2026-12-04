# Velora packet-view refactor — realisation & contract (persistent notes)

Source of truth for intent: "Velora — Packet View & Ownership Refactor" implementation plan.

## The realisation
Do NOT redesign the architecture. The only waste is in the parser: after a
complete payload is in the per-connection receive ring it does
`malloc(payload_len); memcpy(...)`. Make storage ownership explicit and let the
parser expose a **non-owning `vr_packet_view_t`** over bytes that already exist.
No new allocator, no refcounting, no reactor rewrite, no protocol redesign.

## Types
| Type | Role |
|---|---|
| `vr_packet_t` | Owning packet; used to build/serialize responses (unchanged) |
| `vr_packet_view_t` | Non-owning view `{header, const uint8_t *payload, size_t payload_len}` |

## Lifetime contract (single-threaded synchronous reactor)
1. recv into the connection ring.
2. `vr_parser_poll_view()` finds a complete packet and returns a view.
3. Protocol handler consumes the view synchronously (read-only).
4. `vr_parser_release_view()` reclaims the storage — exactly once.
5. Parser proceeds to the next packet.

Invariant: storage is never overwritten, grown, freed or consumed while a view
is outstanding. A second `poll_view` while one is outstanding is an error.

## Phases
1. Establish abstraction (view type + contract)
2. Parser: `vr_parser_poll_view()`, zero-copy contiguous path, bounded wrap fallback
3. Protocol + reactor integration
4. Validate (regression, new tests, sanitizers, benchmarks)
5. Consolidate (remove owning parser path, document final contract)

## Out of scope
AF_XDP, mTCP, DPDK, custom allocators/arenas/pools, multithreading, MPSC,
refcounted ownership, new reactor, protocol redesign.

## Status: all five phases implemented
- Parser: `vr_parser_poll_view()` / `vr_parser_release_view()` / `vr_parser_destroy()`; old owning
  `vr_parser_poll()` removed.
- Ring: `vr_conn_ring_buf_pin()` / `_release_pinned()` / `_is_pinned()`; `consume`, `pop`, `grow`
  refuse while pinned.
- Protocol: `vr_protocol_handle_packet(conn, const vr_packet_view_t *)`.
- Reactor: poll_view -> handle -> release_view exactly once; response/backpressure path unchanged.
- Tests: `make unit` (ASan+UBSan, malloc counting) plus the existing shell suites.

## Design decisions worth remembering
- Header is consumed at validation, NOT with the payload: max frame = 8 + 65535 > 65536 ring cap,
  so waiting for header+payload together could never complete for near-max payloads.
- Wrapped payloads use a bounded fallback copy (parser-owned scratch, lazily allocated, reused).
  Fraction of wrapped payloads grows with payload_len / ring capacity; a two-span view is the
  follow-up if that matters.
- Known pre-existing, unrelated: tests/parser_walk.sh "full FSM walk" times out because protocol.c
  intentionally sends no reply to a successful STREAM_CLOSE while the test expects one.
