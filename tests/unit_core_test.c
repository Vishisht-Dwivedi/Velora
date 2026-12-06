/*
 * unit_core_test.c -- in-process unit tests for the ring buffer, the socket
 * receive helper, packet (de)serialization and the protocol FSM.
 *
 * Complements tests/packet_view_test.c (which covers the parser/packet-view
 * contract). Built with ASan+UBSan by `make unit`.
 *
 *   A. ring buffer      : geometry, wrap, grow/reserve, 64 KiB uint16 edge,
 *                         randomized differential test against a flat model
 *   B. recv_ring_buf    : the recvmsg() two-iovec path, driven via socketpair
 *   C. packet codec     : round trip + guards
 *   D. protocol FSM     : every (state, packet type) transition, stream table
 */
#define _GNU_SOURCE
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include "velora/conn.h"
#include "velora/packet.h"
#include "velora/parser.h"
#include "velora/protocol.h"
#include "velora/socket_utils.h"

static int g_checks, g_failed, g_test_failed;

#define CHECK(cond)                                                              \
    do {                                                                         \
        g_checks++;                                                              \
        if (!(cond)) {                                                           \
            g_failed++; g_test_failed++;                                         \
            fprintf(stderr, "    CHECK FAILED %s:%d: %s\n", __FILE__, __LINE__, #cond); \
        }                                                                        \
    } while (0)

#define RUN(fn)                                                                  \
    do {                                                                         \
        g_test_failed = 0; fn();                                                 \
        printf("[%s] %s\n", g_test_failed ? "FAIL" : "PASS", #fn);               \
    } while (0)

/* ----------------------------------------------------------------- helpers */
static uint32_t rng_state = 0x1234567u;
static uint32_t rnd(void)
{
    rng_state ^= rng_state << 13; rng_state ^= rng_state >> 17; rng_state ^= rng_state << 5;
    return rng_state;
}

static vr_connection_ring_buf_t *new_ring(void)
{
    vr_connection_ring_buf_t *r = calloc(1, sizeof(*r));
    CHECK(r != NULL);
    CHECK(vr_conn_ring_buf_init(r) == VR_SUCCESS);
    return r;
}
static void free_ring(vr_connection_ring_buf_t *r) { free(r->data); free(r); }

/* append n bytes of pattern (seed+i) through the real write API */
static bool ring_put(vr_connection_ring_buf_t *r, const uint8_t *src, uint32_t n)
{
    if (vr_conn_ring_buf_free(r) < n) return false;
    while (n) {
        uint8_t *w = NULL;
        uint32_t span = vr_conn_ring_buf_contiguous_write(r, &w);
        if (span == 0) return false;
        if (span > n) span = n;
        memcpy(w, src, span);
        if (vr_conn_ring_buf_commit(r, span) != VR_SUCCESS) return false;
        src += span; n -= span;
    }
    return true;
}

/* ================================================================ A. ring */
static void test_ring_init_and_state(void)
{
    vr_connection_ring_buf_t *r = new_ring();
    CHECK(r->capacity == VR_CONNECTION_BUFFER_INITIAL_SIZE);
    CHECK(r->count == 0 && vr_conn_ring_buf_empty(r) && !vr_conn_ring_buf_full(r));
    CHECK(r->state == VR_CONN_RING_BUF_ACTIVE);
    CHECK(vr_conn_ring_buf_init(r) == VR_ERROR);        /* double init refused */
    CHECK(vr_conn_ring_buf_free(r) == r->capacity);
    free_ring(r);
}

static void test_ring_push_pop_fifo_and_full(void)
{
    vr_connection_ring_buf_t *r = new_ring();
    for (uint32_t i = 0; i < r->capacity; i++) CHECK(vr_conn_ring_buf_push(r, (uint8_t)i) == VR_SUCCESS);
    CHECK(vr_conn_ring_buf_full(r));
    CHECK(vr_conn_ring_buf_push(r, 0) == VR_ERROR);
    CHECK(r->state == VR_CONN_RING_BUF_FULL);
    for (uint32_t i = 0; i < 4096; i++) {
        uint8_t b; CHECK(vr_conn_ring_buf_pop(r, &b) == VR_SUCCESS); CHECK(b == (uint8_t)i);
    }
    uint8_t b; CHECK(vr_conn_ring_buf_pop(r, &b) == VR_ERROR);   /* empty */
    free_ring(r);
}

static void test_ring_commit_and_consume_bounds(void)
{
    vr_connection_ring_buf_t *r = new_ring();
    uint8_t *w; uint32_t span = vr_conn_ring_buf_contiguous_write(r, &w);
    CHECK(span == r->capacity);
    CHECK(vr_conn_ring_buf_commit(r, r->capacity + 1) == VR_ERROR);  /* overflow refused */
    CHECK(r->count == 0 && r->write_pos == 0);                       /* ...without side effects */
    CHECK(vr_conn_ring_buf_commit(r, 0) == VR_SUCCESS);
    CHECK(vr_conn_ring_buf_commit(r, r->capacity) == VR_SUCCESS);
    CHECK(vr_conn_ring_buf_full(r) && r->state == VR_CONN_RING_BUF_FULL);
    CHECK(vr_conn_ring_buf_contiguous_write(r, &w) == 0);            /* full: nothing writable */
    CHECK(vr_conn_ring_buf_consume(r, r->capacity + 1) == VR_ERROR);
    CHECK(vr_conn_ring_buf_consume(r, 10) == VR_SUCCESS);
    CHECK(r->state == VR_CONN_RING_BUF_ACTIVE);                      /* leaves FULL */
    CHECK(vr_conn_ring_buf_consume(r, r->capacity - 10) == VR_SUCCESS);
    CHECK(r->count == 0 && r->read_pos == 0 && r->write_pos == 0);   /* empty ring rewinds */
    free_ring(r);
}

static void test_ring_contiguous_geometry(void)
{
    vr_connection_ring_buf_t *r = new_ring();
    uint8_t blob[3000]; memset(blob, 0xA5, sizeof blob);
    uint8_t *p;
    CHECK(vr_conn_ring_buf_contiguous_read(r, &p) == 0);             /* empty */
    CHECK(ring_put(r, blob, 3000));
    CHECK(vr_conn_ring_buf_contiguous_read(r, &p) == 3000);
    CHECK(vr_conn_ring_buf_consume(r, 2900) == VR_SUCCESS);          /* read_pos=2900, count=100 */
    CHECK(ring_put(r, blob, 2000));                                  /* wraps: write_pos = 904 */
    CHECK(r->write_pos < r->read_pos);
    CHECK(vr_conn_ring_buf_contiguous_read(r, &p) == r->capacity - r->read_pos);
    uint8_t *w; uint32_t ws = vr_conn_ring_buf_contiguous_write(r, &w);
    CHECK(ws == (uint32_t)(r->read_pos - r->write_pos));                         /* writable up to read_pos */
    free_ring(r);
}

static void test_ring_peek_across_wrap_does_not_consume(void)
{
    vr_connection_ring_buf_t *r = new_ring();
    uint8_t seq[4096]; for (int i = 0; i < 4096; i++) seq[i] = (uint8_t)(i * 31 + 7);
    CHECK(ring_put(r, seq, 4000));
    CHECK(vr_conn_ring_buf_consume(r, 3990) == VR_SUCCESS);          /* 10 bytes left at 3990.. */
    CHECK(ring_put(r, seq + 4000, 90));                              /* wrap */
    uint8_t out[100];
    CHECK(vr_conn_ring_buf_peek_n(r, out, 100) == VR_SUCCESS);
    CHECK(memcmp(out, seq + 3990, 100) == 0);                        /* 10 old + 90 new, in order */
    CHECK(r->count == 100);                                          /* nothing consumed */
    CHECK(vr_conn_ring_buf_peek_n(r, out, 101) == VR_ERROR);
    CHECK(vr_conn_ring_buf_peek_n(r, NULL, 1) == VR_ERROR);
    CHECK(vr_conn_ring_buf_peek_n(r, out, 0) == VR_SUCCESS);
    free_ring(r);
}

static void test_ring_grow_preserves_wrapped_data_and_caps(void)
{
    vr_connection_ring_buf_t *r = new_ring();
    uint8_t seq[4096]; for (int i = 0; i < 4096; i++) seq[i] = (uint8_t)(i ^ (i >> 5));
    CHECK(ring_put(r, seq, 4096));
    CHECK(vr_conn_ring_buf_consume(r, 1500) == VR_SUCCESS);
    CHECK(ring_put(r, seq, 1000));                                   /* wrapped, full-ish */
    uint32_t before = r->count;
    uint8_t expect[4096]; memcpy(expect, seq + 1500, 4096 - 1500); memcpy(expect + 4096 - 1500, seq, 1000);
    CHECK(vr_conn_ring_buf_grow(r) == VR_SUCCESS);
    CHECK(r->capacity == 8192 && r->count == before && r->read_pos == 0 && r->write_pos == before);
    CHECK(memcmp(r->data, expect, before) == 0);                     /* order preserved */
    CHECK(vr_conn_ring_buf_grow(r) == VR_SUCCESS && r->capacity == 16384);
    CHECK(vr_conn_ring_buf_grow(r) == VR_SUCCESS && r->capacity == 32768);
    CHECK(vr_conn_ring_buf_grow(r) == VR_SUCCESS && r->capacity == VR_CONNECTION_BUFFER_MAX_SIZE);
    errno = 0;
    CHECK(vr_conn_ring_buf_grow(r) == VR_ERROR && errno == ENOMEM);  /* hard ceiling */
    CHECK(r->capacity == VR_CONNECTION_BUFFER_MAX_SIZE && r->count == before);
    free_ring(r);
}

static void test_ring_grow_from_unallocated(void)
{
    vr_connection_ring_buf_t r; memset(&r, 0, sizeof r);
    CHECK(vr_conn_ring_buf_grow(&r) == VR_SUCCESS);                  /* grow == init when empty */
    CHECK(r.capacity == VR_CONNECTION_BUFFER_INITIAL_SIZE);
    free(r.data);
    CHECK(vr_conn_ring_buf_grow(NULL) == VR_ERROR);
}

static void test_ring_reserve_grows_or_fails_cleanly(void)
{
    vr_connection_ring_buf_t r; memset(&r, 0, sizeof r);             /* UNALLOC */
    CHECK(vr_conn_ring_buf_reserve(&r, 100) == VR_SUCCESS);          /* lazy init */
    CHECK(r.capacity == 4096);
    CHECK(vr_conn_ring_buf_reserve(&r, 20000) == VR_SUCCESS);        /* 4096->8192->16384->32768 */
    CHECK(r.capacity == 32768);
    CHECK(vr_conn_ring_buf_reserve(&r, 65536) == VR_SUCCESS && r.capacity == 65536);
    uint8_t *blob = calloc(1, 65000); CHECK(ring_put(&r, blob, 65000)); free(blob);
    CHECK(vr_conn_ring_buf_reserve(&r, 1000) == VR_ERROR);           /* cannot fit, at ceiling */
    CHECK(r.count == 65000 && r.capacity == 65536);                  /* untouched on failure */
    CHECK(vr_conn_ring_buf_reserve(&r, 536) == VR_SUCCESS);          /* exactly fits */
    CHECK(vr_conn_ring_buf_reserve(NULL, 1) == VR_ERROR);
    free(r.data);
}

/* capacity 65536 is the case where uint16_t read_pos/write_pos are at their limit */
static void test_ring_max_capacity_positions(void)
{
    vr_connection_ring_buf_t r; memset(&r, 0, sizeof r);
    CHECK(vr_conn_ring_buf_reserve(&r, 65536) == VR_SUCCESS);
    uint8_t *pat = malloc(65536); for (int i = 0; i < 65536; i++) pat[i] = (uint8_t)(i * 13 + (i >> 8));
    for (int round = 0; round < 6; round++) {
        uint32_t shift = (round * 9973u) % 65536;                    /* start at a different offset each round */
        r.read_pos = r.write_pos = (uint16_t)shift; r.count = 0;
        CHECK(ring_put(&r, pat, 65536));                             /* fill to the brim, from any offset */
        CHECK(vr_conn_ring_buf_full(&r));
        uint8_t *chk = malloc(65536);
        CHECK(vr_conn_ring_buf_peek_n(&r, chk, 65536) == VR_SUCCESS);
        CHECK(memcmp(chk, pat, 65536) == 0);
        free(chk);
        uint32_t drained = 0;
        while (r.count) {                                            /* drain via the span API */
            uint8_t *p; uint32_t n = vr_conn_ring_buf_contiguous_read(&r, &p);
            CHECK(n > 0);
            CHECK(memcmp(p, pat + drained, n) == 0);
            CHECK(vr_conn_ring_buf_consume(&r, n) == VR_SUCCESS);
            drained += n;
        }
        CHECK(drained == 65536);
        CHECK(r.read_pos == 0 && r.write_pos == 0);
    }
    free(pat); free(r.data);
}

/* Randomised differential test: every operation is mirrored on a flat byte
 * model; contents must always agree. The workload alternates between
 * write-heavy phases (drives growth up to the 64 KiB ceiling and the
 * "reserve cannot fit" failure path) and drain-heavy phases (drives wrap). */
static void test_ring_differential_random_ops(void)
{
    vr_connection_ring_buf_t r; memset(&r, 0, sizeof r);
    CHECK(vr_conn_ring_buf_init(&r) == VR_SUCCESS);
    uint8_t *model = malloc(VR_CONNECTION_BUFFER_MAX_SIZE * 2); uint32_t mlen = 0;
    uint32_t seed_counter = 0, grows = 0, wraps = 0, refused = 0, max_cap = 0;
    for (int op = 0; op < 400000; op++) {
        bool fill_phase = (op / 25000) % 2 == 0;
        uint32_t k = rnd() % 100;
        uint32_t w_thresh = fill_phase ? 75 : 25, c_thresh = fill_phase ? 90 : 90;
        if (k < w_thresh) {                                          /* write */
            uint32_t n = rnd() % 3000;
            uint8_t *tmp = malloc(n ? n : 1);
            for (uint32_t i = 0; i < n; i++) tmp[i] = (uint8_t)(seed_counter++ * 2654435761u >> 24);
            uint32_t cap_before = r.capacity;
            bool fits_after_growth = (mlen + n <= VR_CONNECTION_BUFFER_MAX_SIZE);
            vr_result_t rr = vr_conn_ring_buf_reserve(&r, n);
            /* reserve must succeed exactly when the bytes can fit under the hard ceiling */
            CHECK((rr == VR_SUCCESS) == fits_after_growth);
            if (rr == VR_SUCCESS) {
                if (r.capacity > cap_before) grows++;
                CHECK(ring_put(&r, tmp, n)); memcpy(model + mlen, tmp, n); mlen += n;
            } else {
                refused++;                                           /* failure left the ring untouched */
                CHECK(r.count == mlen && r.capacity == cap_before);
            }
            free(tmp);
        } else if (k < c_thresh) {                                   /* consume */
            uint32_t n = mlen ? rnd() % (mlen + 1) : 0;
            CHECK(vr_conn_ring_buf_consume(&r, n) == VR_SUCCESS);
            memmove(model, model + n, mlen - n); mlen -= n;
        } else {                                                     /* peek whole contents */
            if (r.write_pos < r.read_pos && r.count) wraps++;
            uint8_t *chk = malloc(mlen ? mlen : 1);
            CHECK(vr_conn_ring_buf_peek_n(&r, chk, mlen) == VR_SUCCESS);
            CHECK(memcmp(chk, model, mlen) == 0);
            free(chk);
        }
        if (r.capacity > max_cap) max_cap = r.capacity;
        CHECK(r.count == mlen);
        if (g_test_failed) break;
    }
    CHECK(max_cap == VR_CONNECTION_BUFFER_MAX_SIZE);                 /* the ceiling was actually reached */
    CHECK(refused > 0 && wraps > 0 && grows > 0);                    /* and every path was exercised */
    printf("      differential: max cap=%u, %u growths, %u refused-at-ceiling, %u wrapped peeks\n",
           max_cap, grows, refused, wraps);
    free(model); free(r.data);
}

/* commit() must refuse anything beyond the free space even when the ring is partly full
 * (an empty ring cannot tell "> free space" from "> capacity"). */
static void test_ring_commit_rejects_overflow_when_partly_full(void)
{
    vr_connection_ring_buf_t *r = new_ring();
    uint8_t blob[1000]; memset(blob, 7, sizeof blob);
    CHECK(ring_put(r, blob, 1000));
    uint32_t free_space = vr_conn_ring_buf_free(r);
    CHECK(free_space == r->capacity - 1000);
    CHECK(vr_conn_ring_buf_commit(r, free_space + 1) == VR_ERROR);   /* one byte too many */
    CHECK(r->count == 1000);                                         /* ...and nothing changed */
    CHECK(vr_conn_ring_buf_commit(r, free_space) == VR_SUCCESS);     /* exactly the free space fits */
    CHECK(vr_conn_ring_buf_full(r));
    CHECK(vr_conn_ring_buf_commit(r, 1) == VR_ERROR);                /* full ring accepts nothing */
    free_ring(r);
}

/* ================================================== B. recv_ring_buf paths */
static void test_recv_ring_buf_two_iovec_wrap(void)
{
    int sv[2]; CHECK(socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0);
    vr_connection_ring_buf_t *r = new_ring();
    uint8_t filler[3500]; memset(filler, 1, sizeof filler);
    CHECK(ring_put(r, filler, 3500));
    CHECK(vr_conn_ring_buf_consume(r, 3400) == VR_SUCCESS);          /* read_pos=3400, write_pos=3500, count=100 */
    uint8_t in[2000]; for (int i = 0; i < 2000; i++) in[i] = (uint8_t)(i * 3 + 1);
    CHECK(write(sv[0], in, 2000) == 2000);
    ssize_t n = vr_socket_recv_ring_buf(sv[1], r, 0);                /* region1=596, region2 wraps to start */
    CHECK(n == 2000);
    CHECK(r->count == 2100 && r->write_pos == (3500 + 2000) % 4096);
    CHECK(r->write_pos < r->read_pos);                               /* really wrapped */
    uint8_t out[2100]; CHECK(vr_conn_ring_buf_peek_n(r, out, 2100) == VR_SUCCESS);
    CHECK(memcmp(out + 100, in, 2000) == 0);                         /* stream order intact across the seam */
    free_ring(r); close(sv[0]); close(sv[1]);
}

static void test_recv_ring_buf_single_region_and_full(void)
{
    int sv[2]; CHECK(socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0);
    vr_connection_ring_buf_t *r = new_ring();
    uint8_t filler[4000]; memset(filler, 9, sizeof filler);
    CHECK(ring_put(r, filler, 4000));
    CHECK(vr_conn_ring_buf_consume(r, 1000) == VR_SUCCESS);
    CHECK(ring_put(r, filler, 500));                                 /* write_pos wrapped: 404, read_pos 1000 */
    CHECK(r->write_pos < r->read_pos);
    uint8_t in[2000]; memset(in, 0x77, sizeof in);
    CHECK(write(sv[0], in, 2000) == 2000);
    ssize_t n = vr_socket_recv_ring_buf(sv[1], r, 0);                /* only (read_pos-write_pos)=596 fit */
    CHECK(n == 596 && vr_conn_ring_buf_full(r));
    errno = 0;
    CHECK(vr_socket_recv_ring_buf(sv[1], r, 0) == -1 && errno == ENOBUFS);   /* full -> ENOBUFS, not a read */
    CHECK(vr_conn_ring_buf_consume(r, 4096) == VR_SUCCESS);
    n = vr_socket_recv_ring_buf(sv[1], r, 0);
    CHECK(n == 2000 - 596);                                          /* the rest was still queued in the kernel */
    close(sv[0]);
    CHECK(vr_socket_recv_ring_buf(sv[1], r, 0) == 0);                /* orderly EOF reported as 0 */
    free_ring(r); close(sv[1]);
}

/* ============================================================= C. codec */
static void test_codec_roundtrip_and_guards(void)
{
    uint8_t b[2]; vr_encode_u16(b, 0x5789);
    CHECK(b[0] == 0x57 && b[1] == 0x89 && vr_decode_u16(b) == 0x5789);   /* network order, big endian */
    for (int i = 0; i < 20000; i++) {
        vr_packet_t p = {0};
        uint16_t len = (uint16_t)(rnd() % 300);
        uint8_t payload[300]; for (int j = 0; j < 300; j++) payload[j] = (uint8_t)rnd();
        p.header.magic = (uint16_t)rnd(); p.header.version = (uint8_t)rnd();
        p.header.type = (vr_packet_type_t)(rnd() % 256); p.header.stream_id = (uint8_t)rnd();
        p.header.flags = (uint8_t)rnd(); p.header.payload_len = len; p.payload = payload;
        uint8_t wire[VR_HDR_SIZE + 300]; memset(wire, 0xEE, sizeof wire);
        vr_packet_serialize(&p, wire);
        CHECK(wire[VR_HDR_SIZE + len] == 0xEE);                      /* no byte written past the packet */
        vr_packet_header_t h; vr_packet_header_deserialize(&h, wire);
        CHECK(h.magic == p.header.magic && h.version == p.header.version);
        CHECK((uint8_t)h.type == (uint8_t)p.header.type && h.stream_id == p.header.stream_id);
        CHECK(h.flags == p.header.flags && h.payload_len == len);
        CHECK(len == 0 || memcmp(wire + VR_HDR_SIZE, payload, len) == 0);
        if (g_test_failed) break;
    }
    uint8_t wire[16]; memset(wire, 0xEE, 16);
    vr_packet_t bad = {0}; bad.header.payload_len = 5; bad.payload = NULL;
    vr_packet_serialize(&bad, wire);                                 /* payload_len>0 with NULL payload */
    CHECK(wire[0] == 0xEE);                                          /* refused, wrote nothing */
    vr_packet_serialize(NULL, wire); vr_packet_serialize(&bad, NULL);  /* must not crash */
}

/* ================================================ E. parser header oracle */
/* A header is valid iff magic==0x5789 && version==1 && 1<=type<=9 && (flags & ~3)==0.
 * Sweep every magic value, then every type / flags / version byte, in-process. */
static bool parser_accepts(uint16_t magic, uint8_t version, uint8_t type, uint8_t flags)
{
    vr_connection_t *c = calloc(1, sizeof *c);
    CHECK(vr_conn_ring_buf_init(&c->read_buf) == VR_SUCCESS);
    uint8_t h[VR_HDR_SIZE];
    vr_encode_u16(h, magic); h[2] = version; h[3] = type; h[4] = 0; h[5] = flags; vr_encode_u16(h + 6, 0);
    CHECK(ring_put(&c->read_buf, h, sizeof h));
    vr_packet_view_t v;
    vr_result_t r = vr_parser_poll_view(&c->parser, c, &v);
    if (r == VR_SUCCESS) CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
    vr_parser_destroy(&c->parser);
    free(c->read_buf.data); free(c);
    return r == VR_SUCCESS;
}

static void test_parser_header_oracle_exhaustive(void)
{
    int wrong = 0;
    for (uint32_t m = 0; m <= 0xFFFF; m++)                          /* every magic */
        if (parser_accepts((uint16_t)m, VR_PROTOCOL_VERSION, VR_PKT_PING, 0) != (m == VR_MAGIC)) wrong++;
    for (int t = 0; t < 256; t++)                                   /* every type, incl. the 9/10 boundary */
        if (parser_accepts(VR_MAGIC, VR_PROTOCOL_VERSION, (uint8_t)t, 0) != (t >= 1 && t <= 9)) wrong++;
    for (int f = 0; f < 256; f++)                                   /* every flags byte */
        if (parser_accepts(VR_MAGIC, VR_PROTOCOL_VERSION, VR_PKT_PING, (uint8_t)f) != ((f & ~3) == 0)) wrong++;
    for (int v = 0; v < 256; v++)                                   /* every version */
        if (parser_accepts(VR_MAGIC, (uint8_t)v, VR_PKT_PING, 0) != (v == VR_PROTOCOL_VERSION)) wrong++;
    CHECK(wrong == 0);
    printf("      parser oracle: %d wrong verdicts over %d headers\n", wrong, 65536 + 3 * 256);
}

/* ========================================================== D. protocol */
static vr_connection_t *new_conn(vr_protocol_state_t st)
{
    vr_connection_t *c = calloc(1, sizeof *c);
    c->proto_state = st;
    return c;
}

/* returns malloc'd response (or NULL) */
static vr_packet_t *send_pkt(vr_connection_t *c, vr_packet_type_t t, uint8_t stream, uint8_t flags, size_t plen)
{
    static uint8_t pl[512];
    vr_packet_view_t v = {0};
    v.header.magic = VR_MAGIC; v.header.version = VR_PROTOCOL_VERSION; v.header.type = t;
    v.header.stream_id = stream; v.header.flags = flags; v.header.payload_len = (uint16_t)plen;
    v.payload = plen ? pl : NULL; v.payload_len = plen;
    return vr_protocol_handle_packet(c, &v);
}
static void drop(vr_packet_t *p) { if (p) { free(p->payload); free(p); } }

static bool is_reply(vr_packet_t *p, vr_packet_type_t t, int stream)
{
    bool ok = p && p->header.type == t && (stream < 0 || p->header.stream_id == stream)
              && p->header.magic == VR_MAGIC && p->header.version == VR_PROTOCOL_VERSION
              && p->header.flags == 0 && p->header.payload_len == 0 && p->payload == NULL;
    drop(p); return ok;
}

static void test_proto_null_args(void)
{
    vr_connection_t *c = new_conn(VR_PROTO_INIT);
    vr_packet_view_t v = {0};
    CHECK(vr_protocol_handle_packet(NULL, &v) == NULL);
    CHECK(vr_protocol_handle_packet(c, NULL) == NULL);
    free(c);
}

static void test_proto_init_state(void)
{
    for (int t = VR_PKT_CONNECT; t <= VR_PKT_ERROR; t++) {
        vr_connection_t *c = new_conn(VR_PROTO_INIT);
        vr_packet_t *r = send_pkt(c, (vr_packet_type_t)t, 5, 0, 0);
        if (t == VR_PKT_CONNECT) {
            CHECK(is_reply(r, VR_PKT_CONNECT_ACK, 0));
            CHECK(c->proto_state == VR_PROTO_ESTABILISHED);
            CHECK(c->active_streams == 1 && (c->streams_bitmap[0] & 1));    /* stream 0 open */
        } else {
            CHECK(r == NULL);                                                 /* ignored */
            CHECK(c->proto_state == VR_PROTO_INIT && c->active_streams == 0);
        }
        free(c);
    }
    vr_connection_t *c = new_conn(VR_PROTO_INIT);                             /* CONNECT carrying payload */
    CHECK(is_reply(send_pkt(c, VR_PKT_CONNECT, 0, VR_FLAG_COMPRESSED, 200), VR_PKT_CONNECT_ACK, 0));
    free(c);
}

static void test_proto_connecting_state(void)
{
    vr_connection_t *c = new_conn(VR_PROTO_CONNECTING);
    CHECK(send_pkt(c, VR_PKT_PING, 0, 0, 0) == NULL && c->proto_state == VR_PROTO_CONNECTING);
    CHECK(send_pkt(c, VR_PKT_CONNECT_ACK, 0, 0, 0) == NULL && c->proto_state == VR_PROTO_ESTABILISHED);
    free(c);
}

static void test_proto_closed_state_resets_to_init(void)
{
    vr_connection_t *c = new_conn(VR_PROTO_CLOSED);
    CHECK(send_pkt(c, VR_PKT_PING, 0, 0, 0) == NULL);
    CHECK(c->proto_state == VR_PROTO_INIT);                                   /* defensive reset */
    free(c);
}

static vr_connection_t *established(void)
{
    vr_connection_t *c = new_conn(VR_PROTO_INIT);
    drop(send_pkt(c, VR_PKT_CONNECT, 0, 0, 0));
    return c;
}

static void test_proto_established_matrix(void)
{
    vr_connection_t *c = established();
    for (int st = 0; st < 256; st += 51) {
        CHECK(is_reply(send_pkt(c, VR_PKT_PING, (uint8_t)st, 0, 0), VR_PKT_PONG, st));
        CHECK(is_reply(send_pkt(c, VR_PKT_PING, (uint8_t)st, VR_FLAG_ACK_REQ | VR_FLAG_COMPRESSED, 100), VR_PKT_PONG, st));
    }
    CHECK(send_pkt(c, VR_PKT_PUBLISH, 0, 0, 0) == NULL);
    CHECK(send_pkt(c, VR_PKT_PUBLISH, 99, 3, 400) == NULL);                   /* unopened stream: accepted */
    CHECK(send_pkt(c, VR_PKT_ERROR, 0, 0, 0) == NULL);                        /* client ERROR: swallowed */
    for (int t = VR_PKT_CONNECT; t <= VR_PKT_ERROR; t++) {                   /* types a client must never send */
        if (t == VR_PKT_CONNECT || t == VR_PKT_CONNECT_ACK || t == VR_PKT_PONG || t == VR_PKT_STREAM_OPEN_ACK)
            CHECK(is_reply(send_pkt(c, (vr_packet_type_t)t, 3, 0, 0), VR_PKT_ERROR, 3));
    }
    CHECK(c->proto_state == VR_PROTO_ESTABILISHED);
    CHECK(c->active_streams == 1);                                            /* none of that touched streams */
    free(c);
}

static void test_proto_streams_allocation_and_reuse(void)
{
    vr_connection_t *c = established();
    for (int i = 1; i <= 254; i++) {                                          /* ids 1..254, crossing bitmap words */
        vr_packet_t *r = send_pkt(c, VR_PKT_STREAM_OPEN, 0, 0, 0);
        CHECK(r && r->header.type == VR_PKT_STREAM_OPEN_ACK && r->header.stream_id == i);
        drop(r);
        CHECK(c->active_streams == i + 1);
    }
    CHECK(c->streams_bitmap[0] == ~0ULL && c->streams_bitmap[1] == ~0ULL && c->streams_bitmap[2] == ~0ULL);
    CHECK(c->streams_bitmap[3] == ((1ULL << 63) - 1));                        /* ids 192..254 set, 255 clear */
    CHECK(is_reply(send_pkt(c, VR_PKT_STREAM_OPEN, 0, 0, 0), VR_PKT_ERROR, -1));   /* 255 active: full */
    CHECK(c->active_streams == 255);
    CHECK(send_pkt(c, VR_PKT_STREAM_CLOSE, 64, 0, 0) == NULL);                /* word boundary id */
    CHECK(send_pkt(c, VR_PKT_STREAM_CLOSE, 63, 0, 0) == NULL);
    CHECK(c->active_streams == 253);
    CHECK(is_reply(send_pkt(c, VR_PKT_STREAM_OPEN, 0, 0, 0), VR_PKT_STREAM_OPEN_ACK, 63));  /* lowest first */
    CHECK(is_reply(send_pkt(c, VR_PKT_STREAM_OPEN, 0, 0, 0), VR_PKT_STREAM_OPEN_ACK, 64));
    free(c);
}

static void test_proto_stream_close_rules(void)
{
    vr_connection_t *c = established();
    CHECK(is_reply(send_pkt(c, VR_PKT_STREAM_CLOSE, 0, 0, 0), VR_PKT_ERROR, 0));      /* default stream is permanent */
    CHECK(is_reply(send_pkt(c, VR_PKT_STREAM_CLOSE, 17, 0, 0), VR_PKT_ERROR, 17));    /* never opened */
    CHECK(c->active_streams == 1);                                                    /* ERROR paths don't underflow */
    drop(send_pkt(c, VR_PKT_STREAM_OPEN, 0, 0, 0));
    CHECK(send_pkt(c, VR_PKT_STREAM_CLOSE, 1, 0, 0) == NULL);                         /* success: silent */
    CHECK(c->active_streams == 1 && (c->streams_bitmap[0] == 1));
    CHECK(is_reply(send_pkt(c, VR_PKT_STREAM_CLOSE, 1, 0, 0), VR_PKT_ERROR, 1));      /* double close */
    CHECK(c->proto_state == VR_PROTO_ESTABILISHED);                                   /* never reaches CLOSED */
    free(c);
}

static void test_proto_randomised_vs_model(void)
{
    /* tiny independent model: set of open stream ids */
    for (int round = 0; round < 50; round++) {
        vr_connection_t *c = established();
        bool open[256] = {0}; open[0] = true; int active = 1;
        for (int i = 0; i < 4000; i++) {
            uint32_t k = rnd() % 6; uint8_t st = (uint8_t)(rnd() % 12);
            if (k == 0) {                                                             /* OPEN */
                vr_packet_t *r = send_pkt(c, VR_PKT_STREAM_OPEN, st, 0, 0);
                if (active >= 255) { CHECK(r && r->header.type == VR_PKT_ERROR); }
                else {
                    int want = 0; while (open[want]) want++;
                    CHECK(r && r->header.type == VR_PKT_STREAM_OPEN_ACK && r->header.stream_id == want);
                    open[want] = true; active++;
                }
                drop(r);
            } else if (k == 1) {                                                      /* CLOSE */
                vr_packet_t *r = send_pkt(c, VR_PKT_STREAM_CLOSE, st, 0, 0);
                if (st == 0 || !open[st]) { CHECK(r && r->header.type == VR_PKT_ERROR); }
                else { CHECK(r == NULL); open[st] = false; active--; }
                drop(r);
            } else {
                CHECK(is_reply(send_pkt(c, VR_PKT_PING, st, 0, 0), VR_PKT_PONG, st));
            }
            CHECK(c->active_streams == active);
        }
        free(c);
    }
}

int main(void)
{
    printf("== A. ring buffer ==\n");
    RUN(test_ring_init_and_state);
    RUN(test_ring_push_pop_fifo_and_full);
    RUN(test_ring_commit_and_consume_bounds);
    RUN(test_ring_contiguous_geometry);
    RUN(test_ring_peek_across_wrap_does_not_consume);
    RUN(test_ring_grow_preserves_wrapped_data_and_caps);
    RUN(test_ring_grow_from_unallocated);
    RUN(test_ring_reserve_grows_or_fails_cleanly);
    RUN(test_ring_max_capacity_positions);
    RUN(test_ring_commit_rejects_overflow_when_partly_full);
    RUN(test_ring_differential_random_ops);
    printf("== B. socket receive into ring ==\n");
    RUN(test_recv_ring_buf_two_iovec_wrap);
    RUN(test_recv_ring_buf_single_region_and_full);
    printf("== C. packet codec ==\n");
    RUN(test_codec_roundtrip_and_guards);
    printf("== E. parser header oracle ==\n");
    RUN(test_parser_header_oracle_exhaustive);
    printf("== D. protocol FSM ==\n");
    RUN(test_proto_null_args);
    RUN(test_proto_init_state);
    RUN(test_proto_connecting_state);
    RUN(test_proto_closed_state_resets_to_init);
    RUN(test_proto_established_matrix);
    RUN(test_proto_streams_allocation_and_reuse);
    RUN(test_proto_stream_close_rules);
    RUN(test_proto_randomised_vs_model);
    printf("\n%d checks, %d failed\n", g_checks, g_failed);
    return g_failed ? 1 : 0;
}
