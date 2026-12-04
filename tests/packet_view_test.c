/*
 * packet_view_test.c -- unit tests for the zero-copy packet-view path.
 *
 * Covers:
 *   A. packet-view correctness   (header, payload ptr/len, zero-length, no allocation)
 *   B. ring-buffer correctness   (contiguous, wrapped payload, wrapped header, bursts,
 *                                 reclamation, no premature overwrite, max-size frame)
 *   C. ownership correctness     (exactly-once release, no double release, no use after
 *                                 release, EMPTY / ERROR behaviour, handler is read-only)
 *
 * Build + run with sanitizers:  make unit
 * (links with -Wl,--wrap=malloc so allocations can be counted)
 */
#define _GNU_SOURCE
#include "velora/conn.h"
#include "velora/parser.h"
#include "velora/protocol.h"
#include <sys/mman.h>
#include <unistd.h>

/* ---------------------------------------------------------------- harness */

static int g_checks = 0;
static int g_failed = 0;

#define CHECK(cond)                                                                   \
    do                                                                                \
    {                                                                                 \
        g_checks++;                                                                   \
        if (!(cond))                                                                  \
        {                                                                             \
            g_failed++;                                                               \
            fprintf(stderr, "    CHECK FAILED %s:%d: %s\n", __FILE__, __LINE__, #cond); \
        }                                                                             \
    } while (0)

#define RUN(fn)                                                  \
    do                                                           \
    {                                                            \
        int before = g_failed;                                   \
        fn();                                                    \
        printf("[%s] %s\n", (g_failed == before) ? "PASS" : "FAIL", #fn); \
    } while (0)

/* malloc counter (see --wrap=malloc in the Makefile `unit` target) */
static size_t g_mallocs = 0;
void *__real_malloc(size_t n);
void *__wrap_malloc(size_t n)
{
    g_mallocs++;
    return __real_malloc(n);
}

/* ---------------------------------------------------------------- helpers */

static vr_connection_t *new_conn(void)
{
    vr_connection_t *c = calloc(1, sizeof(*c));
    if (c == NULL)
        abort();
    if (vr_conn_ring_buf_init(&c->read_buf) != VR_SUCCESS)
        abort();
    c->parser.state = VR_PARSER_HEADER_WAIT;
    c->proto_state = VR_PROTO_INIT;
    return c;
}

static void free_conn(vr_connection_t *c)
{
    vr_parser_destroy(&c->parser);
    free(c->read_buf.data);
    free(c);
}

static void fill_pattern(uint8_t *buf, size_t n, unsigned seed)
{
    for (size_t i = 0; i < n; i++)
        buf[i] = (uint8_t)(seed * 31u + i * 7u + 1u);
}

/* Serialize a packet (header + payload) into out; returns total size. */
static size_t build_packet(uint8_t *out, uint8_t type, uint8_t stream, uint8_t flags,
                           const uint8_t *payload, uint16_t len)
{
    vr_packet_t p = {0};
    p.header.magic = VR_MAGIC;
    p.header.version = VR_PROTOCOL_VERSION;
    p.header.type = (vr_packet_type_t)type;
    p.header.stream_id = stream;
    p.header.flags = flags;
    p.header.payload_len = len;
    p.payload = (uint8_t *)payload;
    vr_packet_serialize(&p, out);
    return (size_t)VR_HDR_SIZE + len;
}

/* Append bytes to the ring through the public write API (handles physical wrap). */
static bool feed(vr_connection_t *c, const uint8_t *data, size_t len)
{
    while (len > 0)
    {
        uint8_t *dst = NULL;
        uint32_t room = vr_conn_ring_buf_contiguous_write(&c->read_buf, &dst);
        if (room == 0)
            return false;
        size_t n = (len < room) ? len : room;
        memcpy(dst, data, n);
        if (vr_conn_ring_buf_commit(&c->read_buf, (uint32_t)n) != VR_SUCCESS)
            return false;
        data += n;
        len -= n;
    }
    return true;
}

/*
 * Park the ring's read_pos at `off` while leaving exactly one pending byte in the ring
 * (the first byte of the NEXT packet, 0x57), so the ring does not reset to 0 when emptied.
 * Works by feeding+parsing+releasing a filler PUBLISH packet of total size `off`.
 * Afterwards the caller must feed the target packet WITHOUT its first byte.
 */
static void prime_ring_at(vr_connection_t *c, uint32_t off)
{
    uint8_t filler[VR_CONNECTION_BUFFER_MAX_SIZE];
    uint8_t payload[VR_CONNECTION_BUFFER_MAX_SIZE];
    CHECK(off >= VR_HDR_SIZE);
    fill_pattern(payload, off - VR_HDR_SIZE, 99);
    size_t n = build_packet(filler, VR_PKT_PUBLISH, 0, 0, payload, (uint16_t)(off - VR_HDR_SIZE));
    CHECK(n == off);
    CHECK(feed(c, filler, n));
    uint8_t first = 0x57;
    CHECK(feed(c, &first, 1));

    vr_packet_view_t v;
    CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_SUCCESS);
    CHECK(v.payload_len == off - VR_HDR_SIZE);
    CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
    CHECK(c->read_buf.read_pos == off % c->read_buf.capacity);
    CHECK(vr_conn_ring_buf_size(&c->read_buf) == 1);
}

static bool in_ring(const vr_connection_t *c, const uint8_t *p)
{
    return p >= c->read_buf.data && p < c->read_buf.data + c->read_buf.capacity;
}

/* ================================================================ A. view */

static void test_contiguous_view_fields_and_zero_copy(void)
{
    vr_connection_t *c = new_conn();
    uint8_t payload[100], pkt[VR_HDR_SIZE + 100];
    fill_pattern(payload, sizeof(payload), 1);
    size_t n = build_packet(pkt, VR_PKT_PUBLISH, 7, VR_FLAG_ACK_REQ, payload, sizeof(payload));
    CHECK(feed(c, pkt, n));

    vr_packet_view_t v;
    size_t before = g_mallocs;
    vr_result_t r = vr_parser_poll_view(&c->parser, c, &v);
    size_t allocs = g_mallocs - before;

    CHECK(r == VR_SUCCESS);
    CHECK(allocs == 0);                         /* no payload allocation on the contiguous path */
    CHECK(c->parser.wrap_scratch == NULL);      /* scratch never touched */
    CHECK(v.header.magic == VR_MAGIC);
    CHECK(v.header.version == VR_PROTOCOL_VERSION);
    CHECK(v.header.type == VR_PKT_PUBLISH);
    CHECK(v.header.stream_id == 7);
    CHECK(v.header.flags == VR_FLAG_ACK_REQ);
    CHECK(v.header.payload_len == 100);
    CHECK(v.payload_len == 100);
    CHECK(v.payload != NULL);
    CHECK(in_ring(c, v.payload));               /* points INTO the ring: zero copy */
    CHECK(v.payload == &c->read_buf.data[c->read_buf.read_pos]);
    CHECK(memcmp(v.payload, payload, 100) == 0);
    CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
    free_conn(c);
}

static void test_zero_length_payload(void)
{
    vr_connection_t *c = new_conn();
    uint8_t pkt[VR_HDR_SIZE];
    size_t n = build_packet(pkt, VR_PKT_PING, 3, 0, NULL, 0);
    CHECK(feed(c, pkt, n));

    vr_packet_view_t v;
    size_t before = g_mallocs;
    CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_SUCCESS);
    CHECK(g_mallocs == before);
    CHECK(v.header.type == VR_PKT_PING);
    CHECK(v.header.stream_id == 3);
    CHECK(v.payload == NULL);
    CHECK(v.payload_len == 0);
    CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
    CHECK(vr_conn_ring_buf_empty(&c->read_buf));
    free_conn(c);
}

/* ====================================================== B. ring correctness */

/* Feed one target packet with the ring primed at `off`; check header+payload bytes. */
static vr_connection_t *wrap_setup(uint32_t off, uint16_t plen, uint8_t *payload_out, vr_packet_view_t *v)
{
    vr_connection_t *c = new_conn();
    prime_ring_at(c, off);
    uint8_t pkt[VR_HDR_SIZE + 4096];
    fill_pattern(payload_out, plen, 5);
    size_t n = build_packet(pkt, VR_PKT_PUBLISH, 9, VR_FLAG_COMPRESSED, payload_out, plen);
    CHECK(pkt[0] == 0x57);
    CHECK(feed(c, pkt + 1, n - 1)); /* first byte is already in the ring */
    CHECK(vr_parser_poll_view(&c->parser, c, v) == VR_SUCCESS);
    CHECK(v->header.type == VR_PKT_PUBLISH);
    CHECK(v->header.stream_id == 9);
    CHECK(v->header.flags == VR_FLAG_COMPRESSED);
    CHECK(v->header.payload_len == plen);
    CHECK(v->payload_len == plen);
    return c;
}

static void test_payload_crossing_ring_boundary(void)
{
    uint8_t payload[40];
    vr_packet_view_t v;
    uint32_t cap = VR_CONNECTION_BUFFER_INITIAL_SIZE;
    /* header contiguous, payload starts 12 bytes before the end -> 28 wrapped */
    vr_connection_t *c = wrap_setup(cap - 20, sizeof(payload), payload, &v);
    CHECK(c->parser.wrap_scratch != NULL);
    CHECK(v.payload == c->parser.wrap_scratch);     /* bounded fallback copy */
    CHECK(!in_ring(c, v.payload));
    CHECK(memcmp(v.payload, payload, sizeof(payload)) == 0);
    CHECK(vr_conn_ring_buf_is_pinned(&c->read_buf));
    CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
    CHECK(vr_conn_ring_buf_empty(&c->read_buf));
    free_conn(c);
}

static void test_header_crossing_ring_boundary(void)
{
    uint8_t payload[40];
    vr_packet_view_t v;
    uint32_t cap = VR_CONNECTION_BUFFER_INITIAL_SIZE;
    /* 4 header bytes before the physical end, 4 after; payload then contiguous at the start */
    vr_connection_t *c = wrap_setup(cap - 4, sizeof(payload), payload, &v);
    CHECK(memcmp(v.payload, payload, sizeof(payload)) == 0);
    CHECK(in_ring(c, v.payload));                   /* payload itself did not wrap -> zero copy */
    CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
    CHECK(vr_conn_ring_buf_empty(&c->read_buf));
    free_conn(c);
}

static void test_boundary_edge_offsets(void)
{
    /* every alignment around the physical end, header and payload sizes mixed */
    uint32_t cap = VR_CONNECTION_BUFFER_INITIAL_SIZE;
    for (uint32_t back = 1; back <= 60; back++)
    {
        for (uint16_t plen = 0; plen <= 33; plen += 11)
        {
            uint8_t payload[40];
            vr_packet_view_t v;
            vr_connection_t *c = wrap_setup(cap - back, plen, payload, &v);
            CHECK(v.payload_len == plen);
            if (plen > 0)
                CHECK(memcmp(v.payload, payload, plen) == 0);
            else
                CHECK(v.payload == NULL);
            CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
            CHECK(vr_conn_ring_buf_empty(&c->read_buf));
            free_conn(c);
        }
    }
}

static void test_scratch_reused_across_wrapped_packets(void)
{
    /* Two wrapped packets of the same size on ONE connection: the first allocates the scratch
     * buffer, the second reuses it (no further allocation). */
    uint32_t cap = VR_CONNECTION_BUFFER_INITIAL_SIZE;
    vr_connection_t *c = new_conn();
    uint8_t payload[40], pkt[VR_HDR_SIZE + 40];
    for (int round = 0; round < 2; round++)
    {
        prime_ring_at(c, cap - 20);   /* payload will start 12 bytes before the physical end */
        fill_pattern(payload, sizeof(payload), 6 + (unsigned)round);
        size_t n = build_packet(pkt, VR_PKT_PUBLISH, 0, 0, payload, sizeof(payload));
        CHECK(feed(c, pkt + 1, n - 1));

        vr_packet_view_t v;
        size_t before = g_mallocs;
        CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_SUCCESS);
        size_t allocs = g_mallocs - before;
        CHECK(allocs == (round == 0 ? 1u : 0u));
        CHECK(v.payload == c->parser.wrap_scratch);
        CHECK(memcmp(v.payload, payload, sizeof(payload)) == 0);
        CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
        CHECK(vr_conn_ring_buf_empty(&c->read_buf));   /* empty ring resets positions for the next round */
    }
    free_conn(c);
}

static void test_multiple_packets_in_one_burst(void)
{
    vr_connection_t *c = new_conn();
    enum { N = 20 };
    uint8_t burst[4096];
    size_t total = 0;
    uint16_t lens[N];
    for (int i = 0; i < N; i++)
    {
        uint8_t payload[200];
        lens[i] = (uint16_t)((i * 13) % 150);
        fill_pattern(payload, lens[i], (unsigned)i);
        total += build_packet(burst + total, (i % 2) ? VR_PKT_PUBLISH : VR_PKT_PING, (uint8_t)i, 0, payload, lens[i]);
    }
    CHECK(total < sizeof(burst));
    CHECK(feed(c, burst, total));
    for (int i = 0; i < N; i++)
    {
        uint8_t payload[200];
        fill_pattern(payload, lens[i], (unsigned)i);
        vr_packet_view_t v;
        CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_SUCCESS);
        CHECK(v.header.stream_id == i);
        CHECK(v.payload_len == lens[i]);
        if (lens[i] > 0)
            CHECK(memcmp(v.payload, payload, lens[i]) == 0);
        CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
    }
    vr_packet_view_t v;
    CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_EMPTY);
    CHECK(vr_conn_ring_buf_empty(&c->read_buf));
    free_conn(c);
}

static void test_reclamation_is_exact(void)
{
    vr_connection_t *c = new_conn();
    uint8_t p1[64], p2[64], pkt[VR_HDR_SIZE + 64];
    fill_pattern(p1, 64, 1);
    fill_pattern(p2, 64, 2);
    size_t n = build_packet(pkt, VR_PKT_PUBLISH, 1, 0, p1, 64);
    CHECK(feed(c, pkt, n));
    n = build_packet(pkt, VR_PKT_PUBLISH, 2, 0, p2, 64);
    CHECK(feed(c, pkt, n));
    CHECK(vr_conn_ring_buf_size(&c->read_buf) == 2 * (VR_HDR_SIZE + 64));

    vr_packet_view_t v;
    CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_SUCCESS);
    /* header consumed, payload still held (pinned) while the view is out */
    CHECK(vr_conn_ring_buf_size(&c->read_buf) == (VR_HDR_SIZE + 64) + 64);
    CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
    CHECK(vr_conn_ring_buf_size(&c->read_buf) == VR_HDR_SIZE + 64);   /* exactly packet 1 reclaimed */
    CHECK(!vr_conn_ring_buf_is_pinned(&c->read_buf));

    CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_SUCCESS);
    CHECK(v.header.stream_id == 2);
    CHECK(memcmp(v.payload, p2, 64) == 0);                            /* packet 2 intact */
    CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
    CHECK(vr_conn_ring_buf_empty(&c->read_buf));
    free_conn(c);
}

static void test_no_premature_overwrite_or_consume_while_outstanding(void)
{
    vr_connection_t *c = new_conn();
    uint8_t payload[200], pkt[VR_HDR_SIZE + 200];
    fill_pattern(payload, sizeof(payload), 3);
    size_t n = build_packet(pkt, VR_PKT_PUBLISH, 0, 0, payload, sizeof(payload));
    CHECK(feed(c, pkt, n));

    vr_packet_view_t v;
    CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_SUCCESS);
    uint8_t *data_before = c->read_buf.data;
    uint32_t cap_before = c->read_buf.capacity;
    uint32_t count_before = c->read_buf.count;

    /* every reclaim/relocate operation is refused while the view is outstanding */
    uint8_t scratch_byte;
    CHECK(vr_conn_ring_buf_consume(&c->read_buf, 1) == VR_ERROR);
    CHECK(vr_conn_ring_buf_pop(&c->read_buf, &scratch_byte) == VR_ERROR);
    CHECK(vr_conn_ring_buf_grow(&c->read_buf) == VR_ERROR);
    CHECK(c->read_buf.data == data_before);
    CHECK(c->read_buf.capacity == cap_before);
    CHECK(c->read_buf.count == count_before);

    /* flood the ring with new bytes until it is completely full: the pinned payload must survive */
    uint8_t junk[512];
    memset(junk, 0xEE, sizeof(junk));
    while (feed(c, junk, sizeof(junk))) {}
    uint8_t one = 0xEE;
    while (feed(c, &one, 1)) {}
    CHECK(vr_conn_ring_buf_full(&c->read_buf));
    CHECK(memcmp(v.payload, payload, sizeof(payload)) == 0);

    /* releasing reclaims exactly the pinned payload and nothing else */
    CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
    CHECK(vr_conn_ring_buf_size(&c->read_buf) == cap_before - sizeof(payload));
    /* guards are lifted again */
    CHECK(vr_conn_ring_buf_consume(&c->read_buf, 1) == VR_SUCCESS);
    free_conn(c);
}

static void test_stress_random_fragmentation_all_alignments(void)
{
    vr_connection_t *c = new_conn();
    uint32_t rng = 12345;
#define NEXT() (rng = rng * 1664525u + 1013904223u, rng >> 8)
    enum { PACKETS = 3000 };
    size_t wrapped = 0, zero_copy = 0;
    uint32_t produced = 0, consumed = 0;

    uint8_t cur[VR_HDR_SIZE + 800];
    size_t cur_len = 0, cur_off = 0;

    while (consumed < PACKETS)
    {
        /* produce: feed a random-sized chunk of the packet stream */
        if (produced < PACKETS || cur_off < cur_len)
        {
            if (cur_off == cur_len && produced < PACKETS)
            {
                uint16_t plen = (uint16_t)(NEXT() % 700);
                if (produced % 7 == 0) plen = 0;
                uint8_t payload[800];
                fill_pattern(payload, plen, produced);
                cur_len = build_packet(cur, (produced % 3) ? VR_PKT_PUBLISH : VR_PKT_PING,
                                       (uint8_t)produced, (uint8_t)(produced & 3), payload, plen);
                cur_off = 0;
                produced++;
            }
            size_t chunk = 1 + NEXT() % 1500;
            if (chunk > cur_len - cur_off) chunk = cur_len - cur_off;
            uint32_t room = vr_conn_ring_buf_free(&c->read_buf);
            if (chunk > room) chunk = room;
            if (chunk > 0)
            {
                CHECK(feed(c, cur + cur_off, chunk));
                cur_off += chunk;
            }
        }
        /* Consume complete packets, but keep a random backlog in the ring while the producer is
         * still running. An emptied ring resets read_pos to 0, so draining fully every round would
         * never let the ring wrap and the wrap path would go untested. */
        bool producer_done = (produced == PACKETS && cur_off == cur_len);
        uint32_t low_water = 300 + NEXT() % 2200;
        while (true)
        {
            if (!producer_done && vr_conn_ring_buf_size(&c->read_buf) < low_water)
                break;
            vr_packet_view_t v;
            vr_result_t r = vr_parser_poll_view(&c->parser, c, &v);
            if (r == VR_EMPTY)
                break;
            CHECK(r == VR_SUCCESS);
            if (r != VR_SUCCESS)
                goto done;
            uint32_t idx = consumed;
            uint16_t plen = v.header.payload_len;
            uint8_t expect[800];
            fill_pattern(expect, plen, idx);
            CHECK(v.header.type == ((idx % 3) ? VR_PKT_PUBLISH : VR_PKT_PING));
            CHECK(v.header.stream_id == (uint8_t)idx);
            CHECK(v.header.flags == (uint8_t)(idx & 3));
            CHECK(v.payload_len == plen);
            if (plen > 0)
            {
                CHECK(memcmp(v.payload, expect, plen) == 0);
                if (in_ring(c, v.payload)) zero_copy++; else wrapped++;
            }
            CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
            consumed++;
        }
    }
done:
    CHECK(consumed == PACKETS);
    CHECK(wrapped > 0);      /* the wrap fallback really was exercised */
    CHECK(zero_copy > 0);    /* and so was the zero-copy path */
    printf("      stress: %zu zero-copy payloads, %zu wrapped (scratch) payloads\n", zero_copy, wrapped);
    free_conn(c);
#undef NEXT
}

static void test_max_payload_never_stalls(void)
{
    /* A max frame is 8 + 65535 bytes but the ring caps at 65536. Waiting for header+payload
     * together could never complete; the parser must still deliver it. */
    vr_connection_t *c = new_conn();
    while (c->read_buf.capacity < VR_CONNECTION_BUFFER_MAX_SIZE)
        CHECK(vr_conn_ring_buf_grow(&c->read_buf) == VR_SUCCESS);
    CHECK(c->read_buf.capacity == VR_CONNECTION_BUFFER_MAX_SIZE);

    static uint8_t payload[65535];
    static uint8_t pkt[VR_HDR_SIZE + 65535];
    fill_pattern(payload, sizeof(payload), 8);
    size_t n = build_packet(pkt, VR_PKT_PUBLISH, 1, 0, payload, 65535);
    CHECK(feed(c, pkt, VR_HDR_SIZE));
    vr_packet_view_t v;
    CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_EMPTY);         /* header taken, payload pending */
    CHECK(feed(c, pkt + VR_HDR_SIZE, n - VR_HDR_SIZE));
    CHECK(vr_conn_ring_buf_full(&c->read_buf) || vr_conn_ring_buf_size(&c->read_buf) == 65535);
    CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_SUCCESS);
    CHECK(v.payload_len == 65535);
    CHECK(memcmp(v.payload, payload, 65535) == 0);
    CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
    CHECK(vr_conn_ring_buf_empty(&c->read_buf));
    free_conn(c);
}

/* ================================================== C. ownership correctness */

static void test_second_poll_while_outstanding_is_refused(void)
{
    vr_connection_t *c = new_conn();
    uint8_t pkt[VR_HDR_SIZE * 2];
    size_t n = build_packet(pkt, VR_PKT_PING, 1, 0, NULL, 0);
    n += build_packet(pkt + n, VR_PKT_PING, 2, 0, NULL, 0);
    CHECK(feed(c, pkt, n));

    vr_packet_view_t v1, v2;
    CHECK(vr_parser_poll_view(&c->parser, c, &v1) == VR_SUCCESS);
    CHECK(vr_parser_poll_view(&c->parser, c, &v2) == VR_ERROR);
    CHECK(v2.payload == NULL && v2.payload_len == 0);                  /* out zeroed on error */
    CHECK(v1.header.stream_id == 1);                                   /* first view untouched */
    CHECK(vr_parser_release_view(&c->parser, c, &v1) == VR_SUCCESS);
    CHECK(vr_parser_poll_view(&c->parser, c, &v2) == VR_SUCCESS);
    CHECK(v2.header.stream_id == 2);
    CHECK(vr_parser_release_view(&c->parser, c, &v2) == VR_SUCCESS);
    free_conn(c);
}

static void test_double_release_does_not_double_consume(void)
{
    vr_connection_t *c = new_conn();
    uint8_t payload[32], pkt[VR_HDR_SIZE + 32];
    fill_pattern(payload, 32, 4);
    size_t n = build_packet(pkt, VR_PKT_PUBLISH, 1, 0, payload, 32);
    CHECK(feed(c, pkt, n));
    CHECK(feed(c, pkt, n));                                            /* two identical packets */

    vr_packet_view_t v;
    CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_SUCCESS);
    vr_packet_view_t stale = v;                                        /* keep a copy of the view */
    CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
    uint32_t count_after_first = vr_conn_ring_buf_size(&c->read_buf);

    CHECK(vr_parser_release_view(&c->parser, c, &stale) == VR_ERROR);  /* nothing outstanding */
    CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_ERROR);
    CHECK(vr_conn_ring_buf_size(&c->read_buf) == count_after_first);   /* ring untouched */

    CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_SUCCESS);       /* second packet still intact */
    CHECK(memcmp(v.payload, payload, 32) == 0);
    CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
    CHECK(vr_conn_ring_buf_empty(&c->read_buf));
    free_conn(c);
}

static void test_release_wrong_view_or_no_view(void)
{
    vr_connection_t *c = new_conn();
    vr_packet_view_t none = {0};
    CHECK(vr_parser_release_view(&c->parser, c, &none) == VR_ERROR);   /* nothing outstanding */

    uint8_t payload[16], pkt[VR_HDR_SIZE + 16];
    fill_pattern(payload, 16, 2);
    size_t n = build_packet(pkt, VR_PKT_PUBLISH, 0, 0, payload, 16);
    CHECK(feed(c, pkt, n));
    vr_packet_view_t v;
    CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_SUCCESS);

    vr_packet_view_t forged = v;
    forged.payload_len = 15;
    CHECK(vr_parser_release_view(&c->parser, c, &forged) == VR_ERROR); /* not the outstanding view */
    CHECK(vr_conn_ring_buf_is_pinned(&c->read_buf));                   /* still pinned, no side effects */
    CHECK(memcmp(v.payload, payload, 16) == 0);
    CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
    free_conn(c);
}

static void test_view_is_cleared_after_release(void)
{
    vr_connection_t *c = new_conn();
    uint8_t payload[8], pkt[VR_HDR_SIZE + 8];
    fill_pattern(payload, 8, 1);
    size_t n = build_packet(pkt, VR_PKT_PUBLISH, 5, 0, payload, 8);
    CHECK(feed(c, pkt, n));
    vr_packet_view_t v;
    CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_SUCCESS);
    CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
    CHECK(v.payload == NULL);                                          /* no dangling pointer left behind */
    CHECK(v.payload_len == 0);
    CHECK(v.header.stream_id == 0);
    free_conn(c);
}

static void test_empty_results_leave_nothing_outstanding(void)
{
    vr_connection_t *c = new_conn();
    uint8_t payload[50], pkt[VR_HDR_SIZE + 50];
    fill_pattern(payload, 50, 9);
    build_packet(pkt, VR_PKT_PUBLISH, 4, 0, payload, 50);

    vr_packet_view_t v;
    memset(&v, 0xAB, sizeof(v));                                       /* poison: must be cleared */
    CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_EMPTY);         /* nothing at all */
    CHECK(v.payload == NULL && v.payload_len == 0);

    CHECK(feed(c, pkt, 5));                                            /* partial header */
    CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_EMPTY);
    CHECK(!vr_conn_ring_buf_is_pinned(&c->read_buf));
    CHECK(vr_conn_ring_buf_size(&c->read_buf) == 5);                   /* nothing consumed yet */

    CHECK(feed(c, pkt + 5, VR_HDR_SIZE - 5 + 10));                     /* header done, partial payload */
    CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_EMPTY);
    CHECK(!vr_conn_ring_buf_is_pinned(&c->read_buf));
    CHECK(c->parser.state == VR_PARSER_PAYLOAD_WAIT);

    CHECK(feed(c, pkt + VR_HDR_SIZE + 10, 40));                        /* rest of payload */
    CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_SUCCESS);
    CHECK(memcmp(v.payload, payload, 50) == 0);
    CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
    free_conn(c);
}

static void test_byte_at_a_time_delivery(void)
{
    vr_connection_t *c = new_conn();
    uint8_t payload[90], pkt[VR_HDR_SIZE + 90];
    fill_pattern(payload, 90, 11);
    size_t n = build_packet(pkt, VR_PKT_PUBLISH, 2, 0, payload, 90);
    vr_packet_view_t v;
    for (size_t i = 0; i < n; i++)
    {
        CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_EMPTY);
        CHECK(feed(c, &pkt[i], 1));
    }
    CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_SUCCESS);
    CHECK(memcmp(v.payload, payload, 90) == 0);
    CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
    free_conn(c);
}

static void test_invalid_headers_error_and_leave_nothing_outstanding(void)
{
    struct { const char *name; uint16_t magic; uint8_t version, type, flags; } bad[] = {
        { "bad magic",   0xBEEF,    VR_PROTOCOL_VERSION, VR_PKT_PING, 0 },
        { "bad version", VR_MAGIC,  9,                   VR_PKT_PING, 0 },
        { "type 0",      VR_MAGIC,  VR_PROTOCOL_VERSION, 0,           0 },
        { "type 99",     VR_MAGIC,  VR_PROTOCOL_VERSION, 99,          0 },
        { "bad flags",   VR_MAGIC,  VR_PROTOCOL_VERSION, VR_PKT_PING, 0x80 },
    };
    for (size_t i = 0; i < sizeof(bad) / sizeof(bad[0]); i++)
    {
        vr_connection_t *c = new_conn();
        uint8_t pkt[VR_HDR_SIZE];
        vr_encode_u16(pkt, bad[i].magic);
        pkt[2] = bad[i].version; pkt[3] = bad[i].type; pkt[4] = 0; pkt[5] = bad[i].flags;
        vr_encode_u16(pkt + 6, 0);
        CHECK(feed(c, pkt, sizeof(pkt)));
        vr_packet_view_t v;
        memset(&v, 0xAB, sizeof(v));
        CHECK(vr_parser_poll_view(&c->parser, c, &v) == VR_ERROR);
        CHECK(v.payload == NULL && v.payload_len == 0);
        CHECK(!vr_conn_ring_buf_is_pinned(&c->read_buf));
        CHECK(c->parser.state == VR_PARSER_HEADER_WAIT);
        free_conn(c);
    }
}

static void test_destroy_is_idempotent_and_leak_free(void)
{
    vr_parser_t zero = {0};
    vr_parser_destroy(&zero);                                          /* safe on a never-used parser */
    vr_parser_destroy(NULL);

    uint8_t payload[40];
    vr_packet_view_t v;
    vr_connection_t *c = wrap_setup(VR_CONNECTION_BUFFER_INITIAL_SIZE - 20, sizeof(payload), payload, &v);
    CHECK(c->parser.wrap_scratch != NULL);
    CHECK(vr_parser_release_view(&c->parser, c, &v) == VR_SUCCESS);
    vr_parser_destroy(&c->parser);
    CHECK(c->parser.wrap_scratch == NULL);
    vr_parser_destroy(&c->parser);                                     /* second destroy: no double free */
    free(c->read_buf.data);
    free(c);                                                           /* LeakSanitizer checks the rest */
}

static void test_handler_consumes_view_read_only(void)
{
    /* Put the payload on a PROT_READ page: any write by the handler would fault. */
    long pg = sysconf(_SC_PAGESIZE);
    uint8_t *page = mmap(NULL, (size_t)pg, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    CHECK(page != MAP_FAILED);
    fill_pattern(page, 64, 7);
    CHECK(mprotect(page, (size_t)pg, PROT_READ) == 0);

    vr_connection_t *c = new_conn();
    vr_packet_view_t v = {0};
    v.header.magic = VR_MAGIC;
    v.header.version = VR_PROTOCOL_VERSION;

    v.header.type = VR_PKT_CONNECT;                                    /* INIT -> ESTABLISHED, CONNECT_ACK */
    vr_packet_t *r = vr_protocol_handle_packet(c, &v);
    CHECK(r != NULL && r->header.type == VR_PKT_CONNECT_ACK && c->proto_state == VR_PROTO_ESTABILISHED);
    free(r);

    v.header.type = VR_PKT_PING;
    r = vr_protocol_handle_packet(c, &v);
    CHECK(r != NULL && r->header.type == VR_PKT_PONG);
    free(r);

    v.header.type = VR_PKT_PUBLISH;                                    /* payload present, read-only memory */
    v.header.payload_len = 64;
    v.payload = page;
    v.payload_len = 64;
    r = vr_protocol_handle_packet(c, &v);
    CHECK(r == NULL);                                                  /* PUBLISH: no reply */
    CHECK(v.payload == page);                                          /* handler did not retarget/free it */

    CHECK(vr_protocol_handle_packet(c, NULL) == NULL);                 /* NULL guard */
    CHECK(vr_protocol_handle_packet(NULL, &v) == NULL);

    munmap(page, (size_t)pg);
    free_conn(c);
}

/* -------------------------------------------------------------------- main */

int main(void)
{
    printf("== A. packet-view correctness ==\n");
    RUN(test_contiguous_view_fields_and_zero_copy);
    RUN(test_zero_length_payload);

    printf("== B. ring-buffer correctness ==\n");
    RUN(test_payload_crossing_ring_boundary);
    RUN(test_header_crossing_ring_boundary);
    RUN(test_boundary_edge_offsets);
    RUN(test_scratch_reused_across_wrapped_packets);
    RUN(test_multiple_packets_in_one_burst);
    RUN(test_reclamation_is_exact);
    RUN(test_no_premature_overwrite_or_consume_while_outstanding);
    RUN(test_stress_random_fragmentation_all_alignments);
    RUN(test_max_payload_never_stalls);

    printf("== C. ownership correctness ==\n");
    RUN(test_second_poll_while_outstanding_is_refused);
    RUN(test_double_release_does_not_double_consume);
    RUN(test_release_wrong_view_or_no_view);
    RUN(test_view_is_cleared_after_release);
    RUN(test_empty_results_leave_nothing_outstanding);
    RUN(test_byte_at_a_time_delivery);
    RUN(test_invalid_headers_error_and_leave_nothing_outstanding);
    RUN(test_destroy_is_idempotent_and_leak_free);
    RUN(test_handler_consumes_view_read_only);

    printf("\n%d checks, %d failed\n", g_checks, g_failed);
    return g_failed ? 1 : 0;
}
