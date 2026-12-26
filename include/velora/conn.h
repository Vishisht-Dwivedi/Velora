#ifndef VR_CONN_H
#define VR_CONN_H
#include "velora/common.h"
#include "velora/net.h"
#include "velora/logger.h"
#include "velora/error.h"
#include "velora/parser.h"
#include "velora/protocol.h"

#define VR_MAX_CONNECTIONS 65536
#define VR_CONNECTION_BUFFER_INITIAL_SIZE 4096
#define VR_CONNECTION_BUFFER_MAX_SIZE 65536

// Ring indices are wrapped with a mask.
// Capacity doubles from INITIAL up to MAX.
_Static_assert(
    (VR_CONNECTION_BUFFER_INITIAL_SIZE &
     (VR_CONNECTION_BUFFER_INITIAL_SIZE - 1)) == 0 &&
    (VR_CONNECTION_BUFFER_MAX_SIZE &
     (VR_CONNECTION_BUFFER_MAX_SIZE - 1)) == 0,
    "ring sizes must be powers of two"
);

typedef enum
{
    VR_CONN_RING_BUF_UNALLOC,
    VR_CONN_RING_BUF_ACTIVE,
    VR_CONN_RING_BUF_FULL
} vr_connection_ring_buf_state_t;

typedef struct
{
    uint8_t *data;
    vr_connection_ring_buf_state_t state;
    uint32_t capacity;
    uint32_t count;
    uint16_t read_pos;
    uint16_t write_pos;
    //zero-copy packet views: while pinned, the first pinned_len readable bytes are
    //referenced by an outstanding vr_packet_view_t. consume/pop/grow are refused
    //until vr_conn_ring_buf_release_pinned() reclaims them (exactly once).
    bool pinned;
    uint32_t pinned_len;
} vr_connection_ring_buf_t;

typedef enum
{
    VR_CONN_RING_BUF_READ,
    VR_CONN_RING_BUF_WRITE
}
vr_connection_ring_buf_type_t; //unused for now, it is replaced with two separate buffers, kept for future use

typedef enum
{
    VR_ACTIVE,
    VR_CLOSING,
    VR_CLOSED
} vr_connection_status_t;

typedef enum
{
    VR_CONN_LISTENER,
    VR_CONN_CLIENT
} vr_connection_type_t;

typedef struct vr_connection
{
    vr_net_conn_t net_conn;
    vr_connection_status_t status;
    vr_connection_type_t type;
    size_t slot;
    vr_connection_ring_buf_t read_buf;
    vr_connection_ring_buf_t write_buf;
    vr_parser_t parser;
    vr_protocol_state_t proto_state;
    //true while the reactor stopped reading before EAGAIN (ring full / response blocked),
    //so unread kernel data may exist that edge-triggered epoll will not announce again
    bool rx_pending;
    bool peer_hup; //epoll reported a close or error: keep reading until recv says so
    vr_packet_t *pending_response; //response parked while the write ring is full
    uint32_t armed_events; //epoll interest currently registered, so unchanged masks skip EPOLL_CTL_MOD (Fix 1, Fix 6)
    bool peer_eof; //peer sent FIN (shutdown(SHUT_WR)): stop reading, finish parsing and flushing, then close (Fix 2)
    uint16_t active_streams; //0 is the default stream, 1-255 are user streams
    uint64_t streams_bitmap[4]; // bitmask for checking if stream is assigned
} vr_connection_t;

//since epoll now handles pointers.. 
//moving and reallocating those arrays will change refs
//thus we store ptrs to arrays and handle ptrs only..
typedef struct
{
    vr_connection_t **slots;
    size_t count;
    size_t capacity;
} vr_connection_manager_t;

vr_result_t vr_connection_manager_init(vr_connection_manager_t *manager, size_t capacity);
vr_result_t vr_connection_manager_destroy(vr_connection_manager_t *manager);
vr_connection_t *vr_connection_create(vr_connection_manager_t *manager, vr_net_conn_t conn);
vr_result_t vr_connection_destroy(vr_connection_manager_t *manager, vr_connection_t *conn);

vr_result_t vr_conn_ring_buf_init(vr_connection_ring_buf_t *buf);
uint32_t vr_conn_ring_buf_size(vr_connection_ring_buf_t *buf);
uint32_t vr_conn_ring_buf_free(vr_connection_ring_buf_t *buf);
bool vr_conn_ring_buf_empty(vr_connection_ring_buf_t *buf);
bool vr_conn_ring_buf_full(vr_connection_ring_buf_t *buf);

vr_result_t vr_conn_ring_buf_push(vr_connection_ring_buf_t *buf, uint8_t data);
vr_result_t vr_conn_ring_buf_pop(vr_connection_ring_buf_t *buf, uint8_t *data);
vr_result_t vr_conn_ring_buf_grow(vr_connection_ring_buf_t *buf);

uint32_t vr_conn_ring_buf_contiguous_read(vr_connection_ring_buf_t *buf, uint8_t **data);
vr_result_t vr_conn_ring_buf_consume(vr_connection_ring_buf_t *buf, uint32_t count);
vr_result_t vr_conn_ring_buf_peek_n(vr_connection_ring_buf_t *buf, uint8_t *out, uint32_t len);

//pin the next `len` readable bytes for an outstanding view; fails if already pinned or len > count
vr_result_t vr_conn_ring_buf_pin(vr_connection_ring_buf_t *buf, uint32_t len);
bool vr_conn_ring_buf_is_pinned(const vr_connection_ring_buf_t *buf);
//unpin and consume the pinned bytes; fails (and changes nothing) if nothing is pinned
vr_result_t vr_conn_ring_buf_release_pinned(vr_connection_ring_buf_t *buf);

uint32_t vr_conn_ring_buf_contiguous_write(vr_connection_ring_buf_t *buf, uint8_t **data);
vr_result_t vr_conn_ring_buf_commit(vr_connection_ring_buf_t *buf, uint32_t count);
vr_result_t vr_conn_ring_buf_reserve(vr_connection_ring_buf_t *buf, uint32_t needed);
#endif