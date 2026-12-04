#ifndef VR_PARSER_H
#define VR_PARSER_H

#include "velora/common.h"
#include "velora/packet.h"
#include "velora/logger.h"
typedef struct vr_connection vr_connection_t;
typedef enum
{
    VR_PARSER_HEADER_WAIT,
    VR_PARSER_PAYLOAD_WAIT,
    VR_PARSER_VIEW_OUTSTANDING //a view was handed out and has not been released yet
} vr_parser_state_t;

typedef struct
{
    vr_parser_state_t state;
    vr_packet_header_t current_header;
    //bookkeeping for the single outstanding view (valid only in VR_PARSER_VIEW_OUTSTANDING)
    const uint8_t *view_payload;
    uint32_t view_len;
    //lazily allocated, reused fallback for payloads that straddle the ring's physical end.
    //bounded by the 16-bit payload length (<= 65535). never touched on the contiguous path.
    uint8_t *wrap_scratch;
    uint32_t wrap_scratch_cap;
} vr_parser_t;

/*
 * Zero-copy receive path.
 *
 * vr_parser_poll_view():
 *   VR_EMPTY   - not enough bytes yet for a complete packet; nothing outstanding.
 *   VR_ERROR   - protocol violation (or contract violation); nothing outstanding.
 *   VR_SUCCESS - *out describes one complete packet. The payload bytes are NOT copied
 *                (unless they straddle the ring end, then via a bounded scratch copy).
 *
 * vr_parser_release_view(): reclaims the packet's storage
 */
vr_result_t vr_parser_poll_view(vr_parser_t *parser, vr_connection_t *conn, vr_packet_view_t *out);
vr_result_t vr_parser_release_view(vr_parser_t *parser, vr_connection_t *conn, vr_packet_view_t *view);

//frees parser-owned scratch memory; safe on a zeroed parser; call when the connection dies
void vr_parser_destroy(vr_parser_t *parser);

#endif
