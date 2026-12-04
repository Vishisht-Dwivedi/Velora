#include "velora/parser.h"
#include "velora/packet.h"
#include "velora/conn.h"

static bool parser_header_valid(const vr_packet_header_t *h)
{
    if (h->magic != VR_MAGIC)
        return false;
    if (h->version != VR_PROTOCOL_VERSION)
        return false;
    if (h->type > VR_PKT_ERROR || h->type < VR_PKT_CONNECT)
        return false;
    if (h->flags & ~VR_PACKET_VALID_FLAGS)
        return false;
    return true;
}

//until a complete packet is available.. give VR_EMPTY
//on VR_SUCCESS the caller owes exactly one vr_parser_release_view()
vr_result_t vr_parser_poll_view(vr_parser_t *parser, vr_connection_t *conn, vr_packet_view_t *out)
{
    if (parser == NULL || conn == NULL || out == NULL)
        return VR_ERROR;
    memset(out, 0, sizeof(*out));

    if (parser->state == VR_PARSER_VIEW_OUTSTANDING)
    {
        //the previous view still pins the ring; handing out another would break the lifetime invariant
        vr_log(VR_LOG_ERROR, "poll_view called while a packet view is still outstanding");
        return VR_ERROR;
    }

    if (parser->state == VR_PARSER_HEADER_WAIT)
    {
        if (vr_conn_ring_buf_size(&conn->read_buf) < VR_HDR_SIZE)
            return VR_EMPTY;

        uint8_t *contig = NULL;
        uint32_t contig_len = vr_conn_ring_buf_contiguous_read(&conn->read_buf, &contig);

        if (contig_len >= VR_HDR_SIZE)
        {
            // Fast path: header lies fully within one contiguous region,
            // deserialize straight from the ring, no copy.
            vr_packet_header_deserialize(&parser->current_header, contig);
        }
        else
        {
            // Wrap path: header straddles the physical end of the ring,
            // flatten it into a small stack buffer first.
            uint8_t header_bytes[VR_HDR_SIZE];
            if (vr_conn_ring_buf_peek_n(&conn->read_buf, header_bytes, VR_HDR_SIZE) == VR_ERROR)
                return VR_ERROR;
            vr_packet_header_deserialize(&parser->current_header, header_bytes);
        }

        // The header is consumed right away (it lives on in parser->current_header and is
        // copied into the view by value). Waiting for header+payload together would need up
        // to 8 + 65535 bytes, which can exceed the 65536-byte ring and stall forever; waiting
        // for the payload alone never exceeds capacity. Only the payload is ever pinned.
        if (vr_conn_ring_buf_consume(&conn->read_buf, VR_HDR_SIZE) == VR_ERROR)
            return VR_ERROR;

        vr_log(VR_LOG_INFO, "header size: %u", VR_HDR_SIZE);
        vr_log(VR_LOG_INFO,
                "magic: %d, ver: %d, type: %d, stream: %d, flags: %d, payload_len: %d",
                parser->current_header.magic,
                parser->current_header.version,
                parser->current_header.type,
                parser->current_header.stream_id,
                parser->current_header.flags,
                parser->current_header.payload_len
        );
        if (!parser_header_valid(&parser->current_header))
        {
            vr_log(VR_LOG_WARN, "Packet not validatded");
            memset(&(parser->current_header), 0, sizeof(parser->current_header));
            parser->state = VR_PARSER_HEADER_WAIT;
            return VR_ERROR;
        }
        vr_log(VR_LOG_INFO, "Packet validated");
        parser->state = VR_PARSER_PAYLOAD_WAIT;
    }

    //VR_PARSER_PAYLOAD_WAIT (also reached directly for zero-length payloads)
    uint32_t payload_len = parser->current_header.payload_len;

    if (vr_conn_ring_buf_size(&conn->read_buf) < payload_len)
        return VR_EMPTY;

    const uint8_t *payload = NULL;
    if (payload_len > 0)
    {
        uint8_t *contig = NULL;
        uint32_t contig_len = vr_conn_ring_buf_contiguous_read(&conn->read_buf, &contig);

        if (contig_len >= payload_len)
        {
            // Fast path: whole payload is one contiguous span. Zero copy, zero allocation:
            // the view points straight into the receive ring.
            payload = contig;
        }
        else
        {
            // Wrap path: payload straddles the physical end of the ring. Bounded fallback:
            // flatten into the parser's reusable scratch (<= 65535 bytes, allocated lazily).
            if (parser->wrap_scratch_cap < payload_len)
            {
                free(parser->wrap_scratch);
                parser->wrap_scratch = NULL;
                parser->wrap_scratch_cap = 0;
                parser->wrap_scratch = malloc(payload_len);
                if (parser->wrap_scratch == NULL)
                {
                    vr_perror("Allocation error while flattening wrapped payload");
                    return VR_ERROR;
                }
                parser->wrap_scratch_cap = payload_len;
            }
            if (vr_conn_ring_buf_peek_n(&conn->read_buf, parser->wrap_scratch, payload_len) == VR_ERROR)
                return VR_ERROR;
            payload = parser->wrap_scratch;
        }
    }

    //pin last: after this the ring refuses consume/grow/pop until the view is released
    if (vr_conn_ring_buf_pin(&conn->read_buf, payload_len) == VR_ERROR)
    {
        vr_log(VR_LOG_ERROR, "Failed to pin payload bytes for packet view");
        return VR_ERROR;
    }

    out->header = parser->current_header;
    out->payload = payload;
    out->payload_len = payload_len;

    parser->view_payload = payload;
    parser->view_len = payload_len;
    parser->state = VR_PARSER_VIEW_OUTSTANDING;
    memset(&(parser->current_header), 0, sizeof(parser->current_header));
    return VR_SUCCESS;
}

vr_result_t vr_parser_release_view(vr_parser_t *parser, vr_connection_t *conn, vr_packet_view_t *view)
{
    if (parser == NULL || conn == NULL || view == NULL)
        return VR_ERROR;
    if (parser->state != VR_PARSER_VIEW_OUTSTANDING)
    {
        vr_log(VR_LOG_ERROR, "release_view called with no outstanding packet view");
        return VR_ERROR;
    }
    if (view->payload != parser->view_payload || view->payload_len != parser->view_len)
    {
        vr_log(VR_LOG_ERROR, "release_view called with a view that is not the outstanding one");
        return VR_ERROR;
    }
    if (vr_conn_ring_buf_release_pinned(&conn->read_buf) == VR_ERROR)
        return VR_ERROR;

    parser->view_payload = NULL;
    parser->view_len = 0;
    parser->state = VR_PARSER_HEADER_WAIT;
    memset(view, 0, sizeof(*view)); //make use-after-release fail loudly (NULL deref) instead of silently
    return VR_SUCCESS;
}

void vr_parser_destroy(vr_parser_t *parser)
{
    if (parser == NULL)
        return;
    free(parser->wrap_scratch);
    parser->wrap_scratch = NULL;
    parser->wrap_scratch_cap = 0;
}