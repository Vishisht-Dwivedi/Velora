#include "velora/reactor_internal.h"

void vr_reactor_close_connection(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *conn)
{
    int fd = conn->net_conn.fd;
    vr_reactor_remove(reactor, conn);
    close(fd);
    reactor->fd_released = true;
    if (vr_connection_destroy(manager, conn) == VR_ERROR)
    {
        vr_log(VR_LOG_ERROR, "Failed to clean up connection state for fd=%d", fd);
    }
}

static vr_enqueue_status_t vr_reactor_enqueue_response(vr_connection_t *conn, vr_packet_t *response)
{
    if (conn == NULL || response == NULL)
    {
        vr_log(VR_LOG_ERROR, "NULL connection or response passed to enqueue");
        if (response != NULL)
        {
            free(response->payload);
            free(response);
        }
        return VR_ENQ_ERROR;
    }
    size_t packet_size = VR_HDR_SIZE + response->header.payload_len;
    //The wire format has a uint16_t payload length, so the maximum possible packet is 8 + 65535 = 65543 bytes.
    assert(packet_size <= UINT32_MAX);
    //Reserve the COMPLETE packet before touching the write ring.
    if (vr_conn_ring_buf_reserve(&conn->write_buf, (uint32_t)packet_size) == VR_ERROR)
    {
        if (conn->write_buf.capacity >= VR_CONNECTION_BUFFER_MAX_SIZE)
        {
            return VR_ENQ_NOSPACE;
        }
        free(response->payload);
        free(response);
        return VR_ENQ_ERROR;
    }

    uint8_t *region1 = NULL;
    uint32_t region1_len = vr_conn_ring_buf_contiguous_write(&conn->write_buf, &region1);

    if (region1 == NULL || region1_len == 0)
    {
        free(response->payload);
        free(response);
        return VR_ENQ_ERROR;
    }

    //Entire serialized packet fits in one physical ring region. Serialize directly into the final destination.
    if (region1_len >= packet_size)
    {
        vr_packet_serialize(response, region1);
        if (vr_conn_ring_buf_commit(&conn->write_buf, (uint32_t)packet_size) == VR_ERROR)
        {
            vr_log(VR_LOG_ERROR, "Write ring commit failed on contiguous response");
            free(response->payload);
            free(response);
            return VR_ENQ_ERROR;
        }
        free(response->payload);
        free(response);
        return VR_ENQ_OK;
    }

    uint32_t first_part = region1_len;
    if (first_part > packet_size)
        first_part = (uint32_t)packet_size;

    uint32_t remaining = (uint32_t)packet_size - first_part;
    assert(remaining != 0);

    uint8_t *serialized = malloc(packet_size);
    if (serialized == NULL)
    {
        vr_perror("Failed to allocate response staging buffer");
        free(response->payload);
        free(response);
        return VR_ENQ_ERROR;
    }

    vr_packet_serialize(response, serialized);
    memcpy(region1, serialized, first_part);

    if (vr_conn_ring_buf_commit(&conn->write_buf, first_part) == VR_ERROR)
    {
        vr_log(VR_LOG_ERROR, "Failed to commit first wrapped response region");
        free(serialized);
        free(response->payload);
        free(response);
        return VR_ENQ_ERROR;
    }

    uint8_t *region2 = NULL;
    uint32_t region2_len = vr_conn_ring_buf_contiguous_write(&conn->write_buf, &region2);
    if (region2 == NULL || region2_len < remaining)
    {
        vr_log(
            VR_LOG_ERROR,
            "Write ring invariant violation: second region too small "
            "(needed=%u available=%u)",
            remaining,
            region2_len
        );
        free(serialized);
        free(response->payload);
        free(response);
        return VR_ENQ_ERROR;
    }
    memcpy(region2, serialized + first_part, remaining);
    if (vr_conn_ring_buf_commit(&conn->write_buf, remaining) == VR_ERROR)
    {
        vr_log(VR_LOG_ERROR, "Failed to commit second wrapped response region");
        free(serialized);
        free(response->payload);
        free(response);
        return VR_ENQ_ERROR;
    }
    free(serialized);
    free(response->payload);
    free(response);
    return VR_ENQ_OK;
}

// Send from the write ring until it is empty or the socket would block.
vr_write_status_t vr_reactor_drain_writes(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *conn)
{
    int fd = conn->net_conn.fd;
    while (!vr_conn_ring_buf_empty(&conn->write_buf))
    {
        uint8_t *data = NULL;
        uint32_t available = vr_conn_ring_buf_contiguous_read(&conn->write_buf, &data);
        if (available == 0)
            break;
        ssize_t sent = vr_socket_send(fd, data, available, MSG_NOSIGNAL);
        if (sent > 0)
        {
            if (vr_conn_ring_buf_consume(&conn->write_buf, (uint32_t)sent) == VR_ERROR)
            {
                vr_log(VR_LOG_ERROR, "Failed to consume sent bytes from write ring fd=%d", fd);
                vr_reactor_close_connection(reactor, manager, conn);
                return VR_WR_CLOSED;
            }
            continue;
        }
        if (sent == -1 && errno == EINTR)
            continue;
        if (sent == -1 && (errno == EAGAIN || errno == EWOULDBLOCK))
        {
            return VR_WR_PENDING;
        }
        vr_log(VR_LOG_ERROR, "Socket write failed for fd=%d", fd);
        vr_reactor_close_connection(reactor, manager, conn);
        return VR_WR_CLOSED;
    }
    return vr_conn_ring_buf_empty(&conn->write_buf) ? VR_WR_EMPTY : VR_WR_PENDING;
}

/* Read from the socket into the ring until EAGAIN, EOF, ring-full or budget exhaustion. */
static vr_read_status_t vr_reactor_read_some(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *conn, size_t *budget)
{
    int fd = conn->net_conn.fd;
    if (conn->peer_eof)
        return VR_READ_EOF;
    while (true)
    {
        if (*budget == 0)
            return VR_READ_BUDGET;
        ssize_t len = vr_socket_recv_ring_buf(fd, &conn->read_buf, 0);
        if (len == 0)
        {
            conn->peer_eof = true;
            return VR_READ_EOF;
        }
        if (len > 0)
        {
            *budget = ((size_t)len >= *budget) ? 0 : *budget - (size_t)len;
            //recv was offered all the free space, so room left over means the socket is drained
            if (!conn->peer_hup && conn->read_buf.count < conn->read_buf.capacity)
                return VR_READ_DRAINED;
            continue;
        }
        if (errno == EINTR)
            continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK)
            return VR_READ_DRAINED;
        if (errno == ENOBUFS)
        {
            if (conn->read_buf.state == VR_CONN_RING_BUF_UNALLOC)
            {
                if (vr_conn_ring_buf_init(&conn->read_buf) == VR_ERROR)
                {
                    vr_reactor_close_connection(reactor, manager, conn);
                    return VR_READ_CLOSED;
                }
                continue;
            }
            if (conn->read_buf.capacity >= VR_CONNECTION_BUFFER_MAX_SIZE)
                return VR_READ_RING_FULL;
            if (vr_conn_ring_buf_grow(&conn->read_buf) == VR_ERROR)
            {
                vr_reactor_close_connection(reactor, manager, conn);
                return VR_READ_CLOSED;
            }
            continue;
        }
        vr_perror("Socket read failed");
        vr_reactor_close_connection(reactor, manager, conn);
        return VR_READ_CLOSED;
    }
}

bool vr_reactor_process_packets(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *conn, bool *closed)
{
    int fd = conn->net_conn.fd;
    if (conn->pending_response != NULL)
    {
        vr_enqueue_status_t st = vr_reactor_enqueue_response(conn, conn->pending_response);
        if (st == VR_ENQ_NOSPACE)
            return true;
        conn->pending_response = NULL;
        if (st == VR_ENQ_ERROR)
        {
            vr_reactor_close_connection(reactor, manager, conn);
            *closed = true;
            return false;
        }
    }
    while (true)
    {
        vr_packet_view_t view = {0};
        vr_result_t parsed = vr_parser_poll_view(&conn->parser, conn, &view);
        if (parsed == VR_EMPTY)
            return false;
        if (parsed == VR_ERROR)
        {
            vr_reactor_close_connection(reactor, manager, conn);
            *closed = true;
            return false;
        }
        vr_packet_t *response = vr_protocol_handle_packet(conn, &view);
        if (vr_parser_release_view(&conn->parser, conn, &view) == VR_ERROR)
        {
            vr_log(VR_LOG_ERROR, "Failed to release packet view on fd=%d", fd);
            if (response != NULL)
            {
                free(response->payload);
                free(response);
            }
            vr_reactor_close_connection(reactor, manager, conn);
            *closed = true;
            return false;
        }
        if (response == NULL)
            continue;
        vr_enqueue_status_t st = vr_reactor_enqueue_response(conn, response);
        if (st == VR_ENQ_NOSPACE)
        {
            conn->pending_response = response;
            return true;
        }
        if (st == VR_ENQ_ERROR)
        {
            vr_reactor_close_connection(reactor, manager, conn);
            *closed = true;
            return false;
        }
    }
}

// Interleave read and parse until the kernel buffer is empty.
// Sets *rearm when the budget was hit so the caller re-arms te fd.
void vr_reactor_service_reads(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *conn, bool *closed, bool *rearm)
{
    size_t budget = VR_READ_BUDGET_BYTES;
    while (true)
    {
        vr_read_status_t status = vr_reactor_read_some(reactor, manager, conn, &budget);
        if (status == VR_READ_CLOSED)
        {
            *closed = true;
            return;
        }
        bool blocked = vr_reactor_process_packets(reactor, manager, conn, closed);
        if (*closed)
            return;
        if (blocked)
        {
            uint32_t before = vr_conn_ring_buf_size(&conn->write_buf);
            vr_write_status_t ws = vr_reactor_drain_writes(reactor, manager, conn);
            if (ws == VR_WR_CLOSED)
            {
                *closed = true;
                return;
            }
            if (vr_conn_ring_buf_size(&conn->write_buf) < before)
                continue;
        }
        if (blocked)
        {
            conn->rx_pending = true;
            return;
        }
        if (status == VR_READ_DRAINED || status == VR_READ_EOF)
        {
            conn->rx_pending = false;
            return;
        }
        if (status == VR_READ_BUDGET)
        {
            conn->rx_pending = false;
            *rearm = true;
            return;
        }
        if (vr_conn_ring_buf_full(&conn->read_buf))
        {
            conn->rx_pending = true;
            return;
        }
    }
}
