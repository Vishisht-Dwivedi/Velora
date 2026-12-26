#include "velora/reactor.h"

volatile sig_atomic_t running_status = RUNNING;

//initialise reactor object
vr_result_t vr_reactor_create(vr_reactor_t *reactor)
{
    if (reactor == NULL)
    {
        vr_log(VR_LOG_ERROR, "NULL reactor passed");
        return VR_ERROR;
    }
    int e_fd = epoll_create1(EPOLL_CLOEXEC);
    if (e_fd == -1)
    {
        vr_perror("Error while creating epoll file descriptor");
        return VR_ERROR;
    }
    reactor->epoll_fd = e_fd;
    reactor->ready_events = 0;
    reactor->reserve_fd = -1; // spare fd, used only by the shed policy
    reactor->fd_released = false; // a connection was closed during this loop pass
    reactor->accept_backlog_pending = false; // accept loop stopped before EAGAIN
    vr_log(VR_LOG_INFO, "epoll fd created: %d", e_fd);
    return VR_SUCCESS;
}

//destroy reactor object
vr_result_t vr_reactor_destroy(vr_reactor_t *reactor)
{
    if (reactor == NULL)
    {
        vr_log(VR_LOG_ERROR, "NULL reactor passed");
        return VR_ERROR;
    }

    vr_result_t result = VR_SUCCESS;

    if (reactor->epoll_fd >= 0)
    {
        int fd = reactor->epoll_fd;
        reactor->epoll_fd = -1;
        if (close(fd) == -1)
        {
            vr_perror("Error on closing fd for epoll");
            result = VR_ERROR;
        }
    }

    if (reactor->reserve_fd >= 0)
    {
        int fd = reactor->reserve_fd;
        reactor->reserve_fd = -1;
        if (close(fd) == -1)
        {
            vr_perror("Error on closing reserved file descriptor");
            result = VR_ERROR;
        }
    }

    reactor->ready_events = 0;
    reactor->accept_backlog_pending = false;
    reactor->fd_released = false;

    return result;
}

//add event to reactor
vr_result_t vr_reactor_add(vr_reactor_t *reactor, vr_connection_t *conn, u_int32_t events)
{
    if (reactor == NULL || conn == NULL)
    {
        vr_log(VR_LOG_ERROR, "NULL reactor or connection passed");
        return VR_ERROR;
    }
    struct epoll_event ev = {0};
    ev.events = events;
    ev.data.ptr = conn;
    int res = epoll_ctl(reactor->epoll_fd, EPOLL_CTL_ADD, conn->net_conn.fd, &ev);
    if (res == -1)
    {
        vr_perror("Error on adding fd to reactor events");
        return VR_ERROR;
    }
    conn->armed_events = events;
    return VR_SUCCESS;
}

//retrieve events from reactor
vr_result_t vr_reactor_wait(vr_reactor_t *reactor, int timeout)
{
    if (reactor == NULL)
    {
        vr_log(VR_LOG_ERROR, "NULL reactor passed");
        return VR_ERROR;
    }
    reactor->ready_events = 0;
    int res = epoll_wait(reactor->epoll_fd, reactor->events, VR_REACTOR_MAX_EVENTS, timeout);
    if (res == -1)
    {
        if (errno == EINTR)
        {
            return VR_INTERRUPTED;
        }
        vr_perror("Error while waiting on epoll");
        return VR_ERROR;
    }
    reactor->ready_events = res;
    return VR_SUCCESS;
}

//remove from reactor
vr_result_t vr_reactor_remove(vr_reactor_t *reactor, vr_connection_t *conn)
{
    if (reactor == NULL || conn == NULL)
    {
        vr_log(VR_LOG_ERROR, "NULL reactor or connection passed");
        return VR_ERROR;
    }
    int res = epoll_ctl(reactor->epoll_fd, EPOLL_CTL_DEL, conn->net_conn.fd, NULL);
    if (res == -1)
    {
        vr_perror("Error on deleting fd from reactor events");
        return VR_ERROR;
    }
    return VR_SUCCESS;
}

vr_result_t vr_reactor_modify(vr_reactor_t *reactor, vr_connection_t *conn, uint32_t events)
{
    if (reactor == NULL || conn == NULL)
        return VR_ERROR;

    struct epoll_event ev = {0};
    ev.events = events;
    ev.data.ptr = conn;
    if (epoll_ctl(reactor->epoll_fd, EPOLL_CTL_MOD, conn->net_conn.fd, &ev) == -1)
    {
        vr_perror("Error modifying reactor events");
        return VR_ERROR;
    }
    conn->armed_events = events;
    return VR_SUCCESS;
}

static void vr_reactor_set_interest(vr_reactor_t *reactor, vr_connection_t *conn, uint32_t want, bool force)
{
    if (!force && conn->armed_events == want)
        return;
    vr_reactor_modify(reactor, conn, want);
}

static void vr_reactor_close_connection(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *conn)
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
static vr_write_status_t vr_reactor_drain_writes(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *conn)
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

static bool vr_reactor_process_packets(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *conn, bool *closed)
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
static void vr_reactor_service_reads(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *conn, bool *closed, bool *rearm)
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

static void vr_reactor_handle_client_event(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *conn, uint32_t events)
{
    bool closed = false;
    bool rearm = false;

    if (events & (EPOLLRDHUP | EPOLLHUP | EPOLLERR))
        conn->peer_hup = true; //sticky: a later turn must still read through to the EOF
    if (events & EPOLLERR)
    {
        vr_reactor_close_connection(reactor, manager, conn);
        return;
    }
    if (events & EPOLLHUP)
    {
        events |= EPOLLIN | EPOLLOUT;
    }

    if (events & EPOLLOUT)
    {
        if (vr_reactor_drain_writes(reactor, manager, conn) == VR_WR_CLOSED)
            return;
    }
    if ((events & EPOLLIN) || conn->rx_pending)
    {
        vr_reactor_service_reads(reactor, manager, conn, &closed, &rearm);
    }
    else
    {
        if (vr_reactor_process_packets(reactor, manager, conn, &closed))
            conn->rx_pending = true;
    }
    if (closed)
        return;

    if (!vr_conn_ring_buf_empty(&conn->write_buf))
    {
        if (vr_reactor_drain_writes(reactor, manager, conn) == VR_WR_CLOSED)
            return;
    }
    bool out_pending = !vr_conn_ring_buf_empty(&conn->write_buf);
    if (conn->peer_eof && !out_pending && conn->pending_response == NULL)
    {
        vr_reactor_close_connection(reactor, manager, conn);
        return;
    }
    uint32_t want;
    if (conn->peer_eof)
    {
        want = EPOLLOUT | EPOLLET;
    }
    else if (conn->pending_response != NULL)
    {
        want = EPOLLOUT | EPOLLET;
    }
    else if (out_pending)
    {
        want = EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET;
    }
    else
    {
        want = EPOLLIN | EPOLLRDHUP | EPOLLET;
    }
    bool force = (rearm && (want & EPOLLIN)) || (out_pending);
    vr_reactor_set_interest(reactor, conn, want, force);
}

static void vr_reactor_handle_listener_event(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *listener_conn)
{
    int listen_fd = listener_conn->net_conn.fd;
    reactor->accept_backlog_pending = false;
    while (true)
    {
        vr_net_conn_t new_net_conn = {0};
        vr_result_t res = vr_tcp_accept(listen_fd, &new_net_conn);
        if (res == VR_SUCCESS)
        {
            vr_connection_t *new_conn = vr_connection_create(manager, new_net_conn);
            if (new_conn == NULL)
            {
                close(new_net_conn.fd);
                continue;
            }
            new_conn->type = VR_CONN_CLIENT;
            if (vr_socket_set_non_blocking(new_conn->net_conn.fd) != VR_SUCCESS)
            {
                close(new_conn->net_conn.fd);
                vr_connection_destroy(manager, new_conn);
                continue;
            }
            if (vr_reactor_add(reactor, new_conn, EPOLLIN | EPOLLRDHUP | EPOLLET) != VR_SUCCESS)
            {
                close(new_conn->net_conn.fd);
                vr_connection_destroy(manager, new_conn);
                continue;
            }
            continue;
        }
        if (res == VR_EMPTY)
            break;

        int err = errno;
        if (err == EINTR || err == ECONNABORTED || err == EPROTO || err == EPERM)
            continue;
        if ((err == EMFILE || err == ENFILE) && reactor->reserve_fd >= 0)
        {
            close(reactor->reserve_fd);
            reactor->reserve_fd = -1;
            int fd = accept(listen_fd, NULL, NULL);
            int accept_err = fd < 0 ? errno : 0;
            if (fd >= 0)
                close(fd);
            reactor->reserve_fd = open("/dev/null", O_RDONLY | O_CLOEXEC);
            if (fd >= 0)
                continue;
            if (accept_err == EAGAIN || accept_err == EWOULDBLOCK)
                break;
        }
        if (err == EMFILE || err == ENFILE)
            vr_log(VR_LOG_WARN, "accept(): out of file descriptors, retry deferred");
        else
            vr_perror("Error in socket accept, retry deferred");
        reactor->accept_backlog_pending = true;
        break;
    }
}

static vr_result_t vr_reactor_bootstrap_listener(vr_reactor_t *reactor, int port, vr_connection_t **out_listener_conn, int *out_listen_fd)
{
    if (vr_reactor_create(reactor) != VR_SUCCESS)
    {
        vr_log(VR_LOG_ERROR, "Failed to create reactor, aborting startup");
        return VR_ERROR;
    }
    int listen_fd = -1;
    if (vr_tcp_server_create((uint16_t)port, &listen_fd) != VR_SUCCESS)
    {
        vr_log(VR_LOG_ERROR, "Failed to create TCP server on port: %d", port);
        vr_reactor_destroy(reactor);
        return VR_ERROR;
    }
    vr_log(VR_LOG_INFO, "Server Started on port: %d", port);
    if (vr_socket_set_non_blocking(listen_fd) != VR_SUCCESS)
    {
        vr_log(VR_LOG_ERROR, "Failed to set listening socket to non blocking");
        close(listen_fd);
        vr_reactor_destroy(reactor);
        return VR_ERROR;
    }
    vr_connection_t *listener_conn = calloc(1, sizeof(vr_connection_t));
    if (listener_conn == NULL)
    {
        vr_perror("Malloc failed while allocating mem for listener connection in reactor loop");
        close(listen_fd);
        vr_reactor_destroy(reactor);
        return VR_ERROR;
    }
    listener_conn->net_conn.fd = listen_fd;
    listener_conn->type = VR_CONN_LISTENER;

    if (vr_reactor_add(reactor, listener_conn, EPOLLIN | EPOLLET) != VR_SUCCESS)
    {
        vr_log(VR_LOG_ERROR, "Failed to register listener socket with reactor");
        close(listen_fd);
        free(listener_conn);
        vr_reactor_destroy(reactor);
        return VR_ERROR;
    }
    reactor->reserve_fd = open("/dev/null", O_RDONLY | O_CLOEXEC);
    reactor->accept_backlog_pending = false;
    *out_listener_conn = listener_conn;
    *out_listen_fd = listen_fd;
    return VR_SUCCESS;
}

static void vr_reactor_shutdown(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *listener_conn, int listen_fd)
{
    while (manager->count > 0)
    {
        vr_connection_t *conn = manager->slots[0];
        close(conn->net_conn.fd);
        vr_connection_destroy(manager, conn);
    }

    vr_reactor_remove(reactor, listener_conn);
    close(listen_fd);
    free(listener_conn);
    vr_reactor_destroy(reactor);
}

vr_result_t vr_reactor_loop(vr_reactor_t *reactor, vr_connection_manager_t *manager, int port)
{
    vr_connection_t *listener_conn = NULL;
    int listen_fd = -1;
    if (vr_reactor_bootstrap_listener(reactor, port, &listener_conn, &listen_fd) != VR_SUCCESS)
        return VR_ERROR;

    vr_result_t result = VR_SUCCESS;
    while (running_status == RUNNING)
    {
        int timeout = reactor->accept_backlog_pending ? 100 : -1;
        vr_result_t waited = vr_reactor_wait(reactor, timeout);
        if (waited == VR_INTERRUPTED)
            continue;
        if (waited != VR_SUCCESS)
        {
            result = VR_ERROR;
            break;
        }
        reactor->fd_released = false;
        for (int i = 0; i < reactor->ready_events; i++)
        {
            vr_connection_t *ready_conn = reactor->events[i].data.ptr;
            uint32_t events = reactor->events[i].events;
            switch (ready_conn->type)
            {
                case VR_CONN_LISTENER:
                    vr_reactor_handle_listener_event(reactor, manager, ready_conn);
                    break;
                case VR_CONN_CLIENT:
                    vr_reactor_handle_client_event(reactor, manager, ready_conn, events);
                    break;
            }
        }
        if (reactor->accept_backlog_pending && (reactor->fd_released || reactor->ready_events == 0))
        {
            vr_reactor_handle_listener_event(reactor, manager, listener_conn);
        }
        reactor->ready_events = 0;
    }
    vr_reactor_shutdown(reactor, manager, listener_conn, listen_fd);
    return result;
}
