#include "velora/reactor_internal.h"

static void vr_reactor_set_interest(vr_reactor_t *reactor, vr_connection_t *conn, uint32_t want, bool force)
{
    if (!force && conn->armed_events == want)
        return;
    vr_reactor_modify(reactor, conn, want);
}

void vr_reactor_handle_client_event(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *conn, uint32_t events)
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

void vr_reactor_handle_listener_event(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *listener_conn)
{
    int listen_fd = listener_conn->net_conn.fd;
    reactor->accept_backlog_pending = false;
    //another thread may have taken the slot while the spare fd was being swapped: get it back
    if (reactor->reserve_fd < 0)
        reactor->reserve_fd = open("/dev/null", O_RDONLY | O_CLOEXEC);
    while (true)
    {
        vr_net_conn_t new_net_conn = {0};
        vr_result_t res = vr_tcp_accept(listen_fd, &new_net_conn);
        if (res == VR_SUCCESS)
        {
            /* The fd table is shared by all reactors. Keeping one slot per thread unused means
               accept() itself never hits the limit, so no thread can steal another's spare fd. */
            if (reactor->fd_ceiling > 0 && new_net_conn.fd >= reactor->fd_ceiling)
            {
                close(new_net_conn.fd);
                continue;
            }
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
