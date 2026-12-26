#include "velora/reactor_internal.h"

atomic_int running_status = RUNNING;

void vr_reactor_request_stop(int stop_fd)
{
    atomic_store(&running_status, SHUTDOWN_REQUESTED);
    if (stop_fd >= 0)
    {
        //nobody ever reads it, so it stays readable and wakes every reactor
        uint64_t one = 1;
        ssize_t ignored = write(stop_fd, &one, sizeof(one));
        (void)ignored;
    }
}

vr_result_t vr_reactor_bootstrap_listener(vr_reactor_t *reactor, int port, vr_connection_t **out_listener_conn, int *out_listen_fd)
{
    if (vr_reactor_create(reactor) != VR_SUCCESS)
    {
        vr_log(VR_LOG_ERROR, "Failed to create reactor, aborting startup");
        return VR_ERROR;
    }
    int listen_fd = -1;
    if (vr_tcp_server_create((uint16_t)port, reactor->reuse_port, &listen_fd) != VR_SUCCESS)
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

void vr_reactor_shutdown(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *listener_conn, int listen_fd)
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
    //level-triggered; data.ptr == NULL marks it as the stop signal
    struct epoll_event stop_ev = {.events = EPOLLIN, .data.ptr = NULL};
    if (reactor->stop_fd >= 0 && epoll_ctl(reactor->epoll_fd, EPOLL_CTL_ADD, reactor->stop_fd, &stop_ev) == -1)
    {
        vr_perror("Error on adding stop eventfd to reactor");
        vr_reactor_shutdown(reactor, manager, listener_conn, listen_fd);
        return VR_ERROR;
    }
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
            if (ready_conn == NULL)
                continue; // stop eventfd: the loop condition handles it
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
