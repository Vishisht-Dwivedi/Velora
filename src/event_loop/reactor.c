#include "velora/reactor.h"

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
