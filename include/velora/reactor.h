#include "common.h"
#include "error.h"
#include "logger.h"
#include "net.h"
#include "socket_utils.h"
#include <sys/epoll.h>
#include <fcntl.h>
#include "velora/protocol.h"
#include "velora/parser.h"
#define VR_REACTOR_MAX_EVENTS 1024
#ifndef VR_READ_BUDGET_BYTES
#define VR_READ_BUDGET_BYTES (256 * 1024)
#endif

typedef struct
{
    int reserve_fd;
    bool accept_backlog_pending;
    bool fd_released;
    int epoll_fd;
    struct epoll_event events[VR_REACTOR_MAX_EVENTS];
    int ready_events;
} vr_reactor_t;

typedef enum
{
    VR_ENQ_OK,      // serialized into the write ring; response freed
    VR_ENQ_NOSPACE, // write ring at max and full; response NOT freed, retry later
    VR_ENQ_ERROR    // unrecoverable
} vr_enqueue_status_t;

typedef enum
{
    VR_WR_EMPTY,   /* write ring fully flushed */
    VR_WR_PENDING, /* send() hit EAGAIN; bytes remain in the write ring */
    VR_WR_CLOSED   /* connection was closed (and freed) */
} vr_write_status_t;

typedef enum
{
    VR_READ_DRAINED,   /* recv() returned EAGAIN: kernel buffer is empty */
    VR_READ_RING_FULL, /* ring is at max capacity and full: parse before reading more */
    VR_READ_BUDGET,    /* per-wakeup budget exhausted: kernel may still hold data */
    VR_READ_EOF,       /* peer sent FIN: nothing more will arrive (Fix 2) */
    VR_READ_CLOSED     /* connection was closed (and freed) */
} vr_read_status_t;

vr_result_t vr_reactor_create(vr_reactor_t *reactor);
vr_result_t vr_reactor_destroy(vr_reactor_t *reactor);
vr_result_t vr_reactor_add(vr_reactor_t *reactor, vr_connection_t *conn, u_int32_t events);
vr_result_t vr_reactor_wait(vr_reactor_t *reactor, int timeout);
vr_result_t vr_reactor_remove(vr_reactor_t *reactor, vr_connection_t *conn);
vr_result_t vr_reactor_loop(vr_reactor_t *reactor, vr_connection_manager_t *manager, int port);
vr_result_t vr_reactor_modify(vr_reactor_t *reactor, vr_connection_t *conn, uint32_t events);