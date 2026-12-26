#include "velora/common.h"
#include "velora/logger.h"
#include "velora/net.h"
#include "velora/socket_utils.h"
#include "velora/error.h"
#include <unistd.h>
#include <getopt.h>
#include "velora/reactor.h"
#include "velora/conn.h"
#include <malloc.h>
#include <stdlib.h>
#include <stdio.h>
#include <pthread.h>
#include <sys/eventfd.h>
#include <sys/resource.h>
#include <limits.h>

#define PREALLOC_SIZE (64UL * 1024 * 1024)
#define VR_PORT 22409
#define VR_MAX_THREADS 64

//written once before the signal handlers are installed
static int g_stop_fd = -1;

//everything one reactor thread owns; aligned so threads never share a cache line
typedef struct
{
    _Alignas(64) vr_reactor_t reactor;
    vr_connection_manager_t manager;
    pthread_t thread;
    vr_result_t result;
} vr_worker_t;

static void *worker_run(void *arg)
{
    vr_worker_t *w = arg;
    w->result = VR_ERROR;
    if (vr_connection_manager_init(&w->manager, VR_MAX_CONNECTIONS) == VR_SUCCESS)
    {
        w->result = vr_reactor_loop(&w->reactor, &w->manager, VR_PORT);
        vr_connection_manager_destroy(&w->manager);
    }
    //one reactor failing takes the whole server down instead of running short-handed
    if (w->result != VR_SUCCESS)
        vr_reactor_request_stop(g_stop_fd);
    return NULL;
}

//SO_REUSEPORT would let a second server join the port silently, so check that it is free first
static bool port_is_free(uint16_t port)
{
    int fd = -1;
    if (vr_tcp_server_create(port, false, &fd) != VR_SUCCESS)
        return false;
    close(fd);
    return true;
}

//--threads N; returns false on bad arguments
static bool parse_args(int argc, char **argv, int *threads)
{
    static const struct option opts[] = {
        {"threads", required_argument, NULL, 't'},
        {NULL, 0, NULL, 0},
    };
    int c;
    while ((c = getopt_long(argc, argv, "", opts, NULL)) != -1)
    {
        if (c != 't')
            return false;
        char *end = NULL;
        long n = strtol(optarg, &end, 10);
        if (end == optarg || *end != '\0' || n < 1 || n > VR_MAX_THREADS)
            return false;
        *threads = (int)n;
    }
    return optind == argc;
}

static void preallocate_heap(void)
{
    mallopt(M_MMAP_MAX, 0);
    mallopt(M_TRIM_THRESHOLD, -1);

    void *memory = malloc(PREALLOC_SIZE);
    if (!memory)
    {
        perror("malloc");
        exit(EXIT_FAILURE);
    }
    volatile char *p = memory;
    for (size_t i = 0; i < PREALLOC_SIZE; i += 4096)
        p[i] = 0;
    free(memory);
}

void handle_shutdown(int signal)
{
    (void)signal;
    static const char msg[] = "Shutdown requested\n";
    ssize_t ignored = write(STDOUT_FILENO, msg, sizeof(msg) - 1);
    (void)ignored;
    vr_reactor_request_stop(g_stop_fd);
}

static void setup_signals(void)
{
    struct sigaction sa = { 0 };
    sa.sa_handler = &handle_shutdown;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0; 
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
}

int main(int argc, char **argv)
{
    int threads = 1;
    if (!parse_args(argc, argv, &threads))
    {
        fprintf(stderr, "usage: %s [--threads N]  (1..%d, default 1)\n", argv[0], VR_MAX_THREADS);
        return 2;
    }
    //warms the main thread's heap only; other threads allocate from their own arenas
    preallocate_heap();
    if ((g_stop_fd = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK)) == -1)
    {
        perror("eventfd");
        return 1;
    }
    setup_signals();
    vr_log_init();

    vr_worker_t *workers = aligned_alloc(_Alignof(vr_worker_t), (size_t)threads * sizeof(vr_worker_t));
    if (workers == NULL || (threads > 1 && !port_is_free(VR_PORT)))
    {
        fprintf(stderr, "velora: failed to start on port %d\n", VR_PORT);
        free(workers);
        close(g_stop_fd);
        vr_log_close();
        return 1;
    }
    memset(workers, 0, (size_t)threads * sizeof(vr_worker_t));
    struct rlimit lim;
    int fd_ceiling = 0;
    if (threads > 1 && getrlimit(RLIMIT_NOFILE, &lim) == 0 && lim.rlim_cur <= INT_MAX &&
        lim.rlim_cur > (rlim_t)threads)
        fd_ceiling = (int)lim.rlim_cur - threads;
    for (int i = 0; i < threads; i++)
    {
        workers[i].reactor.fd_ceiling = fd_ceiling;
        workers[i].reactor.stop_fd = g_stop_fd;
        workers[i].reactor.reuse_port = threads > 1;
    }

    //worker 0 runs on the main thread, so --threads 1 creates no threads at all
    int started = 1;
    bool spawn_failed = false;
    for (; started < threads; started++)
    {
        if (pthread_create(&workers[started].thread, NULL, worker_run, &workers[started]) != 0)
        {
            fprintf(stderr, "velora: could not create thread %d\n", started);
            spawn_failed = true;
            vr_reactor_request_stop(g_stop_fd);
            break;
        }
    }
    if (!spawn_failed)
        worker_run(&workers[0]);
    else
        workers[0].result = VR_ERROR;

    bool ok = workers[0].result == VR_SUCCESS && !spawn_failed;
    for (int i = 1; i < started; i++)
    {
        pthread_join(workers[i].thread, NULL);
        ok = ok && workers[i].result == VR_SUCCESS;
    }
    if (!ok)
        fprintf(stderr, "velora: failed to start or run on port %d\n", VR_PORT);

    free(workers);
    //g_stop_fd is left open on purpose: a late signal must not write to a reused descriptor
    vr_log_close();
    return ok ? 0 : 1;
}
