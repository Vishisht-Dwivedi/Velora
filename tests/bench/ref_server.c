/*
 * ref_server.c -- minimal reference server used as a THROUGHPUT CEILING.
 *
 * Speaks just enough of the Velora wire protocol (CONNECT -> CONNECT_ACK,
 * PING -> PONG, everything else skipped) that the unmodified Velora benchmark
 * clients run against it. It is deliberately the cheapest reasonable design
 * on the same single-threaded epoll model:
 *   - one shared 64 KiB receive buffer (no per-connection ring buffers)
 *   - 8-byte header state per connection, payloads skipped, never copied
 *   - no validation, no stream table, no response allocation
 * Comparing Velora to it shows how much of the achievable rate for this
 * hardware/kernel the real engine reaches. It is NOT a correct Velora server.
 *
 *   ref_server [port]        (default 22410)
 */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <unistd.h>

typedef struct {
    int fd;
    uint8_t hdr[8];
    uint8_t hlen;
    uint32_t skip;          /* payload bytes still to skip */
    uint8_t *pend;          /* unsent response bytes (peer not reading) */
    size_t pend_len;
} rconn;

static volatile sig_atomic_t stop;
static void on_sig(int s) { (void)s; stop = 1; }
static uint8_t rx[65536], tx[65536];

static const uint8_t ACK[8]  = {0x57, 0x89, 1, 2, 0, 0, 0, 0};
static const uint8_t PONG[8] = {0x57, 0x89, 1, 4, 0, 0, 0, 0};

static void close_conn(int ep, rconn *c)
{
    epoll_ctl(ep, EPOLL_CTL_DEL, c->fd, NULL);
    close(c->fd);
    free(c->pend);
    free(c);
}

/* returns 0 ok, 1 would block (pending output), -1 closed */
static int flush_out(int ep, rconn *c, const uint8_t *buf, size_t n)
{
    if (n == 0) return 0;
    ssize_t s = send(c->fd, buf, n, MSG_NOSIGNAL);
    if (s == (ssize_t)n) return 0;
    if (s < 0 && errno != EAGAIN && errno != EWOULDBLOCK) return -1;
    size_t done = s > 0 ? (size_t)s : 0;
    c->pend = realloc(c->pend, c->pend_len + n - done);
    memcpy(c->pend + c->pend_len, buf + done, n - done);
    c->pend_len += n - done;
    struct epoll_event ev = {.events = EPOLLIN | EPOLLOUT | EPOLLET, .data.ptr = c};
    epoll_ctl(ep, EPOLL_CTL_MOD, c->fd, &ev);
    return 1;
}

static void service(int ep, rconn *c)
{
    for (;;) {
        if (c->pend_len) {                                   /* drain old output first */
            ssize_t s = send(c->fd, c->pend, c->pend_len, MSG_NOSIGNAL);
            if (s < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) return;
                close_conn(ep, c); return;
            }
            memmove(c->pend, c->pend + s, c->pend_len - s);
            c->pend_len -= (size_t)s;
            if (c->pend_len) return;
        }
        ssize_t n = recv(c->fd, rx, sizeof rx, 0);
        if (n == 0) { close_conn(ep, c); return; }
        if (n < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) return;
            close_conn(ep, c); return;
        }
        size_t i = 0, out = 0;
        while (i < (size_t)n) {
            if (c->skip) {
                size_t k = (size_t)n - i < c->skip ? (size_t)n - i : c->skip;
                c->skip -= (uint32_t)k; i += k; continue;
            }
            while (c->hlen < 8 && i < (size_t)n) c->hdr[c->hlen++] = rx[i++];
            if (c->hlen < 8) break;
            c->hlen = 0;
            c->skip = ((uint32_t)c->hdr[6] << 8) | c->hdr[7];
            if (c->hdr[3] == 1)      { memcpy(tx + out, ACK, 8);  out += 8; }
            else if (c->hdr[3] == 3) { memcpy(tx + out, PONG, 8); out += 8; }
        }
        int r = flush_out(ep, c, tx, out);
        if (r < 0) { close_conn(ep, c); return; }
        if (r > 0) return;
    }
}

int main(int argc, char **argv)
{
    int port = argc > 1 ? atoi(argv[1]) : 22410;
    struct rlimit rl;
    if (getrlimit(RLIMIT_NOFILE, &rl) == 0) { rl.rlim_cur = rl.rlim_max; setrlimit(RLIMIT_NOFILE, &rl); }
    struct sigaction sa = {0}; sa.sa_handler = on_sig; sigaction(SIGINT, &sa, NULL); sigaction(SIGTERM, &sa, NULL);

    int lf = socket(AF_INET, SOCK_STREAM, 0), one = 1;
    setsockopt(lf, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    struct sockaddr_in a = {.sin_family = AF_INET, .sin_port = htons(port), .sin_addr.s_addr = htonl(INADDR_ANY)};
    if (bind(lf, (void *)&a, sizeof a) || listen(lf, SOMAXCONN)) { perror("bind/listen"); return 1; }
    fcntl(lf, F_SETFL, O_NONBLOCK);
    int ep = epoll_create1(0);
    struct epoll_event ev = {.events = EPOLLIN | EPOLLET, .data.ptr = NULL};
    epoll_ctl(ep, EPOLL_CTL_ADD, lf, &ev);

    struct epoll_event evs[1024];
    while (!stop) {
        int n = epoll_wait(ep, evs, 1024, -1);
        if (n < 0) { if (errno == EINTR) continue; break; }
        for (int i = 0; i < n; i++) {
            rconn *c = evs[i].data.ptr;
            if (c == NULL) {
                for (;;) {
                    int fd = accept(lf, NULL, NULL);
                    if (fd < 0) break;
                    fcntl(fd, F_SETFL, O_NONBLOCK);
                    rconn *nc = calloc(1, sizeof *nc); nc->fd = fd;
                    struct epoll_event e = {.events = EPOLLIN | EPOLLET, .data.ptr = nc};
                    epoll_ctl(ep, EPOLL_CTL_ADD, fd, &e);
                }
            } else service(ep, c);
        }
    }
    return 0;
}
