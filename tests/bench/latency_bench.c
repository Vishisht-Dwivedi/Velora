/*
 * latency_bench.c -- closed-loop PING/PONG round-trip latency for Velora.
 *
 *   latency_bench <host> <port> <connections> <seconds>
 *
 * Every connection keeps exactly ONE PING outstanding; RTT = send() to the
 * moment the matching PONG is read, measured with CLOCK_MONOTONIC and kept in
 * a 1 us-resolution histogram (up to 2 s, overflow bucket beyond).
 * Prints one machine-readable line:  RESULT {json}
 */
#define _POSIX_C_SOURCE 200809L
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define NB 2000000
static uint64_t hist[NB + 1];
static const uint8_t PING[8] = {0x57, 0x89, 1, 3, 0, 0, 0, 0};
static const uint8_t CONN[8] = {0x57, 0x89, 1, 1, 0, 0, 0, 0};

typedef struct { int fd; uint8_t buf[8]; int got; uint64_t t0; } cl;

static uint64_t now_ns(void)
{
    struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t);
    return (uint64_t)t.tv_sec * 1000000000ull + t.tv_nsec;
}

int main(int argc, char **argv)
{
    if (argc < 5) { fprintf(stderr, "usage: %s host port conns seconds\n", argv[0]); return 2; }
    const char *host = argv[1]; int port = atoi(argv[2]), n = atoi(argv[3]); double secs = atof(argv[4]);
    struct rlimit rl; if (getrlimit(RLIMIT_NOFILE, &rl) == 0) { rl.rlim_cur = rl.rlim_max; setrlimit(RLIMIT_NOFILE, &rl); }
    struct sockaddr_in a = {.sin_family = AF_INET, .sin_port = htons(port)};
    inet_pton(AF_INET, host, &a.sin_addr);
    cl *c = calloc(n, sizeof *c);
    int ep = epoll_create1(0);
    for (int i = 0; i < n; i++) {
        int fd = socket(AF_INET, SOCK_STREAM, 0), one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
        if (connect(fd, (void *)&a, sizeof a)) { perror("connect"); return 1; }
        uint8_t r[8];
        if (send(fd, CONN, 8, 0) != 8 || recv(fd, r, 8, MSG_WAITALL) != 8 || r[3] != 2) { fprintf(stderr, "handshake failed\n"); return 1; }
        fcntl(fd, F_SETFL, O_NONBLOCK);
        c[i].fd = fd;
        struct epoll_event e = {.events = EPOLLIN | EPOLLET, .data.u32 = (uint32_t)i};
        epoll_ctl(ep, EPOLL_CTL_ADD, fd, &e);
    }
    uint64_t start = now_ns(), end = start + (uint64_t)(secs * 1e9), total = 0, over = 0, errors = 0, sum = 0, mx = 0;
    for (int i = 0; i < n; i++) { c[i].t0 = now_ns(); send(c[i].fd, PING, 8, MSG_NOSIGNAL); }
    struct epoll_event evs[1024];
    while (now_ns() < end) {
        int k = epoll_wait(ep, evs, 1024, 10);
        for (int j = 0; j < k; j++) {
            cl *x = &c[evs[j].data.u32];
            for (;;) {
                ssize_t r = recv(x->fd, x->buf + x->got, 8 - x->got, 0);
                if (r <= 0) { if (r < 0 && errno == EAGAIN) break; errors++; break; }
                x->got += (int)r;
                if (x->got < 8) continue;
                uint64_t t = now_ns(); x->got = 0;
                if (x->buf[3] != 4) { errors++; continue; }
                uint64_t us = (t - x->t0) / 1000; if (t - x->t0 > mx) mx = t - x->t0;
                if (us >= NB) { hist[NB]++; over++; } else hist[us]++;
                sum += t - x->t0; total++;
                x->t0 = now_ns();
                if (send(x->fd, PING, 8, MSG_NOSIGNAL) != 8) errors++;
            }
        }
    }
    double el = (now_ns() - start) / 1e9;
    double pct[] = {50, 90, 99, 99.9, 99.99}; double pv[5] = {0}; uint64_t acc = 0; int pi = 0;
    for (int b = 0; b <= NB && pi < 5; b++) {
        acc += hist[b];
        while (pi < 5 && total && acc >= (uint64_t)(total * pct[pi] / 100.0 + 0.5)) pv[pi++] = b + 0.5;
    }
    printf("RESULT {\"conns\":%d,\"secs\":%.3f,\"samples\":%llu,\"rate\":%.0f,\"mean_us\":%.2f,"
           "\"p50_us\":%.1f,\"p90_us\":%.1f,\"p99_us\":%.1f,\"p999_us\":%.1f,\"p9999_us\":%.1f,"
           "\"max_us\":%.1f,\"over_2s\":%llu,\"errors\":%llu}\n",
           n, el, (unsigned long long)total, total / el, total ? sum / 1e3 / total : 0.0,
           pv[0], pv[1], pv[2], pv[3], pv[4], mx / 1e3, (unsigned long long)over, (unsigned long long)errors);
    return errors ? 1 : 0;
}
