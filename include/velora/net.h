#ifndef VR_NET_H
#define VR_NET_H

#include <stdbool.h>
#include <stdint.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#define VR_IO_BUFFER_SIZE 4096
vr_result_t vr_tcp_server_create(uint16_t port, bool reuse_port, int *socket_fd);

typedef struct 
{
    int fd;
    struct sockaddr_in addr;
} vr_net_conn_t;

vr_result_t vr_tcp_accept(int server_fd, vr_net_conn_t *conn);

#endif