#ifndef VR_REACTOR_INTERNAL_H
#define VR_REACTOR_INTERNAL_H

#include "velora/reactor.h"

void vr_reactor_close_connection(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *conn);
vr_write_status_t vr_reactor_drain_writes(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *conn);
void vr_reactor_service_reads(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *conn, bool *closed, bool *rearm);
bool vr_reactor_process_packets(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *conn, bool *closed);
void vr_reactor_handle_client_event(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *conn, uint32_t events);
void vr_reactor_handle_listener_event(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *listener_conn);
vr_result_t vr_reactor_bootstrap_listener(vr_reactor_t *reactor, int port, vr_connection_t **out_listener_conn, int *out_listen_fd);
void vr_reactor_shutdown(vr_reactor_t *reactor, vr_connection_manager_t *manager, vr_connection_t *listener_conn, int listen_fd);

#endif
