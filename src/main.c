#include "velora/common.h"
#include "velora/logger.h"
#include "velora/net.h"
#include "velora/socket_utils.h"
#include "velora/error.h"
#include <unistd.h>
#include <getopt.h>
#include "velora/reactor.h"
#include "velora/conn.h"


void handle_shutdown(int signal)
{
    (void)signal;
    static const char msg[] = "Shutdown requested\n";
    ssize_t ignored = write(STDOUT_FILENO, msg, sizeof(msg) - 1);
    (void)ignored;
    running_status = SHUTDOWN_REQUESTED;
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

int main()
{
    setup_signals();
    vr_log_init();
    vr_reactor_t reactor;
    vr_connection_manager_t manager;
    //intialize connection manager with max conns
    if (vr_connection_manager_init(&manager, VR_MAX_CONNECTIONS) != VR_SUCCESS)
    {
        vr_log_close();
        return 1;
    }
    vr_result_t res = vr_reactor_loop(&reactor, &manager, 22409);
    if (res != VR_SUCCESS)
        vr_log(VR_LOG_ERROR, "velora: failed to start or run on port %d (see log in debug builds)\n", 222409);

    //destroy connection manager and free all conns
    vr_connection_manager_destroy(&manager);
    vr_log_close();
    return (res == VR_SUCCESS) ? 0 : 1;
}