#ifndef VR_COMMON_H
#define VR_COMMON_H

#include <stdio.h>
#include <stdlib.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>
#include <string.h>
#include <sys/types.h>
#include <signal.h>
#include <assert.h>
#include <stdatomic.h>

enum State
{
    RUNNING,
    SHUTDOWN_REQUESTED,
    EXITED
};

typedef enum
{
    VR_SUCCESS,
    VR_ERROR,
    VR_INTERRUPTED,
    VR_EMPTY 
} vr_result_t;
//VR_EMPTY is used to indicate empty socket

//read by every reactor thread and written from the signal handler; lock-free, so async-signal-safe
extern atomic_int running_status;

void handle_shutdown(int signal);
#include "shared/utilities.h"

#endif