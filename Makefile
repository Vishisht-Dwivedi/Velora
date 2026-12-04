CC = gcc

DEBUG_FLAGS = -DVR_DEBUG -g
RELEASE_FLAGS = -O3

CFLAGS = -Wall -Wextra -Iinclude -pthread

SRC = $(wildcard src/*.c src/event_loop/*.c src/core/*.c src/net/*.c src/conn/*.c src/shared/*.c src/protocol/*.c)

OUT = build/velora

debug:
	mkdir -p build
	$(CC) $(CFLAGS) $(DEBUG_FLAGS) $(SRC) -o $(OUT)

release:
	mkdir -p build
	$(CC) $(CFLAGS) $(RELEASE_FLAGS) $(SRC) -o $(OUT)

UNIT_SRC = tests/packet_view_test.c src/conn/ring_buffer.c src/protocol/parser.c \
           src/protocol/packet.c src/protocol/protocol.c src/core/error.c src/core/logger.c \
           src/shared/utilities.c

# packet-view unit tests, built with ASan/UBSan; --wrap=malloc lets the tests count allocations
unit:
	mkdir -p build
	$(CC) $(CFLAGS) -DVR_DEBUG -g -O1 -fsanitize=address,undefined -fno-omit-frame-pointer \
		-Wl,--wrap=malloc $(UNIT_SRC) -o build/packet_view_test
	./build/packet_view_test

all: debug
