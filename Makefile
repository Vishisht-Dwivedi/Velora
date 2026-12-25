CC = gcc

DEBUG_FLAGS = -DVR_DEBUG -g
RELEASE_FLAGS = -O3 -flto
SAN_FLAGS = -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer -fno-sanitize-recover=undefined

CFLAGS = -Wall -Wextra -Iinclude -pthread

SRC = $(wildcard src/*.c src/event_loop/*.c src/core/*.c src/net/*.c src/conn/*.c src/shared/*.c src/protocol/*.c)

OUT = build/velora

debug:
	mkdir -p build
	$(CC) $(CFLAGS) $(DEBUG_FLAGS) $(SRC) -o $(OUT)

release:
	mkdir -p build
	$(CC) $(CFLAGS) $(RELEASE_FLAGS) $(SRC) -o $(OUT)

# the real server built with ASan + UBSan + LSan; the integration suites can run against it
asan:
	mkdir -p build
	$(CC) $(CFLAGS) $(SAN_FLAGS) $(SRC) -o build/velora_asan

# ---------------------------------------------------------------- unit tests
PV_SRC = tests/packet_view_test.c src/conn/ring_buffer.c src/protocol/parser.c \
         src/protocol/packet.c src/protocol/protocol.c src/core/error.c src/core/logger.c \
         src/shared/utilities.c
CORE_SRC = tests/unit_core_test.c src/conn/ring_buffer.c src/protocol/parser.c \
           src/protocol/packet.c src/protocol/protocol.c src/net/socket_utils.c \
           src/core/error.c src/core/logger.c src/shared/utilities.c
UNIT_FLAGS = -DVR_DEBUG -g -O1 -fsanitize=address,undefined -fno-omit-frame-pointer

# packet-view unit tests, built with ASan/UBSan; --wrap=malloc lets the tests count allocations
# core unit tests: ring buffer, recvmsg() path, packet codec, protocol FSM
unit:
	mkdir -p build
	$(CC) $(CFLAGS) $(UNIT_FLAGS) -Wl,--wrap=malloc $(PV_SRC) -o build/packet_view_test
	./build/packet_view_test
	$(CC) $(CFLAGS) $(UNIT_FLAGS) $(CORE_SRC) -o build/unit_core_test
	./build/unit_core_test

# ------------------------------------------------------------ test clients
TOOLS = build/tools/packet_throughput build/tools/throughput_pingpong build/tools/throughput_c \
        build/tools/conn_flood build/tools/latency_bench build/tools/ref_server
TOOL_FLAGS = -D_POSIX_C_SOURCE=200809L -O3 -Wall -Wextra

tools: $(TOOLS)

build/tools/%: tests/%.c
	mkdir -p build/tools
	$(CC) $(TOOL_FLAGS) -o $@ $<
build/tools/%: tests/bench/%.c
	mkdir -p build/tools
	$(CC) $(TOOL_FLAGS) -o $@ $<

# ------------------------------------------------------------------ suites
# test        : unit + functional + fuzz + stress + legacy shell suites (release server)
# test-asan   : the same integration suites against the sanitizer-instrumented server
# bench       : full benchmark sweep -> tests/results/bench_*.json
# plots       : render graphs -> docs/benchmarks/*.png
test: release tools unit
	./tests/run_all.sh

test-asan: asan unit
	VELORA_BIN=build/velora_asan ./tests/run_all.sh --asan

bench: release tools
	python3 tests/bench/bench.py all

plots:
	python3 tests/bench/plot.py

# mutation   : inject 11 deliberate bugs into a scratch copy and check the suite catches each (~8 min)
mutation: release tools
	python3 tests/mutation.py

all: debug

.PHONY: debug release asan unit tools test test-asan bench plots mutation all
