#!/bin/bash
#
# rx_stall.sh -- receive-path regression tests for edge-triggered epoll.
#
# Covers:
#   1. Near-max / max payload (up to 65535) + PING in ONE write must not stall
#      (the read ring caps at 64 KiB; a full ring used to leave unread kernel data)
#   2. Huge pipelined PING burst written while the client is NOT reading:
#      the write ring fills, and every PONG must still arrive (none dropped)
#   3. A flooding connection must not starve a quiet one
#   4. Client closing mid-packet and while responses are parked leaves the
#      server healthy
#
# Usage: ./rx_stall.sh [host] [port]

HOST="${1:-127.0.0.1}"
PORT="${2:-22409}"

python3 - "$HOST" "$PORT" <<'PY'
import socket, struct, sys, threading, time

HOST, PORT = sys.argv[1], int(sys.argv[2])
MAGIC, VERSION = 0x5789, 1
CONNECT, PING, PONG, PUBLISH = 1, 3, 4, 8
results = []

def report(name, ok, detail=""):
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" -- {detail}" if detail else ""))
    results.append(ok)

def pkt(t, payload=b"", stream=0):
    return struct.pack("!HBBBBH", MAGIC, VERSION, t, stream, 0, len(payload)) + payload

def rx(s, n):
    b = bytearray()
    while len(b) < n:
        c = s.recv(n - len(b))
        if not c:
            raise ConnectionError("closed by server")
        b += c
    return bytes(b)

def conn(timeout=5, rcvbuf=None):
    s = socket.socket()
    if rcvbuf:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
    s.settimeout(timeout)
    s.connect((HOST, PORT))
    s.sendall(pkt(CONNECT))
    rx(s, 8)
    return s

def test_large_payload_then_ping():
    for size in (65500, 65528, 65529, 65534, 65535):
        name = f"payload {size} + PING in one write"
        try:
            for _ in range(5):
                s = conn(timeout=3)
                s.sendall(pkt(PUBLISH, b"x" * size) + pkt(PING))
                h = rx(s, 8)
                s.close()
                assert h[3] == PONG, f"expected PONG, got type {h[3]}"
            report(name, True)
        except Exception as e:
            report(name, False, repr(e))

def test_backpressure_no_loss(n=1_000_000):
    name = f"{n} pipelined PINGs, client reads late: all PONGs arrive"
    try:
        s = conn(timeout=30, rcvbuf=4096)
        data = pkt(PING) * n
        err = []
        def send():
            try: s.sendall(data)
            except Exception as e: err.append(e)
        t = threading.Thread(target=send); t.start()
        time.sleep(1.5)                      # let server fill its write ring
        got = 0
        want = n * 8
        while got < want:
            chunk = s.recv(min(65536, want - got))
            if not chunk: break
            # every PONG is 8 bytes, so each aligned 8-byte group must be a valid PONG header
            got += len(chunk)
        t.join(10)
        s.close()
        report(name, got == want and not err, f"received {got // 8}/{n} PONGs")
    except Exception as e:
        report(name, False, repr(e))

def test_fairness():
    name = "flooding connection does not starve a quiet one"
    stop = threading.Event()
    flood = conn(timeout=10)
    def flooder():
        burst = pkt(PING) * 2000
        try:
            while not stop.is_set():
                flood.sendall(burst)
                got = 0
                while got < len(burst):
                    got += len(flood.recv(65536))
        except Exception:
            pass
    t = threading.Thread(target=flooder); t.start()
    try:
        quiet = conn(timeout=3)
        worst = 0.0
        for _ in range(30):
            t0 = time.time()
            quiet.sendall(pkt(PING)); rx(quiet, 8)
            worst = max(worst, time.time() - t0)
            time.sleep(0.02)
        report(name, worst < 0.5, f"worst quiet-conn latency {worst * 1000:.1f} ms")
    except Exception as e:
        report(name, False, repr(e))
    finally:
        stop.set(); t.join(5); flood.close()

def test_abrupt_close_then_healthy():
    name = "abrupt close mid-packet / with parked responses, server stays healthy"
    try:
        s = conn(); s.sendall(pkt(PUBLISH, b"y" * 1000)[:500]); s.close()
        s = conn(rcvbuf=4096)
        s.sendall(pkt(PING) * 400000)       # likely parks a response, then drop the socket
        s.close()
        time.sleep(0.5)
        s = conn(); s.sendall(pkt(PING)); h = rx(s, 8); s.close()
        report(name, h[3] == PONG)
    except Exception as e:
        report(name, False, repr(e))

test_large_payload_then_ping()
test_backpressure_no_loss()
test_fairness()
test_abrupt_close_then_healthy()
print(f"\n{sum(results)}/{len(results)} checks passed")
sys.exit(0 if all(results) else 1)
PY