#!/usr/bin/env python3
"""
functional.py -- black-box protocol conformance suite for Velora.

Starts its own server (build/velora, or $VELORA_BIN) unless VELORA_EXTERNAL=1,
runs every check over real TCP, then verifies the server survived and shut down
cleanly (an ASan/UBSan/LSan build exits non-zero on any finding).

    python3 tests/functional.py [substring-filter]
    VELORA_BIN=build/velora_asan python3 tests/functional.py
"""
import os
import random
import socket
import struct
import sys
import threading
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "lib"))
from velora import *   # noqa

S = Suite("functional")
test = S.test


def ping_ok(s, stream=0):
    s.sendall(pkt(PING, stream))
    t, st, fl, pl, m, v = recv_pkt(s)
    return t == PONG and st == stream


# ------------------------------------------------------------------ handshake
@test("handshake", "CONNECT -> CONNECT_ACK, byte-exact")
def _():
    s = connect(handshake=False)
    s.sendall(pkt(CONNECT))
    got = recv_exact(s, 8)
    assert got == bytes.fromhex("5789010200000000"), got.hex()
    s.close()


@test("handshake", "packets before CONNECT are ignored (no reply, no close)")
def _():
    for t in (PING, STREAM_OPEN, PUBLISH, STREAM_CLOSE, PONG, ERROR, CONNECT_ACK):
        s = connect(handshake=False)
        s.sendall(pkt(t, 0, 0, b"zz" if t == PUBLISH else b""))
        assert expect_silence(s, 0.15), "reply or close for %s before CONNECT" % TYPE_NAMES[t]
        # and the connection is still usable afterwards
        s.sendall(pkt(CONNECT))
        assert recv_pkt(s)[0] == CONNECT_ACK
        assert ping_ok(s)
        s.close()


@test("handshake", "CONNECT carrying a payload is accepted")
def _():
    s = connect(handshake=False)
    s.sendall(pkt(CONNECT, payload=b"hello-velora" * 10))
    assert recv_pkt(s)[0] == CONNECT_ACK
    assert ping_ok(s)
    s.close()


@test("handshake", "CONNECT with non-zero stream id still ACKs on stream 0")
def _():
    s = connect(handshake=False)
    s.sendall(pkt(CONNECT, stream=42))
    t, st, *_ = recv_pkt(s)
    assert t == CONNECT_ACK and st == 0, (t, st)
    s.close()


@test("handshake", "duplicate CONNECT when established -> ERROR, connection survives")
def _():
    s = connect()
    s.sendall(pkt(CONNECT))
    assert recv_pkt(s)[0] == ERROR
    assert ping_ok(s)
    s.close()


@test("handshake", "client-originated reply types (CONNECT_ACK/PONG/OPEN_ACK) -> ERROR")
def _():
    s = connect()
    for t in (CONNECT_ACK, PONG, STREAM_OPEN_ACK):
        s.sendall(pkt(t))
        assert recv_pkt(s)[0] == ERROR, TYPE_NAMES[t]
    assert ping_ok(s)
    s.close()


# ------------------------------------------------------------------ ping
@test("ping", "PONG fields: magic, version, flags=0, payload_len=0")
def _():
    s = connect()
    s.sendall(pkt(PING))
    raw = recv_exact(s, 8)
    assert raw == bytes.fromhex("5789010400000000"), raw.hex()
    s.close()


@test("ping", "stream id is echoed (0,1,2,77,128,254,255)")
def _():
    s = connect()
    for st in (0, 1, 2, 77, 128, 254, 255):
        assert ping_ok(s, st), st
    s.close()


@test("ping", "valid flag combinations accepted; PONG carries flags=0")
def _():
    s = connect()
    for fl in (0, FLAG_COMPRESSED, FLAG_ACK_REQ, FLAG_COMPRESSED | FLAG_ACK_REQ):
        s.sendall(pkt(PING, 0, fl))
        t, st, f, *_ = recv_pkt(s)
        assert t == PONG and f == 0, (fl, t, f)
    s.close()


@test("ping", "PING carrying a payload is consumed; PONG has none")
def _():
    s = connect()
    s.sendall(pkt(PING, payload=bytes(range(200))))
    t, st, fl, pl, *_ = recv_pkt(s)
    assert t == PONG and pl == b""
    assert ping_ok(s)
    s.close()


@test("ping", "20,000 strictly sequential PING/PONG round trips")
def _():
    s = connect()
    for _i in range(20000):
        s.sendall(pkt(PING))
        assert recv_exact(s, 8)[3] == PONG
    s.close()


# ------------------------------------------------------------------ streams
@test("streams", "STREAM_OPEN allocates 1,2,3,4 in order")
def _():
    s = connect()
    ids = []
    for _i in range(4):
        s.sendall(pkt(STREAM_OPEN))
        t, st, *_ = recv_pkt(s)
        assert t == STREAM_OPEN_ACK
        ids.append(st)
    assert ids == [1, 2, 3, 4], ids
    s.close()


@test("streams", "allocation crosses 64-bit bitmap words exactly (ids 1..200)")
def _():
    s = connect()
    s.sendall(pkt(STREAM_OPEN) * 200)
    ids = []
    for _i in range(200):
        t, st, *_ = recv_pkt(s)
        assert t == STREAM_OPEN_ACK, t
        ids.append(st)
    assert ids == list(range(1, 201)), ids[:5]
    s.close()


@test("streams", "closed stream ids are reused, lowest first")
def _():
    s = connect()
    s.sendall(pkt(STREAM_OPEN) * 5)
    for _i in range(5):
        recv_pkt(s)
    s.sendall(pkt(STREAM_CLOSE, 4) + pkt(STREAM_CLOSE, 2))
    s.sendall(pkt(STREAM_OPEN))
    t, st, *_ = recv_pkt(s)
    assert (t, st) == (STREAM_OPEN_ACK, 2), (t, st)
    s.sendall(pkt(STREAM_OPEN))
    t, st, *_ = recv_pkt(s)
    assert (t, st) == (STREAM_OPEN_ACK, 4), (t, st)
    s.close()


@test("streams", "successful STREAM_CLOSE produces no reply (silent by design)")
def _():
    s = connect()
    s.sendall(pkt(STREAM_OPEN)); st = recv_pkt(s)[1]
    s.sendall(pkt(STREAM_CLOSE, st) + pkt(PING))
    t, *_ = recv_pkt(s)
    assert t == PONG, "got %s instead of the PONG: STREAM_CLOSE replied" % TYPE_NAMES.get(t, t)
    s.close()


@test("streams", "closing the default stream 0 -> ERROR, stream stays open")
def _():
    s = connect()
    s.sendall(pkt(STREAM_CLOSE, 0))
    assert recv_pkt(s)[0] == ERROR
    s.sendall(pkt(STREAM_CLOSE, 0))
    assert recv_pkt(s)[0] == ERROR
    assert ping_ok(s)
    s.close()


@test("streams", "closing a never-opened / already-closed stream -> ERROR")
def _():
    s = connect()
    s.sendall(pkt(STREAM_CLOSE, 200))
    assert recv_pkt(s)[0] == ERROR
    s.sendall(pkt(STREAM_OPEN)); st = recv_pkt(s)[1]
    s.sendall(pkt(STREAM_CLOSE, st))      # silent success
    s.sendall(pkt(STREAM_CLOSE, st))      # now double close
    assert recv_pkt(s)[0] == ERROR
    s.close()


@test("streams", "stream table exhaustion: 254 opens succeed, the 255th -> ERROR")
def _():
    s = connect()
    s.sendall(pkt(STREAM_OPEN) * 254)
    ids = [recv_pkt(s) for _ in range(254)]
    assert all(r[0] == STREAM_OPEN_ACK for r in ids)
    assert [r[1] for r in ids] == list(range(1, 255))
    s.sendall(pkt(STREAM_OPEN))
    assert recv_pkt(s)[0] == ERROR
    assert ping_ok(s)                      # connection survives
    s.sendall(pkt(STREAM_CLOSE, 10) + pkt(STREAM_OPEN))
    t, st, *_ = recv_pkt(s)
    assert (t, st) == (STREAM_OPEN_ACK, 10), (t, st)
    s.close()


@test("streams", "stream state is per-connection (no leakage between connections)")
def _():
    a, b = connect(), connect()
    a.sendall(pkt(STREAM_OPEN) * 3)
    for _i in range(3):
        recv_pkt(a)
    b.sendall(pkt(STREAM_OPEN))
    assert recv_pkt(b)[1] == 1            # b starts from scratch
    b.sendall(pkt(STREAM_CLOSE, 3))       # a's stream 3 is not b's
    assert recv_pkt(b)[0] == ERROR
    a.close(); b.close()


@test("streams", "PUBLISH to an unopened stream is accepted silently (no stream validation)")
def _():
    s = connect()
    s.sendall(pkt(PUBLISH, stream=200, payload=b"x" * 10) + pkt(PING))
    assert recv_pkt(s)[0] == PONG
    return "documents current behavior"


# ------------------------------------------------------------------ publish
PUBLISH_SIZES = [0, 1, 7, 8, 9, 63, 64, 65, 255, 256, 1023, 1024, 1025,
                 4087, 4088, 4089, 4095, 4096, 4097, 8191, 8192, 16383, 16384,
                 32767, 32768, 49152, 65471, 65472, 65527, 65528, 65529,
                 65533, 65534, 65535]


@test("publish", "payload sizes 0..65535 (%d boundary values) + PING marker" % len(PUBLISH_SIZES))
def _():
    s = connect(timeout=10)
    for n in PUBLISH_SIZES:
        s.sendall(pkt(PUBLISH, payload=bytes((i * 7) & 0xFF for i in range(n))) + pkt(PING))
        assert recv_pkt(s)[0] == PONG, n
    s.close()
    return "%d sizes" % len(PUBLISH_SIZES)


@test("publish", "each payload size on a fresh connection (fresh ring alignment)")
def _():
    for n in (0, 1, 4088, 4089, 4096, 65534, 65535):
        s = connect(timeout=5)
        s.sendall(pkt(PUBLISH, payload=b"\xAB" * n) + pkt(PING))
        assert recv_pkt(s)[0] == PONG, n
        s.close()


@test("publish", "all valid flag combinations on PUBLISH")
def _():
    s = connect()
    for fl in (0, 1, 2, 3):
        s.sendall(pkt(PUBLISH, 0, fl, b"data") + pkt(PING))
        assert recv_pkt(s)[0] == PONG, fl
    s.close()


@test("publish", "20 back-to-back maximum-size (65535 B) PUBLISH frames + PING")
def _():
    s = connect(timeout=20)
    blob = pkt(PUBLISH, payload=b"\x5a" * 65535)
    done = threading.Event()
    def tx():
        for _i in range(20):
            s.sendall(blob)
        s.sendall(pkt(PING))
        done.set()
    th = threading.Thread(target=tx); th.start()
    assert recv_pkt(s)[0] == PONG
    th.join(); s.close()


@test("publish", "random sizes 0..3000, 4000 frames: ring positions drift through every alignment")
def _():
    rnd = random.Random(1234)
    s = connect(timeout=20)
    sent = 0
    for batch in range(80):
        buf = bytearray()
        for _i in range(50):
            n = rnd.randint(0, 3000)
            buf += pkt(PUBLISH, rnd.randint(0, 255), rnd.randint(0, 3), bytes([n & 255]) * n)
        buf += pkt(PING)
        s.sendall(bytes(buf))
        assert recv_pkt(s)[0] == PONG, batch
        sent += 50
    s.close()
    return "%d frames" % sent


# ------------------------------------------------------------------ framing
@test("framing", "single packet split at EVERY byte offset (PING+PUBLISH+PING)")
def _():
    data = pkt(PING) + pkt(PUBLISH, payload=b"0123456789abcdef0123") + pkt(PING)
    for cut in range(1, len(data)):
        s = connect(timeout=5)
        s.sendall(data[:cut]); time.sleep(0.002); s.sendall(data[cut:])
        assert recv_pkt(s)[0] == PONG, cut
        assert recv_pkt(s)[0] == PONG, cut
        s.close()
    return "%d split points" % (len(data) - 1)


@test("framing", "three packets delivered one byte at a time")
def _():
    s = connect(timeout=10)
    data = pkt(PING) + pkt(STREAM_OPEN) + pkt(PUBLISH, payload=b"abcdef") + pkt(PING)
    for i in range(len(data)):
        s.send(data[i:i + 1]); time.sleep(0.001)
    got = [recv_pkt(s)[0] for _ in range(3)]
    assert got == [PONG, STREAM_OPEN_ACK, PONG], got
    s.close()


@test("framing", "random chunking (1..37 B) of 1,500 model-checked packets")
def _():
    rnd = random.Random(99)
    m = Model(); s = connect(); m.step(CONNECT, 0)
    buf, expect = bytearray(), []
    types = [PING, STREAM_OPEN, STREAM_CLOSE, PUBLISH, PUBLISH, PING, ERROR]
    for _i in range(1500):
        t = rnd.choice(types); st = rnd.randint(0, 6)
        pl = bytes(rnd.randint(0, 40)) if t == PUBLISH else b""
        buf += pkt(t, st, 0, pl)
        r = m.step(t, st)
        if r: expect.append(r)
    pos, got = 0, []
    def rx():
        for _e in expect:
            t, st, *_ = recv_pkt(s); got.append((t, st))
    th = threading.Thread(target=rx); th.start()
    while pos < len(buf):
        n = rnd.randint(1, 37); s.sendall(bytes(buf[pos:pos + n])); pos += n
    th.join(30)
    assert got == expect, "first mismatch at %d" % next(i for i, (a, b) in enumerate(zip(got, expect)) if a != b)
    s.close()
    return "%d replies" % len(expect)


@test("framing", "20,000 pipelined PINGs in one write -> 20,000 PONGs")
def _():
    s = connect(timeout=30)
    n = 20000
    th = threading.Thread(target=lambda: s.sendall(pkt(PING) * n)); th.start()
    raw = recv_exact(s, 8 * n); th.join()
    assert all(raw[i * 8 + 3] == PONG for i in range(n))
    s.close()


@test("framing", "mixed pipeline keeps request order (PING,OPEN,PING,OPEN,CLOSE,PING)")
def _():
    s = connect()
    s.sendall(pkt(PING, 3) + pkt(STREAM_OPEN) + pkt(PING, 4) + pkt(STREAM_OPEN)
              + pkt(STREAM_CLOSE, 1) + pkt(PING, 5))
    got = [recv_pkt(s)[:2] for _ in range(5)]
    assert got == [(PONG, 3), (STREAM_OPEN_ACK, 1), (PONG, 4), (STREAM_OPEN_ACK, 2), (PONG, 5)], got
    s.close()


# ------------------------------------------------------------------ invalid
def rejected(raw, handshake=True, label=""):
    s = connect(handshake=handshake)
    s.sendall(raw)
    ok = expect_closed(s, 3)
    s.close()
    assert ok, "connection not closed for %s" % label


@test("invalid", "bad magic is rejected (0x0000, 0xFFFF, 0x8957, 0x5788, 0x578A)")
def _():
    for m in (0x0000, 0xFFFF, 0x8957, 0x5788, 0x578A):
        rejected(pkt(PING, magic=m), label=hex(m))


@test("invalid", "bad version is rejected (0, 2, 255)")
def _():
    for v in (0, 2, 255):
        rejected(pkt(PING, version=v), label="v%d" % v)


@test("invalid", "bad type is rejected (0, 10, 11, 127, 255)")
def _():
    for t in (0, 10, 11, 127, 255):
        rejected(pkt(t), label="type %d" % t)


@test("invalid", "each reserved flag bit is rejected (bits 2..7, and 0xFF)")
def _():
    for fl in (4, 8, 16, 32, 64, 128, 0xFF, 0x04 | FLAG_ACK_REQ):
        rejected(pkt(PING, 0, fl), label="flags %#x" % fl)


@test("invalid", "violations are rejected in INIT state too (no CONNECT yet)")
def _():
    rejected(pkt(PING, magic=0xBEEF), handshake=False, label="bad magic pre-CONNECT")
    rejected(pkt(99), handshake=False, label="bad type pre-CONNECT")


@test("invalid", "violation after many valid packets still closes")
def _():
    s = connect()
    s.sendall(pkt(PING) * 50)
    for _i in range(50): recv_pkt(s)
    s.sendall(pkt(PING, magic=0))
    assert expect_closed(s, 3)
    s.close()


@test("invalid", "invalid header split across two segments is still caught")
def _():
    raw = pkt(PING, version=7)
    s = connect(); s.sendall(raw[:3]); time.sleep(0.05); s.sendall(raw[3:])
    assert expect_closed(s, 3)
    s.close()


@test("invalid", "random garbage / plain-text protocols are rejected")
def _():
    rnd = random.Random(5)
    for raw in (b"GET / HTTP/1.1\r\nHost: x\r\n\r\n", b"\x16\x03\x01\x02\x00\x01\x00\x01\xfc",
                bytes(rnd.randrange(256) for _ in range(64)), b"\xFF" * 8, b"\x00" * 8):
        rejected(raw, handshake=False, label=repr(raw[:12]))


@test("invalid", "partial header then disconnect leaves the server healthy")
def _():
    for cut in range(1, 8):
        s = connect(handshake=False); s.sendall(pkt(PING)[:cut]); s.close()
    assert alive()


@test("invalid", "garbage on one connection does not disturb a neighbour")
def _():
    good = connect()
    for _i in range(20):
        bad = connect(handshake=False); bad.sendall(b"\xde\xad\xbe\xef" * 4); bad.close()
        assert ping_ok(good)
    good.close()


@test("invalid", "[observe] PONG queued in the same write as a violation")
def _():
    s = connect()
    s.sendall(pkt(PING) + pkt(PING, magic=1))
    s.settimeout(2)
    got = b""
    try:
        while True:
            d = s.recv(64)
            if not d: break
            got += d
    except (socket.timeout, ConnectionResetError):
        pass
    s.close()
    return "PONG before violation %s (%d bytes)" % ("delivered" if got else "dropped", len(got))


# ------------------------------------------------------------------ lifecycle
SRV = None   # set by main() when this script owns the server process


@test("lifecycle", "requests sent just before a half-close (SHUT_WR) are still answered")
def _():
    # Regression test for Fix 2 (peer_eof): recv()==0 no longer closes at once; the
    # reactor finishes parsing the read ring, flushes the write ring, then closes.
    # (Previously the unparsed bytes and queued replies were discarded.) Whether data
    # and FIN land in the same epoll wakeup is a scheduling race, so use a burst
    # big enough (40 KB) that the FIN is almost always already queued.
    lost = []
    for _t in range(8):
        n = 5000
        s = connect(timeout=3)
        s.sendall(pkt(PING) * n); s.shutdown(socket.SHUT_WR)
        got = b""
        try:
            while True:
                d = s.recv(65536)
                if not d: break
                got += d
        except (socket.timeout, ConnectionResetError):
            pass
        s.close()
        if len(got) // 8 != n: lost.append("%d/%d" % (len(got) // 8, n))
    assert alive()
    assert not lost, "PONGs lost after half-close in %d/8 trials (%s)" % (len(lost), ", ".join(lost[:4]))


@test("lifecycle", "idle connection (no idle timeout) still works after 3 s")
def _():
    s = connect(); time.sleep(3); assert ping_ok(s); s.close()


@test("lifecycle", "abrupt RST close mid-packet and with responses pending")
def _():
    lin = struct.pack("ii", 1, 0)
    for _i in range(50):
        s = connect(rcvbuf=4096)
        s.sendall(pkt(PUBLISH, payload=b"y" * 3000)[:1500])
        s.sendall(pkt(PING) * 2000)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, lin); s.close()
    assert alive()


@test("lifecycle", "1,000 connect/disconnect cycles without ever speaking")
def _():
    for _i in range(1000):
        socket.create_connection((HOST, PORT), timeout=3).close()
    assert alive()


@test("lifecycle", "100 handshaken connections opened then dropped together")
def _():
    cs = [connect() for _ in range(100)]
    for c in cs: c.close()
    assert alive()


# ------------------------------------------------------------------ concurrency
@test("concurrency", "300 interleaved connections each get isolated stream tables")
def _():
    cs = [connect() for _ in range(300)]
    for i, c in enumerate(cs): c.sendall(pkt(STREAM_OPEN) * (i % 7 + 1))
    for i, c in enumerate(cs):
        ids = [recv_pkt(c)[1] for _ in range(i % 7 + 1)]
        assert ids == list(range(1, i % 7 + 2)), (i, ids)
    for c in cs: c.close()


@test("concurrency", "32 threads x 500 ping/pong on separate connections")
def _():
    errs = []
    def w():
        try:
            s = connect(timeout=20)
            for _i in range(500):
                s.sendall(pkt(PING)); assert recv_exact(s, 8)[3] == PONG
            s.close()
        except Exception as e:
            errs.append(repr(e))
    ths = [threading.Thread(target=w) for _ in range(32)]
    [t.start() for t in ths]; [t.join() for t in ths]
    assert not errs, errs[:3]


@test("concurrency", "slow-drip client does not delay a fast client")
def _():
    slow = connect(); fast = connect()
    stop = threading.Event()
    def drip():
        d = pkt(PUBLISH, payload=b"s" * 500)
        while not stop.is_set():
            for i in range(len(d)):
                if stop.is_set(): return
                try: slow.send(d[i:i + 1])
                except OSError: return
                time.sleep(0.0005)
    th = threading.Thread(target=drip); th.start()
    worst = 0.0
    for _i in range(200):
        t0 = time.perf_counter(); assert ping_ok(fast); worst = max(worst, time.perf_counter() - t0)
    stop.set(); th.join(); slow.close(); fast.close()
    assert worst < 0.25, "worst %.1f ms" % (worst * 1e3)
    return "worst fast-client RTT %.2f ms" % (worst * 1e3)


# ------------------------------------------------------------------ signals
@test("signals", "server survives SIGSTOP/SIGCONT (EINTR from epoll_wait is retried)")
def _():
    # Regression test for Fix 3: vr_reactor_wait() now returns VR_INTERRUPTED on EINTR
    # and the loop continues. (Previously any stop/continue, debugger attach or
    # strace -p shut the server down.)
    if SRV is None:
        return "skipped (external server)"
    import signal as _sig
    time.sleep(0.5)                  # let the reactor go idle, blocked in epoll_wait
    os.kill(SRV.pid, _sig.SIGSTOP); time.sleep(0.1); os.kill(SRV.pid, _sig.SIGCONT)
    time.sleep(0.4)
    up = SRV.running() and alive()
    if not up:                       # restart so the rest of the run is meaningful
        SRV.proc.wait(); SRV.start()
    assert up, "server process exited after SIGSTOP/SIGCONT"


# ------------------------------------------------------------------ main
def main():
    only = sys.argv[1] if len(sys.argv) > 1 else None
    global SRV
    srv = None
    if os.environ.get("VELORA_EXTERNAL") != "1":
        srv = SRV = ServerProcess().start()
        print("server pid %d (%s)" % (srv.pid, srv.binary))
    passed, total = S.run(only)
    healthy = alive()
    crashed = srv is not None and not srv.running()
    print("\n%d/%d checks passed" % (passed, total))
    print("server alive after suite: %s" % ("YES" if healthy and not crashed else "NO  <-- crash"))
    code = 0
    if srv is not None:
        rc, err = srv.stop()
        print("server shutdown exit code: %s" % rc)
        if rc not in (0, None):
            code = 1
            print(err[-3000:])
    S.save(os.path.join(os.path.dirname(os.path.abspath(__file__)), "results", "functional.json"))
    sys.exit(0 if passed == total and healthy and not crashed and code == 0 else 1)


if __name__ == "__main__":
    main()
