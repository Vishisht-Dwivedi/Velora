#!/usr/bin/env python3
"""
fuzz.py -- deterministic, seeded fuzzing of a live Velora server.

  1. exhaustive header-field sweeps with a model oracle
       every type 0..255, every flags byte 0..255, every version 0..255,
       every high/low magic byte, plus random magics
       -> accepted iff (magic, version, 1<=type<=9, flags & ~3 == 0)
  2. model-based random *valid* sessions, randomly re-chunked
       -> replies must equal an independent Python model of the FSM
  3. bit-flip mutation of valid streams     -> server must stay alive & responsive
  4. pure random bytes / lying lengths      -> server must stay alive & responsive
  5. memory: RSS after the whole run must not have ballooned

    python3 tests/fuzz.py [--seed N] [--scale X]     (FUZZ_SCALE env also works)
    VELORA_BIN=build/velora_asan python3 tests/fuzz.py
"""
import argparse
import os
import random
import socket
import sys
import threading
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "lib"))
from velora import *   # noqa

ap = argparse.ArgumentParser()
ap.add_argument("--seed", type=int, default=int(os.environ.get("FUZZ_SEED", "20260101")))
ap.add_argument("--scale", type=float, default=float(os.environ.get("FUZZ_SCALE", "1")))
ARGS = ap.parse_args()
S = Suite("fuzz")
test = S.test
SRV = None


def header_ok(magic, ver, t, fl):
    return magic == MAGIC and ver == VERSION and 1 <= t <= 9 and (fl & ~VALID_FLAGS & 0xFF) == 0


def probe_header(magic=MAGIC, ver=VERSION, t=PING, fl=0, stream=0):
    """Send one header on a fresh established connection.
    Returns 'accepted' (PONG/ERROR/silence & still usable) or 'closed'."""
    s = connect(timeout=3)
    s.sendall(pkt(t, stream, fl, magic=magic, version=ver))
    s.settimeout(0.25)
    verdict = None
    try:
        d = s.recv(8)
        verdict = "closed" if d == b"" else "accepted"
    except socket.timeout:
        verdict = "accepted"          # silent (PUBLISH/STREAM_CLOSE etc.): still open
    except ConnectionResetError:
        verdict = "closed"
    s.close()
    return verdict


def sweep(name, combos):
    bad = []
    for magic, ver, t, fl in combos:
        want = "accepted" if header_ok(magic, ver, t, fl) else "closed"
        got = probe_header(magic, ver, t, fl)
        if got != want:
            bad.append("magic=%#06x ver=%d type=%d flags=%#04x: want %s got %s" % (magic, ver, t, fl, want, got))
    assert not bad, "%d/%d wrong; first: %s" % (len(bad), len(combos), bad[0])
    return "%d combinations" % len(combos)


@test("sweep", "all 256 type bytes (accepted iff 1..9)")
def _():
    return sweep("type", [(MAGIC, VERSION, t, 0) for t in range(256)])


@test("sweep", "all 256 flag bytes (accepted iff no bit above 0x03)")
def _():
    return sweep("flags", [(MAGIC, VERSION, PING, f) for f in range(256)])


@test("sweep", "all 256 version bytes (accepted iff 1)")
def _():
    return sweep("version", [(MAGIC, v, PING, 0) for v in range(256)])


@test("sweep", "every magic high byte and every low byte (accepted iff exact 0x5789)")
def _():
    c = [((h << 8) | 0x89, VERSION, PING, 0) for h in range(256)]
    c += [(0x5700 | l, VERSION, PING, 0) for l in range(256)]
    return sweep("magic", c)


@test("sweep", "2,000 random 4-field header combinations")
def _():
    rnd = random.Random(ARGS.seed)
    c = []
    for _i in range(int(2000 * ARGS.scale)):
        # bias half toward "almost valid" so both outcomes occur often
        if rnd.random() < 0.5:
            c.append((MAGIC if rnd.random() < .8 else rnd.getrandbits(16),
                      VERSION if rnd.random() < .8 else rnd.getrandbits(8),
                      rnd.randint(1, 9) if rnd.random() < .8 else rnd.getrandbits(8),
                      rnd.choice([0, 1, 2, 3]) if rnd.random() < .8 else rnd.getrandbits(8)))
        else:
            c.append((rnd.getrandbits(16), rnd.getrandbits(8), rnd.getrandbits(8), rnd.getrandbits(8)))
    return sweep("random", c)


# ---------------------------------------------------------------- model based
def gen_session(rnd, n_ops):
    """Random valid packet stream + the replies a correct server must send."""
    m = Model()
    buf, expect = bytearray(), []
    # sometimes talk before CONNECT
    for _i in range(rnd.choice([0, 0, 0, 1, 3])):
        t = rnd.choice([PING, STREAM_OPEN, PUBLISH, STREAM_CLOSE, ERROR])
        buf += pkt(t, rnd.randint(0, 5)); m.step(t, 0)
    buf += pkt(CONNECT); expect.append(m.step(CONNECT, 0))
    weights = [(PING, 30), (STREAM_OPEN, 14), (STREAM_CLOSE, 14), (PUBLISH, 24),
               (ERROR, 3), (CONNECT, 3), (PONG, 2), (CONNECT_ACK, 2), (STREAM_OPEN_ACK, 2), (PING, 6)]
    types = [t for t, w in weights for _ in range(w)]
    for _i in range(n_ops):
        t = rnd.choice(types)
        st = rnd.choice([0, 1, 2, 3, 4, 5, 63, 64, 65, 127, 128, 200, 254, 255]) if rnd.random() < .3 else rnd.randint(0, 8)
        fl = rnd.randint(0, 3)
        if t == PUBLISH or rnd.random() < .05:
            r = rnd.random()
            n = 0 if r < .15 else rnd.randint(1, 100) if r < .75 else rnd.randint(100, 6000) if r < .97 else rnd.randint(6000, 65535)
            pl = bytes([rnd.getrandbits(8)]) * n
        else:
            pl = b""
        buf += pkt(t, st, fl, pl)
        r = m.step(t, st)
        if r: expect.append(r)
    return bytes(buf), [e for e in expect if e]


def run_session(buf, expect, rnd, timeout=30):
    s = connect(handshake=False, timeout=timeout)
    got, err = [], []
    def rx():
        try:
            for _e in expect:
                t, st, *_ = recv_pkt(s); got.append((t, st))
        except Exception as e:
            err.append(repr(e))
    th = threading.Thread(target=rx); th.start()
    pos = 0
    mode = rnd.choice(["whole", "small", "mixed", "tiny"])
    try:
        while pos < len(buf):
            n = {"whole": len(buf), "small": rnd.randint(1, 64), "tiny": rnd.randint(1, 9),
                 "mixed": rnd.choice([1, 3, 8, 9, 100, 4096, 70000])}[mode]
            s.sendall(buf[pos:pos + n]); pos += n
    except OSError as e:
        err.append("send: %r" % e)
    th.join(timeout)
    s.close()
    return got, err, mode


@test("model", "random valid sessions == reference model (replies, order, stream ids)")
def _():
    rnd = random.Random(ARGS.seed + 1)
    sessions = int(150 * ARGS.scale)
    total_pkts = total_replies = 0
    for i in range(sessions):
        buf, expect = gen_session(rnd, rnd.randint(50, 600))
        got, err, mode = run_session(buf, expect, rnd)
        assert not err, "session %d (%s chunking) transport error: %s" % (i, mode, err[0])
        if got != expect:
            k = next((j for j, (a, b) in enumerate(zip(got, expect)) if a != b), min(len(got), len(expect)))
            raise AssertionError("session %d (seed %d, %s) diverged at reply %d: got %s want %s" % (
                i, ARGS.seed + 1, mode, k, got[k:k + 2], expect[k:k + 2]))
        total_pkts += len(buf); total_replies += len(expect)
    return "%d sessions, %d replies verified, %.1f MB sent" % (sessions, total_replies, total_pkts / 1e6)


# ---------------------------------------------------------------- liveness
@test("mutate", "bit-flipped valid streams: server stays alive and responsive")
def _():
    rnd = random.Random(ARGS.seed + 2)
    n = int(300 * ARGS.scale)
    closed = 0
    for i in range(n):
        buf, _exp = gen_session(rnd, rnd.randint(5, 40))
        b = bytearray(buf)
        for _k in range(rnd.choice([1, 1, 2, 3, 8])):
            b[rnd.randrange(len(b))] ^= 1 << rnd.randrange(8)
        s = connect(handshake=False, timeout=2)
        try:
            s.sendall(bytes(b))
            s.settimeout(0.15)
            try:
                while s.recv(65536):
                    pass
                closed += 1
            except socket.timeout:
                pass
            except ConnectionResetError:
                closed += 1
        except OSError:
            closed += 1
        s.close()
        if i % 50 == 0:
            assert alive(), "server unresponsive after mutation %d" % i
    assert alive()
    return "%d mutants, %d closed by server" % (n, closed)


@test("mutate", "pure random bytes (1..4000 B) on fresh connections")
def _():
    rnd = random.Random(ARGS.seed + 3)
    n = int(400 * ARGS.scale)
    for i in range(n):
        s = connect(handshake=rnd.random() < .5, timeout=2)
        try:
            s.sendall(bytes(rnd.getrandbits(8) for _ in range(rnd.randint(1, 4000))))
        except OSError:
            pass
        s.close()
    assert alive()
    return "%d connections" % n


@test("mutate", "length field lies: claims N bytes, delivers fewer, then closes")
def _():
    rnd = random.Random(ARGS.seed + 4)
    for _i in range(int(300 * ARGS.scale)):
        claim = rnd.choice([1, 100, 4096, 4097, 30000, 65535])
        send = rnd.randint(0, claim - 1)
        s = connect(timeout=2)
        s.sendall(pkt(PUBLISH, plen=claim)[:8] + b"z" * send)
        s.close()
    assert alive()


@test("mutate", "length field of 0 followed by payload bytes (desync) -> closed or consistent")
def _():
    for _i in range(50):
        s = connect(timeout=2)
        s.sendall(pkt(PUBLISH, plen=0) + b"\x00" * 37 + pkt(PING))
        s.settimeout(0.3)
        try:
            s.recv(64)
        except (socket.timeout, ConnectionResetError):
            pass
        s.close()
    assert alive()


@test("mutate", "interleaved garbage storm across 200 connections at once")
def _():
    rnd = random.Random(ARGS.seed + 5)
    cs = [connect(handshake=False, timeout=2) for _ in range(200)]
    for _round in range(5):
        for c in cs:
            try:
                c.send(bytes(rnd.getrandbits(8) for _ in range(rnd.randint(1, 300))))
            except OSError:
                pass
    for c in cs: c.close()
    time.sleep(0.2)
    assert alive()


@test("memory", "RSS after fuzzing stays small (no per-connection leak)")
def _():
    if SRV is None:
        return "skipped (external server)"
    time.sleep(0.3)
    rss = SRV.rss_kib()
    fds = SRV.open_fds()
    assert rss < 200_000, "RSS %d KiB" % rss
    assert fds < 20, "%d fds still open in server after all clients closed" % fds
    return "RSS %.1f MiB, %d fds open" % (rss / 1024, fds)


def main():
    global SRV
    print("seed=%d scale=%g" % (ARGS.seed, ARGS.scale))
    srv = None
    if os.environ.get("VELORA_EXTERNAL") != "1":
        srv = SRV = ServerProcess().start()
        print("server pid %d (%s)" % (srv.pid, srv.binary))
    passed, total = S.run()
    healthy = alive()
    print("\n%d/%d checks passed; server alive: %s" % (passed, total, "YES" if healthy else "NO <-- crash"))
    code = 0
    if srv is not None:
        rc, err = srv.stop()
        print("server shutdown exit code: %s" % rc)
        if rc not in (0, None):
            code = 1; print(err[-3000:])
    S.save(os.path.join(os.path.dirname(os.path.abspath(__file__)), "results", "fuzz.json"))
    sys.exit(0 if passed == total and healthy and code == 0 else 1)


if __name__ == "__main__":
    main()
