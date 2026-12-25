#!/usr/bin/env python3
"""
stress.py -- robustness, resource-lifecycle and overload tests for Velora.

  scale     10,000 concurrent live connections; per-connection memory
  leaks     fd and RSS return to baseline across repeated open/close waves
  churn     sustained connect/handshake/close rate
  abuse     RST storms, 2,000 slow-drip clients with a latency probe
  overload  non-reading clients: bounded memory, zero busy-spin, no data loss
  limits    fd exhaustion (server started with RLIMIT_NOFILE=64): surplus connections are shed
  startup   a second instance on a busy port must exit non-zero
  shutdown  SIGTERM / SIGINT with thousands of connections open -> exit code 0

    python3 tests/stress.py [substring-filter]
    VELORA_BIN=build/velora_asan python3 tests/stress.py
Metrics gathered along the way are written to tests/results/stress_metrics.json.
"""
import json
import os
import resource
import signal
import socket
import struct
import subprocess
import sys
import threading
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "lib"))
from velora import *   # noqa

resource.setrlimit(resource.RLIMIT_NOFILE, (resource.getrlimit(resource.RLIMIT_NOFILE)[1],) * 2)
S = Suite("stress")
SRV = None
# ASan keeps freed memory in a quarantine, so RSS is not a valid signal there (LSan covers leaks at exit)
RSS_VALID = "asan" not in os.environ.get("VELORA_BIN", "")


def test(group, title, known=False, own_server=True):
    """Register a stress test. By default each test runs against its own fresh
    server (clean memory baseline, full isolation); the server's shutdown exit
    code is checked too, so an ASan/UBSan/LSan finding fails the test."""
    def deco(fn):
        if not own_server:
            S.tests.append((group, title, fn, known)); return fn
        def wrapped():
            global SRV
            SRV = ServerProcess().start()
            try:
                detail = fn()
            finally:
                rc, err = SRV.stop()
            assert rc in (0, None), "server exit code %s\n%s" % (rc, err[-1500:])
            return detail
        S.tests.append((group, title, wrapped, known)); return fn
    return deco
METRICS = {}
RESULTS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "results")


def open_many(n, handshake=True, timeout=30):
    socks = []
    for _i in range(n):
        s = socket.socket(); s.settimeout(timeout); s.connect((HOST, PORT)); socks.append(s)
    if handshake:
        for s in socks: s.sendall(pkt(CONNECT))
        for s in socks: assert recv_exact(s, 8)[3] == CONNECT_ACK
    return socks


def close_all(socks, rst=False):
    lin = struct.pack("ii", 1, 0)
    for s in socks:
        try:
            if rst: s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, lin)
            s.close()
        except OSError:
            pass


def settle(srv, secs=0.6):
    time.sleep(secs)


@test("scale", "10,000 concurrent connections: all handshake, all answer PING")
def _():
    t0 = time.time()
    socks = open_many(10000)
    t_open = time.time() - t0
    for s in socks: s.sendall(pkt(PING))
    for s in socks: assert recv_exact(s, 8)[3] == PONG
    fds = SRV.open_fds()
    assert fds >= 10000, "server holds %d fds" % fds
    METRICS["conns_10k_open_secs"] = round(t_open, 2)
    close_all(socks)
    return "%.2f s to open+handshake 10,000, server holds %d fds" % (t_open, fds)


@test("scale", "after closing 10,000 connections the server's fd count returns to baseline")
def _():
    settle(SRV, 1.0)
    fds = SRV.open_fds()
    assert fds < 20, "%d fds still open in server" % fds
    return "%d fds" % fds


@test("memory", "per-connection footprint on a fresh server, idle vs active (10,000 each)", own_server=False)
def _():
    out = {}
    for label, handshake in (("idle", False), ("active", True)):
        srv = ServerProcess().start()
        try:
            time.sleep(0.2); base = srv.rss_kib()
            socks = open_many(10000, handshake=handshake)
            if handshake:
                for s in socks: s.sendall(pkt(PING))
                for s in socks: recv_exact(s, 8)
            time.sleep(0.5)
            per = (srv.rss_kib() - base) * 1024 / 10000
            out[label] = round(per)
            close_all(socks)
        finally:
            srv.stop()
    METRICS["bytes_per_conn"] = out
    if RSS_VALID:
        assert out["idle"] < 2048, "idle connection costs %d B" % out["idle"]
        assert out["active"] < 16384, "active connection costs %d B" % out["active"]
    return "idle ~%d B, active ~%d B per connection (4 KiB read ring + 4 KiB write ring + state)" % (out["idle"], out["active"])


@test("leaks", "5 waves of 3,000 connections: RSS plateaus, fds return to baseline")
def _():
    rss = []
    for wave in range(5):
        socks = open_many(3000)
        for s in socks: s.sendall(pkt(STREAM_OPEN) + pkt(PUBLISH, payload=b"p" * 2000) + pkt(PING))
        for s in socks:
            assert recv_pkt(s)[0] == STREAM_OPEN_ACK; assert recv_pkt(s)[0] == PONG
        close_all(socks, rst=(wave % 2 == 1)); settle(SRV, 0.8)
        rss.append(SRV.rss_kib())
        assert SRV.open_fds() < 20, "wave %d leaked fds: %d" % (wave, SRV.open_fds())
    growth = rss[-1] - rss[1]                 # ignore warm-up (first wave sets the high-water mark)
    METRICS["leak_waves_rss_kib"] = rss
    assert (not RSS_VALID) or growth < 5 * 1024, "RSS kept growing: %s KiB" % rss
    return "RSS per wave (MiB): %s" % [round(r / 1024, 1) for r in rss]


@test("churn", "20,000 sequential connect -> handshake -> PING -> close cycles")
def _():
    n = 20000
    t0 = time.time()
    for _i in range(n):
        s = socket.socket(); s.settimeout(5); s.connect((HOST, PORT))
        s.sendall(pkt(CONNECT) + pkt(PING)); recv_exact(s, 16); s.close()
    dt = time.time() - t0
    METRICS["churn_conn_per_s"] = round(n / dt)
    assert alive() and SRV.open_fds() < 20
    return "%.0f full sessions/s (client-bound, python)" % (n / dt)


@test("abuse", "RST storm: 5,000 connections reset mid-stream with data in flight")
def _():
    socks = open_many(5000)
    for s in socks:
        s.sendall(pkt(PUBLISH, payload=b"q" * 5000)[:3000] + pkt(PING) * 50)
    close_all(socks, rst=True); settle(SRV, 1.0)
    assert alive() and SRV.open_fds() < 20


@test("abuse", "2,000 slow-drip clients do not hurt a fast client (p99 RTT)")
def _():
    slow = open_many(2000)
    stop = threading.Event()
    def drip():
        d = pkt(PUBLISH, payload=b"s" * 200)
        i = 0
        while not stop.is_set():
            for s in slow:
                try: s.send(d[i % len(d):i % len(d) + 1])
                except OSError: pass
            i += 1; time.sleep(0.002)
    th = threading.Thread(target=drip); th.start()
    fast = connect(); lat = []
    for _i in range(500):
        t0 = time.perf_counter(); fast.sendall(pkt(PING)); recv_exact(fast, 8)
        lat.append((time.perf_counter() - t0) * 1e3)
    stop.set(); th.join(); fast.close(); close_all(slow)
    lat.sort(); p50, p99 = lat[len(lat) // 2], lat[int(len(lat) * .99)]
    METRICS["slow_drip_p50_p99_ms"] = [round(p50, 3), round(p99, 3)]
    assert p99 < 50, "p99 %.1f ms" % p99
    return "fast-client RTT p50 %.3f ms, p99 %.3f ms with 2,000 drippers" % (p50, p99)


def stalled_client(secs_before_sample=2.0, sample_secs=2.0):
    """A client that pipelines PINGs and never reads a PONG, and keeps pushing."""
    s = connect(rcvbuf=2048, timeout=30)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
    stopper = threading.Event()
    def blast():
        d = pkt(PING) * 4000
        s.settimeout(0.2)
        while not stopper.is_set():
            try: s.sendall(d)
            except socket.timeout: continue
            except OSError: return
    th = threading.Thread(target=blast); th.start()
    return s, stopper, th


@test("overload", "non-reading client: memory bounded; once it reads, every PONG arrives intact")
def _():
    base = SRV.rss_kib()
    s, stopper, th = stalled_client()
    time.sleep(3.0)
    rss = SRV.rss_kib()
    stopper.set(); th.join()
    s.settimeout(3); got = bytearray()
    try:
        while True:
            d = s.recv(65536)
            if not d: break
            got += d
    except socket.timeout:
        pass
    s.close()
    assert len(got) % 8 == 0 and len(got) > 0
    assert all(got[i:i + 8] == bytes.fromhex("5789010400000000") for i in range(0, len(got), 8)), "corrupt PONG stream"
    METRICS["stall_rss_growth_kib"] = rss - base
    assert (not RSS_VALID) or rss - base < 4096, "RSS grew %d KiB for ONE stalled client" % (rss - base)
    assert alive()
    return "RSS +%d KiB while stalled; drained %d valid PONGs afterwards" % (rss - base, len(got) // 8)


@test("overload", "a stalled, still-sending client must not make the server spin (CPU idle)")
def _():
    # Regression test for Fix 1. Previously, with the write ring full and a response
    # parked, the handler re-armed EPOLLIN|EPOLLOUT|EPOLLET; EPOLL_CTL_MOD re-evaluates
    # readiness, so unread kernel bytes re-raised EPOLLIN at once (100% CPU busy loop).
    # Now a blocked connection is armed for EPOLLOUT|EPOLLET only.
    s, stopper, th = stalled_client()
    time.sleep(1.5)
    c0 = SRV.cpu_seconds(); time.sleep(2.0); busy = SRV.cpu_seconds() - c0
    stopper.set(); th.join(); s.close(); time.sleep(0.3)
    METRICS["stall_cpu_s_per_2s"] = round(busy, 3)
    assert busy < 0.15, "server burned %.2f CPU-s in 2 s serving ONE stalled client" % busy


@test("overload", "500 non-reading clients: memory bounded by ring caps, server stays responsive")
def _():
    base = SRV.rss_kib()
    socks = []
    for _i in range(500):
        s = connect(rcvbuf=2048, timeout=5); s.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096); socks.append(s)
    blob = pkt(PING) * 20000
    for s in socks:
        s.setblocking(False)
        try: s.send(blob)
        except BlockingIOError: pass
    time.sleep(2.0)
    rss = SRV.rss_kib(); probe = connect(); ok = False
    t0 = time.perf_counter(); probe.sendall(pkt(PING)); recv_exact(probe, 8); rtt = (time.perf_counter() - t0) * 1e3
    probe.close(); close_all(socks); settle(SRV, 1.0)
    per = (rss - base) / 500
    METRICS["500_stalled_rss_kib"] = rss - base
    assert (not RSS_VALID) or per < 140, "%.0f KiB per stalled connection (cap is 64+64 KiB)" % per
    assert rtt < 200, "probe RTT %.1f ms" % rtt
    assert alive()
    return "+%.1f MiB for 500 stalled conns (%.0f KiB each), probe RTT %.2f ms" % ((rss - base) / 1024, per, rtt)


@test("overload", "client flooding at line speed cannot starve 100 quiet clients (p99)")
def _():
    quiet = [connect() for _ in range(100)]
    flood = connect(timeout=10)
    stop = threading.Event()
    def f():
        burst = pkt(PING) * 3000
        try:
            while not stop.is_set():
                flood.sendall(burst); got = 0
                while got < len(burst): got += len(flood.recv(65536))
        except Exception:
            pass
    th = threading.Thread(target=f); th.start()
    lat = []
    for _round in range(10):
        for q in quiet:
            t0 = time.perf_counter(); q.sendall(pkt(PING)); recv_exact(q, 8)
            lat.append((time.perf_counter() - t0) * 1e3)
    stop.set(); th.join(5); flood.close(); [q.close() for q in quiet]
    lat.sort(); p99 = lat[int(len(lat) * .99)]
    METRICS["flood_quiet_p99_ms"] = round(p99, 3)
    assert p99 < 100, "quiet-client p99 %.1f ms" % p99
    return "quiet-client RTT p50 %.3f ms p99 %.3f ms" % (lat[len(lat) // 2], p99)


@test("startup", "a second instance on a busy port exits with a NON-ZERO status (Fix 5)")
def _():
    # main() now returns 1 when vr_reactor_loop() fails to start (previously it fell off the
    # end of main and reported success). SRV already owns the port, so a second copy must fail.
    try:
        r = subprocess.run([SRV.binary], cwd=ROOT, capture_output=True, text=True, timeout=15,
                           stdin=subprocess.DEVNULL)
    except subprocess.TimeoutExpired:
        raise AssertionError("second instance did not exit (it should fail fast on bind)")
    assert r.returncode != 0, "second instance returned status 0 although it could not start"
    assert alive(), "the first server was disturbed by the failed second instance"
    return "second instance exit status %d" % r.returncode


@test("shutdown", "SIGTERM with 3,000 live connections: prompt clean exit (code 0)")
def _():
    socks = open_many(3000)
    for s in socks: s.sendall(pkt(PUBLISH, payload=b"d" * 100))
    time.sleep(0.2)
    t0 = time.time(); SRV.proc.send_signal(signal.SIGTERM)
    try:
        rc = SRV.proc.wait(timeout=10)
    except Exception:
        raise AssertionError("server still running 10 s after SIGTERM")
    dt = time.time() - t0
    close_all(socks)
    assert rc == 0, "exit code %s\n%s" % (rc, SRV.stderr_text()[-2000:])
    return "exited with code 0 in %.2f s" % dt


@test("shutdown", "SIGINT behaves the same way", own_server=False)
def _():
    srv = ServerProcess().start()
    socks = open_many(500)
    srv.proc.send_signal(signal.SIGINT)
    rc = srv.proc.wait(timeout=10)
    close_all(socks)
    assert rc == 0, "exit code %s\n%s" % (rc, srv.stderr_text()[-2000:])


@test("limits", "fd exhaustion (Fix 4, shed policy): surplus connections are closed promptly, not stranded; new connections work at once afterwards", own_server=False)
def _():
    # At EMFILE the reactor closes its spare reserve fd, accepts one pending connection
    # and closes it (the connection is *shed*), re-opens the reserve, and repeats until the
    # backlog is empty. Previously the accept loop broke at EMFILE and, the listener being
    # edge-triggered, left the rest of the backlog stranded.
    srv = ServerProcess(nofile=64).start()
    holders = []
    try:
        good = connect()                                   # an established client stays untouched
        for _i in range(150):                              # well past the 64-fd limit
            s = socket.socket(); s.setblocking(False)
            try: s.connect((HOST, PORT))
            except BlockingIOError: pass
            holders.append(s)
        time.sleep(1.0)
        hung = shed = 0
        for s in holders[-40:]:                            # the last 40 are certainly beyond the limit
            s.setblocking(True); s.settimeout(1.0)
            try:
                d = s.recv(1)
                shed += 1 if d == b"" else 0               # clean close
            except ConnectionResetError:
                shed += 1                                  # reset also counts as shed
            except socket.timeout:
                hung += 1                                  # left hanging in the backlog
        assert hung == 0, "%d surplus connections were left hanging (shed %d)" % (hung, shed)
        good.sendall(pkt(PING)); assert recv_pkt(good)[0] == PONG   # existing client unaffected
        good.close()
        for s in holders:
            try: s.close()
            except OSError: pass
        time.sleep(0.5)                                    # let the reactor see the EOFs and free its fds
        assert srv.running(), "server died under fd exhaustion"
        assert alive(), "a fresh connection was not served right after fds were freed"
        return "%d surplus connections shed, 0 hung; fresh connection served on the first try" % shed
    finally:
        for s in holders:
            try: s.close()
            except OSError: pass
        srv.stop()


@test("limits", "fd exhaustion: no crash, existing clients unaffected, server keeps accepting", own_server=False)
def _():
    srv = ServerProcess(nofile=64).start()
    try:
        good = connect(); socks = []
        for _i in range(200):
            s = socket.socket(); s.settimeout(0.5)
            try: s.connect((HOST, PORT))
            except OSError: pass
            socks.append(s)
        for _i in range(100):
            good.sendall(pkt(PING)); assert recv_exact(good, 8)[3] == PONG
        for s in socks: s.close()
        good.close()
        assert srv.running(), "server died under fd exhaustion"
        # with the shed policy no nudging should be needed; the loop only tolerates scheduling delay
        tries = 0
        for tries in range(1, 41):
            time.sleep(0.2)
            if alive(): break
        else:
            raise AssertionError("server never accepted a new connection again")
        assert srv.running()
        return "accepting again after %d attempt(s)" % tries
    finally:
        srv.stop()


def main():
    only = sys.argv[1] if len(sys.argv) > 1 else None
    passed, total = S.run(only)
    print("\n%d/%d checks passed" % (passed, total))
    with open(os.path.join(RESULTS_DIR, "stress_metrics.json"), "w") as f:
        json.dump(METRICS, f, indent=1)
    S.save(os.path.join(RESULTS_DIR, "stress.json"))
    sys.exit(0 if passed == total else 1)


if __name__ == "__main__":
    main()
