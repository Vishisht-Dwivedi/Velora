"""
velora.py -- shared helpers for the Velora test suite.

  * wire-format constants and packet builders / readers
  * ServerProcess: launches a Velora binary, waits for the port, samples
    /proc (CPU, RSS, FDs), stops it with SIGTERM and reports its exit status
    (an ASan/UBSan/LSan build exits non-zero if it found anything)
  * Model: an independent, pure-Python reference model of the server-side
    protocol FSM, used for model-based fuzzing (tests/fuzz.py)

Nothing here imports Velora code: every test is black-box over TCP.
"""
import os
import signal
import socket
import struct
import subprocess
import sys
import time

MAGIC = 0x5789
VERSION = 1
HDR = 8

CONNECT, CONNECT_ACK, PING, PONG, STREAM_OPEN, STREAM_OPEN_ACK, \
    STREAM_CLOSE, PUBLISH, ERROR = range(1, 10)

TYPE_NAMES = {1: "CONNECT", 2: "CONNECT_ACK", 3: "PING", 4: "PONG",
              5: "STREAM_OPEN", 6: "STREAM_OPEN_ACK", 7: "STREAM_CLOSE",
              8: "PUBLISH", 9: "ERROR"}

FLAG_NONE, FLAG_COMPRESSED, FLAG_ACK_REQ = 0, 1, 2
VALID_FLAGS = FLAG_COMPRESSED | FLAG_ACK_REQ

HOST = os.environ.get("VELORA_HOST", "127.0.0.1")
PORT = int(os.environ.get("VELORA_PORT", "22409"))
ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))


def pkt(ptype, stream=0, flags=0, payload=b"", magic=MAGIC, version=VERSION,
        plen=None):
    """Build one wire packet. `plen` overrides the length field (for lies)."""
    if plen is None:
        plen = len(payload)
    return struct.pack("!HBBBBH", magic, version, ptype, stream, flags, plen) + payload


class Closed(Exception):
    """Peer closed (EOF or RST) while we still expected bytes."""


def recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        try:
            chunk = sock.recv(n - len(buf))
        except ConnectionResetError:
            raise Closed("connection reset")
        if not chunk:
            raise Closed("EOF with %d bytes still expected" % (n - len(buf)))
        buf += chunk
    return bytes(buf)


def recv_pkt(sock):
    """Read one packet -> (type, stream, flags, payload, magic, version)."""
    h = recv_exact(sock, HDR)
    magic, ver, t, st, fl, plen = struct.unpack("!HBBBBH", h)
    payload = recv_exact(sock, plen) if plen else b""
    return t, st, fl, payload, magic, ver


def expect_silence(sock, secs=0.25):
    """True if the server sends nothing (and does not close) for `secs`."""
    old = sock.gettimeout()
    sock.settimeout(secs)
    try:
        d = sock.recv(1)
        return False if d == b"" else False
    except socket.timeout:
        return True
    except (ConnectionResetError, OSError):
        return False
    finally:
        sock.settimeout(old)


def expect_closed(sock, secs=3.0):
    """True if the server closes the connection (EOF or RST) without sending
    any application bytes first."""
    old = sock.gettimeout()
    sock.settimeout(secs)
    try:
        d = sock.recv(4096)
        return d == b""
    except ConnectionResetError:
        return True
    except (socket.timeout, OSError):
        return False
    finally:
        sock.settimeout(old)


def connect(host=None, port=None, handshake=True, timeout=5.0, rcvbuf=None):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if rcvbuf:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    s.settimeout(timeout)
    s.connect((host or HOST, port or PORT))
    if handshake:
        s.sendall(pkt(CONNECT))
        t = recv_pkt(s)
        assert t[0] == CONNECT_ACK, "handshake failed, got %r" % (t[0],)
    return s


def alive(host=None, port=None):
    """Fresh-connection health probe: CONNECT -> ACK, PING -> PONG."""
    try:
        s = connect(host, port, timeout=3)
        s.sendall(pkt(PING))
        ok = recv_pkt(s)[0] == PONG
        s.close()
        return ok
    except Exception:
        return False


# ----------------------------------------------------------------------------
# Server process management
# ----------------------------------------------------------------------------
CLK_TCK = os.sysconf("SC_CLK_TCK")


class ServerProcess:
    def __init__(self, binary=None, env_extra=None, cwd=None, port=None, nofile=None, args=None):
        self.nofile = nofile
        self.args = list(args or [])
        self.binary = binary or os.environ.get(
            "VELORA_BIN", os.path.join(ROOT, "build", "velora"))
        self.proc = None
        self.env = dict(os.environ)
        if env_extra:
            self.env.update(env_extra)
        self.cwd = cwd or ROOT
        self.port = port or PORT
        self.stderr_path = "/tmp/velora_server_%d.err" % os.getpid()
        self._err = None

    def start(self, wait=10.0):
        try:   # the port is hard-coded in main.c: never mistake someone else's server for ours
            socket.create_connection((HOST, self.port), timeout=0.3).close()
            raise RuntimeError("port %d already in use: refusing to start" % self.port)
        except OSError:
            pass
        self._err = open(self.stderr_path, "wb")
        self.proc = subprocess.Popen([self.binary] + self.args, cwd=self.cwd, env=self.env,
                                     stdout=subprocess.DEVNULL, stderr=self._err,
                                     preexec_fn=self._limit_nofile if self.nofile else self._raise_nofile)
        t0 = time.time()
        while time.time() - t0 < wait:
            if self.proc.poll() is not None:
                raise RuntimeError("server exited early (code %s):\n%s" % (
                    self.proc.returncode, self.stderr_text()))
            try:
                socket.create_connection((HOST, self.port), timeout=0.3).close()
                return self
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("server did not open port %d" % self.port)

    def _limit_nofile(self):
        import resource
        resource.setrlimit(resource.RLIMIT_NOFILE, (self.nofile, self.nofile))

    @staticmethod
    def _raise_nofile():
        import resource
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))

    @property
    def pid(self):
        return self.proc.pid

    def running(self):
        return self.proc is not None and self.proc.poll() is None

    def cpu_seconds(self):
        try:
            with open("/proc/%d/stat" % self.pid) as f:
                p = f.read().rsplit(")", 1)[1].split()
            return (int(p[11]) + int(p[12])) / CLK_TCK   # utime + stime
        except Exception:
            return float("nan")

    def rss_kib(self):
        try:
            with open("/proc/%d/status" % self.pid) as f:
                for line in f:
                    if line.startswith("VmRSS:"):
                        return int(line.split()[1])
        except Exception:
            pass
        return -1

    def open_fds(self):
        try:
            return len(os.listdir("/proc/%d/fd" % self.pid))
        except Exception:
            return -1

    def stderr_text(self):
        try:
            self._err.flush()
            with open(self.stderr_path, "r", errors="replace") as f:
                return f.read()
        except Exception:
            return ""

    def stop(self, timeout=30.0):
        """SIGTERM, wait. Returns (exit_code, stderr_text). Exit code is 0 on a
        clean shutdown; a sanitizer build exits non-zero if it found anything."""
        if self.proc is None:
            return None, ""
        if self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            # the reactor is blocked in epoll_wait(-1): SIGTERM interrupts it
            try:
                self.proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        code = self.proc.returncode
        err = self.stderr_text()
        try:
            self._err.close()
        except Exception:
            pass
        return code, err


# ----------------------------------------------------------------------------
# Reference model of the server-side protocol
# ----------------------------------------------------------------------------
class Model:
    """What a correct Velora server must answer for a *valid* packet stream.
    Written from the protocol description, not from the C code's structure.

    step(type, stream) -> None (no reply) or (type, stream) of the reply."""

    MAX_ACTIVE = 255

    def __init__(self):
        self.established = False
        self.streams = {0}      # set of open ids; 0 is the default stream

    def step(self, t, stream):
        if not self.established:
            if t == CONNECT:
                self.established = True
                self.streams = {0}
                return (CONNECT_ACK, 0)
            return None                       # ignored before CONNECT
        if t == PING:
            return (PONG, stream)
        if t == STREAM_OPEN:
            if len(self.streams) >= self.MAX_ACTIVE:
                return (ERROR, stream)
            for i in range(256):
                if i not in self.streams:
                    self.streams.add(i)
                    return (STREAM_OPEN_ACK, i)
            return (ERROR, stream)
        if t == STREAM_CLOSE:
            if stream == 0 or stream not in self.streams:
                return (ERROR, stream)
            self.streams.discard(stream)
            return None                       # success = no ack (by design)
        if t in (PUBLISH, ERROR):
            return None
        return (ERROR, stream)                # CONNECT / *_ACK / PONG from client


# ----------------------------------------------------------------------------
# tiny test framework
# ----------------------------------------------------------------------------
class Suite:
    def __init__(self, name):
        self.name = name
        self.tests = []
        self.results = []

    def test(self, group, title, known=False):
        """known=True marks a documented, currently-unfixed server issue: the
        check asserts the *desired* behavior; failing is reported as XFAIL and
        does not fail the suite, passing is reported as XPASS (issue fixed)."""
        def deco(fn):
            self.tests.append((group, title, fn, known))
            return fn
        return deco

    def run(self, only=None, verbose=True):
        for group, title, fn, known in self.tests:
            if only and only not in title and only not in group:
                continue
            t0 = time.time()
            try:
                detail = fn()
                passed = True
            except AssertionError as e:
                passed, detail = False, "assertion: %s" % (e,)
            except Exception as e:                       # noqa
                passed, detail = False, "%s: %s" % (type(e).__name__, e)
            dt = time.time() - t0
            if known:
                status = "XPASS" if passed else "XFAIL"
                ok = True                                # never fails the suite
            else:
                status = "PASS" if passed else "FAIL"
                ok = passed
            self.results.append(dict(group=group, name=title, ok=ok, status=status,
                                     detail=str(detail or ""), secs=round(dt, 3)))
            if verbose:
                print("[%s] %-9s %s%s" % (status, group, title,
                      (" -- " + str(detail)) if detail else ""), flush=True)
        passed = sum(r["ok"] for r in self.results)
        return passed, len(self.results)

    def save(self, path):
        import json
        with open(path, "w") as f:
            json.dump(dict(suite=self.name, results=self.results,
                           passed=sum(r["ok"] for r in self.results),
                           total=len(self.results)), f, indent=1)
