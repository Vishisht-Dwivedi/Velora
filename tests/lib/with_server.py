#!/usr/bin/env python3
"""
with_server.py -- run one command against a fresh Velora server.

    with_server.py [--expect REGEX]... [--forbid REGEX]... [--timeout S] [--sigint-after S] -- cmd args...

Passes iff: the command's exit status is 0 (or it was stopped by --sigint-after),
every --expect regex matches its output, no --forbid regex does, the server is
still alive afterwards, and the server shut down with exit code 0 (so a
sanitizer-instrumented build fails the step if it detected anything).
"""
import argparse, os, re, signal, subprocess, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from velora import ServerProcess, alive

ap = argparse.ArgumentParser()
ap.add_argument("--expect", action="append", default=[])
ap.add_argument("--forbid", action="append", default=[])
ap.add_argument("--timeout", type=float, default=120)
ap.add_argument("--sigint-after", type=float, default=0)
ap.add_argument("cmd", nargs=argparse.REMAINDER)
a = ap.parse_args()
cmd = a.cmd[1:] if a.cmd and a.cmd[0] == "--" else a.cmd

srv = ServerProcess().start()


def child_setup():
    srv._raise_nofile()
    signal.signal(signal.SIGINT, signal.SIG_DFL)   # may be inherited as SIG_IGN; Python then wouldn't raise KeyboardInterrupt


p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                     preexec_fn=child_setup, start_new_session=True)
interrupted = False
try:
    if a.sigint_after:
        time.sleep(a.sigint_after)
        os.killpg(p.pid, signal.SIGINT)          # whole group: bash wrapper + its python child
        interrupted = True
    out, _ = p.communicate(timeout=30 if a.sigint_after else a.timeout)
except subprocess.TimeoutExpired:
    os.killpg(p.pid, signal.SIGKILL); out, _ = p.communicate(); out += "\n[with_server] TIMEOUT"
    interrupted = None
print(out[-6000:] if len(out) > 6000 else out)
problems = []
if interrupted is None: problems.append("command timed out")
elif not interrupted and p.returncode != 0: problems.append("command exit status %d" % p.returncode)
for rx in a.expect:
    if not re.search(rx, out): problems.append("missing expected output /%s/" % rx)
for rx in a.forbid:
    if re.search(rx, out): problems.append("forbidden output /%s/" % rx)
time.sleep(0.3)
if not srv.running(): problems.append("server died during the test")
elif not alive(): problems.append("server unresponsive afterwards")
rc, err = srv.stop()
if rc not in (0, None): problems.append("server exit code %s\n%s" % (rc, err[-2500:]))
if problems:
    print("[with_server] FAIL: " + "; ".join(problems)); sys.exit(1)
print("[with_server] OK")
