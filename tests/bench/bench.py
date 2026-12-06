#!/usr/bin/env python3
"""
bench.py -- Velora benchmark harness.

    python3 tests/bench/bench.py <suite> [--server velora|ref] [--reps N] [--secs S]

suites
    payload     throughput vs payload size (0 B .. 65,535 B)          -> bench_payload_<server>.json
    conns       throughput vs concurrent connections (1 .. 10,000)    -> bench_conns_<server>.json
    pipeline    throughput vs pipeline depth (PUBLISH/seq, PING depth)-> bench_pipeline_<server>.json
    latency     closed-loop RTT percentiles vs connections + under load -> bench_latency_<server>.json
    soak        60 s sustained run, 1 Hz RSS/CPU/fd/throughput samples -> bench_soak.json
    all         every suite for velora, then payload/conns/latency for ref

Every data point starts a FRESH server process, runs `reps` times, and keeps
every repetition (the plotter uses median and min/max). The server's CPU time
is sampled from /proc between the client's "Starting" and "FINAL" lines, so
results can also be expressed per server-CPU-second -- the sandbox shares one
core between client and server, so raw rates understate what the server alone
can do.
"""
import argparse
import json
import os
import platform
import re
import statistics
import subprocess
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "lib"))
from velora import ServerProcess, ROOT, HOST   # noqa

TOOLS = os.path.join(ROOT, "build", "tools")
RESULTS = os.path.join(ROOT, "tests", "results")
os.makedirs(RESULTS, exist_ok=True)
SERVERS = {
    "velora": dict(binary=os.path.join(ROOT, "build", "velora"), port=22409, args=[]),
    "ref": dict(binary=os.path.join(TOOLS, "ref_server"), port=22410, args=["22410"]),
}


def env_info():
    cpu = "unknown"
    try:
        for line in open("/proc/cpuinfo"):
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip(); break
    except OSError:
        pass
    gcc = subprocess.run(["gcc", "--version"], capture_output=True, text=True).stdout.splitlines()[0]
    return dict(cpu=cpu, logical_cpus=os.cpu_count(), kernel=platform.release(), gcc=gcc,
                python=platform.python_version(), mem_mib=int(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2**20),
                note="server and load generator share all CPUs on one machine; loopback TCP only")


def start_server(kind):
    c = SERVERS[kind]
    return ServerProcess(binary=c["binary"], port=c["port"], args=c["args"]).start()


def run_client(cmd, srv, timeout):
    """Run a benchmark client; return (stdout, server_cpu_seconds_during_measurement, wall)."""
    p = subprocess.Popen(["stdbuf", "-oL"] + cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                         preexec_fn=srv._raise_nofile)
    lines, marks = [], {}
    def reader():
        for ln in p.stdout:
            lines.append(ln)
            if "[BENCHMARK] Starting" in ln:
                marks["c0"], marks["t0"] = srv.cpu_seconds(), time.time()
            elif "FINAL RESULTS" in ln:
                marks["c1"], marks["t1"] = srv.cpu_seconds(), time.time()
    th = threading.Thread(target=reader, daemon=True); th.start()
    try:
        p.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        p.kill(); p.wait()
    th.join(2)
    out = "".join(lines)
    cpu = wall = None
    if "c0" in marks and "c1" in marks:
        cpu, wall = marks["c1"] - marks["c0"], marks["t1"] - marks["t0"]
    return out, cpu, wall


def grab(pattern, text, cast=float, default=None):
    m = re.search(pattern, text)
    return cast(m.group(1).replace(",", "")) if m else default


def one_publish(kind, conns, pkts, payload, secs):
    srv = start_server(kind)
    try:
        port = SERVERS[kind]["port"]
        out, cpu, wall = run_client([os.path.join(TOOLS, "packet_throughput"), HOST, str(port), str(conns),
                                     str(pkts), str(payload), str(secs)], srv, secs + 60 + conns / 200)
        rec = dict(
            publish_pps=grab(r"PUBLISH throughput\s*:\s*([\d.]+)", out),
            total_pps=grab(r"Total packet throughput\s*:\s*([\d.]+)", out),
            errors=grab(r"Total errors\s*:\s*(\d+)", out, int),
            alive=grab(r"Connections alive\s*:\s*(\d+)", out, int),
            established=grab(r"established\s*:\s*(\d+)", out, int),
            sequences=grab(r"Completed sequences\s*:\s*(\d+)", out, int),
            runtime=grab(r"Benchmark runtime\s*:\s*([\d.]+)", out),
            server_cpu_s=cpu, wall_s=wall, server_alive_after=srv.running())
        rec["server_cpu_util"] = (cpu / wall) if cpu is not None and wall else None
        rec["rss_mib"] = srv.rss_kib() / 1024
        return rec
    finally:
        srv.stop()


def one_pingpong(kind, conns, pipeline, secs):
    srv = start_server(kind)
    try:
        port = SERVERS[kind]["port"]
        out, cpu, wall = run_client([os.path.join(TOOLS, "throughput_pingpong"), HOST, str(port), str(conns),
                                     str(pipeline), str(secs)], srv, secs + 60 + conns / 200)
        rec = dict(
            msg_per_s=grab(r"Average throughput\s*:\s*([\d.]+)", out),
            errors=grab(r"Total errors\s*:\s*(\d+)", out, int),
            alive=grab(r"Connections alive\s*:\s*(\d+)", out, int),
            completed=grab(r"Completed PING/PONGs\s*:\s*(\d+)", out, int),
            runtime=grab(r"Benchmark runtime\s*:\s*([\d.]+)", out),
            server_cpu_s=cpu, wall_s=wall, server_alive_after=srv.running())
        rec["server_cpu_util"] = (cpu / wall) if cpu is not None and wall else None
        return rec
    finally:
        srv.stop()


def one_latency(kind, conns, secs, load=None):
    srv = start_server(kind)
    bg = None
    try:
        port = SERVERS[kind]["port"]
        if load:      # background packet flood on other connections
            bg = subprocess.Popen([os.path.join(TOOLS, "packet_throughput"), HOST, str(port), str(load["conns"]),
                                   "64", "64", str(int(secs + 6))], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                  preexec_fn=srv._raise_nofile)
            time.sleep(3.0)
        r = subprocess.run([os.path.join(TOOLS, "latency_bench"), HOST, str(port), str(conns), str(secs)],
                           capture_output=True, text=True, timeout=secs + 120, preexec_fn=srv._raise_nofile)
        m = re.search(r"RESULT (\{.*\})", r.stdout)
        return json.loads(m.group(1)) if m else dict(error=r.stdout + r.stderr)
    finally:
        if bg:
            bg.kill(); bg.wait()
        srv.stop()


def repeat(fn, reps, label):
    runs = []
    for i in range(reps):
        r = fn()
        runs.append(r)
        key = next((k for k in ("publish_pps", "msg_per_s", "rate") if k in r), None)
        print("   %-34s rep %d/%d  %s" % (label, i + 1, reps, ("%s=%s" % (key, "{:,.0f}".format(r[key])) if key and r.get(key) else r)),
              flush=True)
    return runs


def save(name, data):
    path = os.path.join(RESULTS, name)
    data["env"] = env_info()
    with open(path, "w") as f:
        json.dump(data, f, indent=1)
    print("wrote", os.path.relpath(path, ROOT))


# ------------------------------------------------------------------ suites
def pkts_for(payload):
    return max(1, min(64, 131072 // (8 + payload)))


def suite_payload(kind, reps, secs):
    sizes = [0, 16, 64, 256, 1024, 4096, 16384, 65535]
    pts = []
    for p in sizes:
        n = pkts_for(p)
        runs = repeat(lambda: one_publish(kind, 100, n, p, secs), reps, "payload=%d B (x%d/seq)" % (p, n))
        pts.append(dict(payload=p, pkts_per_seq=n, conns=100, runs=runs))
    save("bench_payload_%s.json" % kind, dict(suite="payload", server=kind, secs=secs, reps=reps, points=pts))


def suite_conns(kind, reps, secs):
    counts = [1, 10, 100, 1000, 5000, 10000]
    pub, pp = [], []
    for c in counts:
        pub.append(dict(conns=c, runs=repeat(lambda: one_publish(kind, c, 64, 64, secs), reps, "PUBLISH conns=%d" % c)))
    for c in counts:
        pp.append(dict(conns=c, runs=repeat(lambda: one_pingpong(kind, c, 16, secs), reps, "PING/PONG conns=%d" % c)))
    save("bench_conns_%s.json" % kind, dict(suite="conns", server=kind, secs=secs, reps=reps, publish=pub, pingpong=pp))


def suite_pipeline(kind, reps, secs):
    pub, pp = [], []
    for n in [1, 2, 4, 8, 16, 32, 64, 128, 256]:
        pub.append(dict(depth=n, runs=repeat(lambda: one_publish(kind, 100, n, 64, secs), reps, "PUBLISH x%d/seq" % n)))
    for d in [1, 2, 4, 8, 16, 32, 64, 128]:
        pp.append(dict(depth=d, runs=repeat(lambda: one_pingpong(kind, 100, d, secs), reps, "PING depth=%d" % d)))
    save("bench_pipeline_%s.json" % kind, dict(suite="pipeline", server=kind, secs=secs, reps=reps, publish=pub, pingpong=pp))


def suite_latency(kind, reps, secs):
    idle = []
    for c in [1, 10, 100, 1000, 10000]:
        idle.append(dict(conns=c, runs=repeat(lambda: one_latency(kind, c, secs), min(reps, 2), "RTT conns=%d" % c)))
    loaded = [dict(load_conns=1000, probe_conns=1,
                   runs=repeat(lambda: one_latency(kind, 1, secs, load=dict(conns=1000)), min(reps, 2), "RTT 1 probe + 1000 flooders"))]
    save("bench_latency_%s.json" % kind, dict(suite="latency", server=kind, secs=secs, idle=idle, loaded=loaded))


def suite_soak(kind, reps, secs):
    dur = int(os.environ.get("SOAK_SECS", "60"))
    srv = start_server(kind)
    samples = []
    try:
        port = SERVERS[kind]["port"]
        p = subprocess.Popen(["stdbuf", "-oL", os.path.join(TOOLS, "packet_throughput"), HOST, str(port), "1000", "16", "256", str(dur)],
                             stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, preexec_fn=srv._raise_nofile)
        t0 = time.time(); last_pk = 0; last_t = None; cpu_prev = srv.cpu_seconds()
        for ln in p.stdout:
            m = re.search(r"\[\s*([\d.]+)s\].*packets=\s*(\d+).*errors=(\d+)", ln)
            if not m: continue
            el, pk, er = float(m.group(1)), int(m.group(2)), int(m.group(3))
            cpu = srv.cpu_seconds()
            dt = el - (last_t or 0)
            samples.append(dict(t=el, pps=(pk - last_pk) / dt if dt > 0 else 0, errors=er, rss_kib=srv.rss_kib(),
                                fds=srv.open_fds(), cpu_util=(cpu - cpu_prev) / dt if dt > 0 else 0))
            last_pk, last_t, cpu_prev = pk, el, cpu
        p.wait()
    finally:
        srv.stop()
    save("bench_soak.json", dict(suite="soak", server=kind, secs=dur, samples=samples))


SUITES = dict(payload=suite_payload, conns=suite_conns, pipeline=suite_pipeline, latency=suite_latency, soak=suite_soak)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("suite")
    ap.add_argument("--server", default="velora", choices=SERVERS)
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--secs", type=int, default=3)
    a = ap.parse_args()
    for b in ("packet_throughput", "throughput_pingpong", "latency_bench", "ref_server"):
        if not os.path.exists(os.path.join(TOOLS, b)):
            sys.exit("missing build/tools/%s: run `make tools`" % b)
    if a.suite == "all":
        for s in ("payload", "conns", "pipeline", "latency", "soak"):
            SUITES[s]("velora", a.reps, a.secs)
        for s in ("payload", "conns", "latency"):
            SUITES[s]("ref", a.reps, a.secs)
    else:
        SUITES[a.suite](a.server, a.reps, a.secs)


if __name__ == "__main__":
    main()
