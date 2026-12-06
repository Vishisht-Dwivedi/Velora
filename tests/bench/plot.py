#!/usr/bin/env python3
"""
plot.py -- render benchmark graphs from tests/results/*.json into docs/benchmarks/*.png
and write tests/results/summary.json (every number quoted in the README comes from it).

    python3 tests/bench/plot.py
"""
import json
import math
import os
import statistics as st

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
RES = os.path.join(ROOT, "tests", "results")
OUT = os.path.join(ROOT, "docs", "benchmarks")
os.makedirs(OUT, exist_ok=True)

C_V, C_R, C_E = "#1f6feb", "#8b949e", "#d29922"
plt.rcParams.update({"figure.dpi": 130, "axes.grid": True, "grid.alpha": .3, "axes.spines.top": False,
                     "axes.spines.right": False, "font.size": 9.5, "legend.frameon": False})
SUMMARY = {}


def load(name):
    p = os.path.join(RES, name)
    return json.load(open(p)) if os.path.exists(p) else None


def med(v): return st.median(v) if v else float("nan")
def human(x, _=None):
    for u, d in (("G", 1e9), ("M", 1e6), ("k", 1e3)):
        if abs(x) >= d: return ("%g%s" % (round(x / d, 2), u))
    return "%g" % x


def band(runs, key):
    v = [r[key] for r in runs if r.get(key) is not None]
    return med(v), min(v), max(v)


def cap_est(runs, key):
    """rate per server-CPU-second: what a dedicated server core could do (estimate)."""
    v = []
    for r in runs:
        u = r.get("server_cpu_util")
        if r.get(key) and u and u > 0.05:
            v.append(r[key] / min(u, 1.0))
    return med(v)


def errbar(ax, xs, runs_list, key, color, label, marker="o", ls="-"):
    m, lo, hi = zip(*[band(r, key) for r in runs_list])
    ax.errorbar(xs, m, yerr=[[a - b for a, b in zip(m, lo)], [b - a for a, b in zip(m, hi)]], color=color, marker=marker,
                ls=ls, capsize=3, lw=1.8, ms=5, label=label)
    return m


def save(fig, name):
    fig.tight_layout(); fig.savefig(os.path.join(OUT, name)); plt.close(fig); print("wrote docs/benchmarks/" + name)


# ----------------------------------------------------------------- payload
EFF = 1448.0 / (1448 + 90)      # TCP payload bytes per wire byte: 1448 MSS, +54 hdr +12 ts +4 FCS +8 preamble +12 IFG
def wire_gbps(pps, payload): return pps * (8 + payload) * 8 / EFF / 1e9
def goodput_gbps(pps, payload): return pps * (8 + payload) * 8 / 1e9

pv, pr = load("bench_payload_velora.json"), load("bench_payload_ref.json")
if pv:
    sizes = [p["payload"] for p in pv["points"]]
    xs = [max(s, 1) for s in sizes]
    fig, ax = plt.subplots(1, 3, figsize=(15, 4.3))
    mv = errbar(ax[0], xs, [p["runs"] for p in pv["points"]], "publish_pps", C_V, "Velora")
    cv = [cap_est(p["runs"], "publish_pps") for p in pv["points"]]
    ax[0].plot(xs, cv, color=C_V, ls=":", marker="^", ms=4, label="Velora, per server-CPU-second (est.)")
    if pr:
        mr = errbar(ax[0], xs, [p["runs"] for p in pr["points"]], "publish_pps", C_R, "reference server (ceiling)", "s", "--")
        cr = [cap_est(p["runs"], "publish_pps") for p in pr["points"]]
        ax[0].plot(xs, cr, color=C_R, ls=":", marker="v", ms=4, label="reference, per server-CPU-second (est.)")
    ax[0].set(xscale="log", yscale="log", xlabel="PUBLISH payload (bytes; 0 B plotted at 1)", ylabel="confirmed PUBLISH packets / s",
              title="Packet rate vs payload size")
    ax[0].yaxis.set_major_formatter(FuncFormatter(human)); ax[0].legend(fontsize=8)
    gv = [goodput_gbps(m, s) for m, s in zip(mv, sizes)]
    ax[1].plot(xs, gv, color=C_V, marker="o", lw=1.8, label="Velora")
    ax[1].plot(xs, [goodput_gbps(c, s) for c, s in zip(cv, sizes)], color=C_V, ls=":", marker="^", ms=4, label="Velora, per server-CPU-second (est.)")
    if pr:
        gr = [goodput_gbps(m, s) for m, s in zip(mr, sizes)]
        ax[1].plot(xs, gr, color=C_R, ls="--", marker="s", lw=1.8, label="reference server (ceiling)")
        ax[1].plot(xs, [goodput_gbps(c, s) for c, s in zip(cr, sizes)], color=C_R, ls=":", marker="v", ms=4, label="reference, per server-CPU-second (est.)")
    ax[1].set(xscale="log", xlabel="PUBLISH payload (bytes; 0 B plotted at 1)", ylabel="goodput incl. 8 B headers (Gbit/s)", title="Bandwidth vs payload size")
    ax[1].legend(fontsize=8)
    cpu_ns = []
    for p in pv["points"]:
        v = [r["server_cpu_s"] / (r["total_pps"] * r["wall_s"]) * 1e9 for r in p["runs"] if r.get("server_cpu_s") and r.get("total_pps") and r.get("wall_s")]
        cpu_ns.append(med(v))
    ax[2].plot(xs, cpu_ns, color=C_E, marker="o", lw=1.8)
    ax[2].set(xscale="log", yscale="log", xlabel="PUBLISH payload (bytes; 0 B plotted at 1)", ylabel="server CPU time per packet (ns)",
              title="CPU cost per packet (server only)")
    save(fig, "payload_sweep.png")
    SUMMARY["payload"] = [dict(payload=s, pkts_per_seq=p["pkts_per_seq"], velora_pps=m,
                               velora_pps_min=band(p["runs"], "publish_pps")[1], velora_pps_max=band(p["runs"], "publish_pps")[2],
                               velora_gbps=goodput_gbps(m, s), velora_wire_gbps=wire_gbps(m, s),
                               velora_cpu_norm_pps=c, velora_cpu_norm_gbps=goodput_gbps(c, s), cpu_ns_per_pkt=n,
                               ref_pps=(band(q["runs"], "publish_pps")[0] if pr else None),
                               ref_cpu_norm_pps=(cap_est(q["runs"], "publish_pps") if pr else None),
                               ref_cpu_norm_gbps=(goodput_gbps(cap_est(q["runs"], "publish_pps"), s) if pr else None),
                               pct_of_ref=(100 * m / band(q["runs"], "publish_pps")[0] if pr else None),
                               errors=sum(r.get("errors") or 0 for r in p["runs"]),
                               all_conns_alive=all(r.get("alive") == r.get("established") for r in p["runs"]))
                          for s, p, m, c, n, q in zip(sizes, pv["points"], mv, cv, cpu_ns, (pr["points"] if pr else pv["points"]))]

    # ---- line rate
    fig, ax = plt.subplots(1, 2, figsize=(13, 4.8))
    links = [(1, "1 GbE"), (10, "10 GbE"), (25, "25 GbE"), (40, "40 GbE"), (100, "100 GbE")]
    wv = [wire_gbps(m, s) for m, s in zip(mv, sizes)]
    wc = [wire_gbps(c, s) for c, s in zip(cv, sizes)]
    ax[0].plot(xs, wv, color=C_V, marker="o", lw=2, label="Velora (measured, shared core)")
    ax[0].plot(xs, wc, color=C_V, ls=":", marker="^", lw=1.5, label="Velora (est., dedicated server core)")
    if pr:
        ax[0].plot(xs, [wire_gbps(m, s) for m, s in zip(mr, sizes)], color=C_R, ls="--", marker="s", lw=1.5, label="reference server (measured)")
        ax[0].plot(xs, [wire_gbps(c, s) for c, s in zip(cr, sizes)], color=C_R, ls=":", marker="v", lw=1.2, label="reference (est., dedicated core)")
    for g, n in links:
        ax[0].axhline(g, color=C_E, lw=.8, ls="-." if g in (10, 40) else ":")
        ax[0].text(xs[0] * 1.05, g * 1.06, n, color=C_E, fontsize=8)
    ax[0].set(xscale="log", yscale="log", xlabel="PUBLISH payload (bytes; 0 B plotted at 1)", ylabel="equivalent Ethernet wire rate (Gbit/s)",
              title="Wire-equivalent rate vs link speeds\n(TCP/IPv4, 1500 B MTU: %.1f%% payload efficiency)" % (EFF * 100))
    ax[0].legend(fontsize=8, loc="lower right")
    import numpy as np
    sz = np.logspace(math.log10(8), math.log10(65543), 200)
    for g, n in links:
        ax[1].plot(sz, g * 1e9 * EFF / (8 * sz), lw=1.2, label=n + " line rate")
    ax[1].plot([8 + s for s in sizes], mv, color=C_V, marker="o", lw=2.2, label="Velora measured", zorder=5)
    ax[1].plot([8 + s for s in sizes], cv, color=C_V, ls=":", marker="^", lw=1.5, label="Velora est. (dedicated core)", zorder=5)
    ax[1].set(xscale="log", yscale="log", xlabel="Velora packet size on the stream (8 B header + payload, bytes)",
              ylabel="packets / s", title="Packets/s needed to fill a link vs what Velora delivers\n(above the line = link saturated)")
    ax[1].yaxis.set_major_formatter(FuncFormatter(human)); ax[1].legend(fontsize=7.5, ncol=2, loc="upper right")
    save(fig, "line_rate.png")

    fits = []
    for s, w, c in zip(sizes, wv, wc):
        fits.append(dict(payload=s, measured_wire_gbps=w, est_wire_gbps=c,
                         sustains=[n for g, n in links if w >= g], est_sustains=[n for g, n in links if c >= g]))
    SUMMARY["line_rate"] = fits

# ------------------------------------------------------------------- conns
cv_, cr_ = load("bench_conns_velora.json"), load("bench_conns_ref.json")
if cv_:
    fig, ax = plt.subplots(1, 2, figsize=(12, 4.3))
    xs = [p["conns"] for p in cv_["publish"]]
    for a, grp, key, ttl, yl in ((ax[0], "publish", "publish_pps", "PUBLISH packet rate", "confirmed PUBLISH pkt/s"),
                                 (ax[1], "pingpong", "msg_per_s", "PING/PONG transactions", "completed PING/PONG /s")):
        errbar(a, xs, [p["runs"] for p in cv_[grp]], key, C_V, "Velora")
        a.plot(xs, [cap_est(p["runs"], key) for p in cv_[grp]], color=C_V, ls=":", marker="^", ms=4, label="Velora, per server-CPU-second (est.)")
        if cr_:
            errbar(a, xs, [p["runs"] for p in cr_[grp]], key, C_R, "reference server", "s", "--")
            a.plot(xs, [cap_est(p["runs"], key) for p in cr_[grp]], color=C_R, ls=":", marker="v", ms=4, label="reference, per server-CPU-second (est.)")
        a.set(xscale="log", xlabel="concurrent connections", ylabel=yl, title=ttl + " vs connection count", ylim=(0, None))
        a.yaxis.set_major_formatter(FuncFormatter(human)); a.legend(fontsize=8)
    save(fig, "connection_scaling.png")
    SUMMARY["conns"] = dict(
        publish=[dict(conns=p["conns"], velora=band(p["runs"], "publish_pps")[0], lo=band(p["runs"], "publish_pps")[1], hi=band(p["runs"], "publish_pps")[2],
                      ref=(band(q["runs"], "publish_pps")[0] if cr_ else None),
                      alive_ok=all(r.get("alive") == r.get("established") for r in p["runs"]), errors=sum(r.get("errors") or 0 for r in p["runs"]))
                 for p, q in zip(cv_["publish"], (cr_ or cv_)["publish"])],
        pingpong=[dict(conns=p["conns"], velora=band(p["runs"], "msg_per_s")[0], lo=band(p["runs"], "msg_per_s")[1], hi=band(p["runs"], "msg_per_s")[2],
                       ref=(band(q["runs"], "msg_per_s")[0] if cr_ else None),
                       alive_ok=all(r.get("alive") == r.get("established", r.get("alive")) for r in p["runs"]), errors=sum(r.get("errors") or 0 for r in p["runs"]))
                  for p, q in zip(cv_["pingpong"], (cr_ or cv_)["pingpong"])])

# ---------------------------------------------------------------- pipeline
pl = load("bench_pipeline_velora.json")
if pl:
    fig, ax = plt.subplots(1, 2, figsize=(12, 4.3))
    errbar(ax[0], [p["depth"] for p in pl["publish"]], [p["runs"] for p in pl["publish"]], "publish_pps", C_V, "Velora, 100 conns, 64 B payload")
    ax[0].set(xscale="log", yscale="log", xlabel="PUBLISH packets per sequence (pipeline depth)", ylabel="confirmed PUBLISH pkt/s", title="Batching effect on packet rate")
    errbar(ax[1], [p["depth"] for p in pl["pingpong"]], [p["runs"] for p in pl["pingpong"]], "msg_per_s", C_V, "Velora, 100 conns")
    ax[1].set(xscale="log", yscale="log", xlabel="outstanding PINGs per connection (pipeline depth)", ylabel="completed PING/PONG /s", title="Request/response vs pipeline depth")
    for a in ax: a.yaxis.set_major_formatter(FuncFormatter(human)); a.legend(fontsize=8)
    save(fig, "pipeline_depth.png")
    SUMMARY["pipeline"] = dict(
        publish=[dict(depth=p["depth"], pps=band(p["runs"], "publish_pps")[0]) for p in pl["publish"]],
        pingpong=[dict(depth=p["depth"], mps=band(p["runs"], "msg_per_s")[0]) for p in pl["pingpong"]])

# ----------------------------------------------------------------- latency
lv, lr = load("bench_latency_velora.json"), load("bench_latency_ref.json")
if lv:
    fig, ax = plt.subplots(1, 2, figsize=(13, 4.5), gridspec_kw={"width_ratios": [1.5, 1]})
    cs = [g["conns"] for g in lv["idle"]]
    for data, col, ls, name in ((lv, C_V, "-", "Velora"), (lr, C_R, "--", "reference")):
        if not data: continue
        for k, mk, a in (("p50_us", "o", 1), ("p99_us", "s", .75), ("p999_us", "^", .5)):
            ax[0].plot(cs, [med([r[k] for r in g["runs"]]) for g in data["idle"]], color=col, ls=ls, marker=mk, alpha=a, lw=1.6,
                       label="%s %s" % (name, k.split("_")[0].replace("p999", "p99.9").replace("p50", "p50").replace("p99", "p99")))
    ax[0].set(xscale="log", yscale="log", xlabel="concurrent connections (one PING outstanding each)", ylabel="round-trip latency (µs)",
              title="Closed-loop PING→PONG latency\n(1 shared core: RTT ≈ connections ÷ throughput)")
    ax[0].legend(fontsize=7, ncol=2)
    bars = []
    for data, col, name in ((lv, C_V, "Velora"), (lr, C_R, "reference")):
        if data:
            g = data["loaded"][0]["runs"]
            bars.append((name, col, [med([r[k] for r in g]) for k in ("p50_us", "p99_us", "p999_us")], med([r["rate"] for r in g])))
    w = .35
    for i, (name, col, vals, rate) in enumerate(bars):
        ax[1].bar([x + i * w for x in range(3)], vals, w, color=col, label="%s (%s probe RTT/s)" % (name, human(rate)))
    ax[1].set_xticks([x + w / 2 for x in range(3)], ["p50", "p99", "p99.9"])
    ax[1].set(yscale="log", ylabel="latency (µs)", title="One probe connection while\n1,000 connections flood PUBLISH")
    ax[1].set_ylim(top=3e6); ax[1].legend(fontsize=8, loc="upper left")
    save(fig, "latency.png")
    SUMMARY["latency"] = dict(
        idle=[dict(conns=g["conns"], **{k: med([r[k] for r in g["runs"]]) for k in ("p50_us", "p99_us", "p999_us", "max_us", "rate")}) for g in lv["idle"]],
        loaded={k: med([r[k] for r in lv["loaded"][0]["runs"]]) for k in ("p50_us", "p99_us", "p999_us", "rate")},
        ref_idle=([dict(conns=g["conns"], **{k: med([r[k] for r in g["runs"]]) for k in ("p50_us", "p99_us", "p999_us", "rate")}) for g in lr["idle"]] if lr else None),
        ref_loaded=({k: med([r[k] for r in lr["loaded"][0]["runs"]]) for k in ("p50_us", "p99_us", "p999_us", "rate")} if lr else None))

# -------------------------------------------------------------- efficiency
if pv and pr and cv_ and cr_:
    fig, ax = plt.subplots(1, 2, figsize=(12, 3.8))
    r1 = [100 * band(a["runs"], "publish_pps")[0] / band(b["runs"], "publish_pps")[0] for a, b in zip(pv["points"], pr["points"])]
    ax[0].bar(range(len(r1)), r1, color=C_V); ax[0].axhline(100, color=C_R, ls="--")
    ax[0].set_xticks(range(len(r1)), ["%d B" % p["payload"] for p in pv["points"]]); ax[0].set(ylabel="% of reference rate", title="Velora vs minimal reference: payload sweep", ylim=(0, 115))
    labs = ["PUB %s" % human(p["conns"]) for p in cv_["publish"]] + ["PP %s" % human(p["conns"]) for p in cv_["pingpong"]]
    r2 = [100 * band(a["runs"], "publish_pps")[0] / band(b["runs"], "publish_pps")[0] for a, b in zip(cv_["publish"], cr_["publish"])] + \
         [100 * band(a["runs"], "msg_per_s")[0] / band(b["runs"], "msg_per_s")[0] for a, b in zip(cv_["pingpong"], cr_["pingpong"])]
    ax[1].bar(range(len(r2)), r2, color=[C_V] * 6 + [C_E] * 6); ax[1].axhline(100, color=C_R, ls="--")
    ax[1].set_xticks(range(len(r2)), labs, rotation=45, ha="right"); ax[1].set(title="connection sweep (blue: PUBLISH, amber: PING/PONG)", ylim=(0, 140))
    for a, rr in zip(ax, (r1, r2)):
        for i, v in enumerate(rr): a.text(i, v + 2, "%.0f" % v, ha="center", fontsize=8)
    save(fig, "efficiency_vs_reference.png")

# -------------------------------------------------------------------- soak
sk = load("bench_soak.json")
if sk:
    d = sk["samples"]; t = [x["t"] for x in d]
    fig, ax = plt.subplots(1, 3, figsize=(15, 3.8))
    ax[0].plot(t, [x["pps"] for x in d], color=C_V); ax[0].set(xlabel="seconds", ylabel="confirmed packets / s", title="Throughput over %d s (1,000 conns, 256 B)" % sk["secs"], ylim=(0, None))
    ax[0].yaxis.set_major_formatter(FuncFormatter(human))
    ax[1].plot(t, [x["rss_kib"] / 1024 for x in d], color=C_E); ax[1].set(xlabel="seconds", ylabel="server RSS (MiB)", title="Server memory", ylim=(0, None))
    ax[2].plot(t, [x["fds"] for x in d], color=C_R); ax[2].set(xlabel="seconds", ylabel="open fds in server", title="Server file descriptors", ylim=(0, None))
    save(fig, "soak.png")
    p = [x["pps"] for x in d]
    SUMMARY["soak"] = dict(secs=sk["secs"], mean_pps=st.mean(p), min_pps=min(p), max_pps=max(p), cv_pct=100 * st.pstdev(p) / st.mean(p),
                           rss_first=d[0]["rss_kib"], rss_last=d[-1]["rss_kib"], rss_max=max(x["rss_kib"] for x in d),
                           fds_first=d[0]["fds"], fds_last=d[-1]["fds"], errors=d[-1]["errors"])

# ------------------------------------------------------------ test results
suites = []
for n in ("functional", "fuzz", "stress"):
    j = load(n + ".json")
    if j:
        res = j["results"]
        suites.append((n, sum(r["status"] == "PASS" for r in res), sum(r["status"] in ("XFAIL", "XPASS") for r in res), sum(r["status"] == "FAIL" for r in res)))
if suites:
    fig, ax = plt.subplots(figsize=(7, 3))
    names = [s[0] for s in suites]
    ax.barh(names, [s[1] for s in suites], color="#2da44e", label="pass")
    ax.barh(names, [s[2] for s in suites], left=[s[1] for s in suites], color=C_E, label="known issue (xfail)")
    ax.barh(names, [s[3] for s in suites], left=[s[1] + s[2] for s in suites], color="#cf222e", label="FAIL")
    ax.set(xlabel="checks", title="Python integration suites"); ax.legend(fontsize=8, loc="lower right")
    save(fig, "test_results.png")
    SUMMARY["tests"] = {s[0]: dict(pass_=s[1], xfail=s[2], fail=s[3]) for s in suites}

sm = load("stress_metrics.json")
if sm: SUMMARY["stress_metrics"] = sm
env = (pv or cv_ or {}).get("env")
if env: SUMMARY["env"] = env
json.dump(SUMMARY, open(os.path.join(RES, "summary.json"), "w"), indent=1)
print("wrote tests/results/summary.json")
