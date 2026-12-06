#!/usr/bin/env python3
"""
mutation.py -- does the test suite actually catch bugs?

Injects deliberate bugs ("mutants") into a SCRATCH COPY of the source (the repo is
never modified), rebuilds, and runs the unit, functional and fuzz layers against each.
A mutant is "killed" when at least one layer fails.

    python3 tests/mutation.py              # all mutants (~8 minutes)
    python3 tests/mutation.py 0 4          # only mutants 0..3
Writes tests/results/mutation.json (full run only).
"""
import json, os, shutil, subprocess, sys

SRC = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
W = "/tmp/velora_mutation_work"
M = [
 ("parser: magic check removed", "src/protocol/parser.c", "if (h->magic != VR_MAGIC)", "if (0)"),
 ("parser: type upper bound off by one", "src/protocol/parser.c", "h->type > VR_PKT_ERROR ||", "h->type > VR_PKT_ERROR + 1 ||"),
 ("parser: flag bit 7 not checked", "src/protocol/parser.c", "if (h->flags & ~VR_PACKET_VALID_FLAGS)", "if ((h->flags & ~VR_PACKET_VALID_FLAGS) & 0x7F)"),
 ("protocol: stream limit 255 -> 256", "src/protocol/protocol.c", "conn->active_streams >= UINT8_MAX", "conn->active_streams > UINT8_MAX"),
 ("protocol: close forgets active_streams--", "src/protocol/protocol.c", "                    conn->active_streams--;\n", ""),
 ("protocol: stream 0 closable", "src/protocol/protocol.c", "if (stream_id == 0)\n                    {\n                        response->header.type = VR_PKT_ERROR;", "if (0)\n                    {\n                        response->header.type = VR_PKT_ERROR;"),
 ("protocol: open ack id off by one", "src/protocol/protocol.c", "response->header.stream_id = 64 * offset + idx;", "response->header.stream_id = 64 * offset + idx + (offset ? 1 : 0);"),
 ("protocol: PONG loses stream id", "src/protocol/protocol.c", "response->header.type = VR_PKT_PONG;", "response->header.type = VR_PKT_PONG; response->header.stream_id = 0;"),
 ("ring: grow drops last wrapped byte", "src/conn/ring_buffer.c", "memcpy(new_buf + first_chunk, buf->data, buf->count - first_chunk);", "memcpy(new_buf + first_chunk, buf->data, buf->count - first_chunk - 1);"),
 ("ring: consume forgets wrap modulo", "src/conn/ring_buffer.c", "buf->read_pos = (buf->read_pos + count) % buf->capacity;", "buf->read_pos = (buf->read_pos + count);"),
 ("ring: commit overflow check removed", "src/conn/ring_buffer.c", "count > buf->capacity - buf->count)", "count > buf->capacity)"),
]
lo, hi = (int(sys.argv[1]), int(sys.argv[2])) if len(sys.argv) == 3 else (0, len(M))
res = []
for name, f, old, new in M[lo:hi]:
    if os.path.exists(W): shutil.rmtree(W)
    shutil.copytree(SRC, W, ignore=shutil.ignore_patterns(".git", "results", "logs", "build"))
    p = os.path.join(W, f); s = open(p).read()
    assert old in s, "mutation site not found (source changed?): " + name
    open(p, "w").write(s.replace(old, new, 1))
    killed = []
    def run(label, cmd, t=120):
        try:
            r = subprocess.run(cmd, cwd=W, capture_output=True, text=True, timeout=t, shell=True,
                               env=dict(os.environ, VELORA_BIN=W + "/build/velora"))
            if r.returncode != 0: killed.append(label)
        except subprocess.TimeoutExpired:
            killed.append(label + "(timeout)")
    if subprocess.run("make release >/dev/null 2>&1", cwd=W, shell=True).returncode != 0:
        res.append((name, ["build-error"])); continue
    run("unit", "make unit >/dev/null 2>&1")
    run("functional", "python3 tests/functional.py")
    run("fuzz", "python3 tests/fuzz.py --scale 0.15", 150)
    res.append((name, killed)); print("%-42s %s" % (name, killed or "SURVIVED  <-- not detected"), flush=True)
print("\n%d/%d mutants killed" % (sum(1 for _, k in res if k), len(res)))
if (lo, hi) == (0, len(M)):
    json.dump(res, open(os.path.join(SRC, "tests", "results", "mutation.json"), "w"), indent=1)
sys.exit(0 if all(k for _, k in res) else 1)
