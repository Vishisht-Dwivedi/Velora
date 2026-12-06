#!/usr/bin/env bash
#
# run_all.sh -- run the complete Velora test suite and print a summary.
#
#   ./tests/run_all.sh              unit + integration suites against build/velora
#   ./tests/run_all.sh --asan       same, against build/velora_asan (VELORA_BIN must point at it)
#   ./tests/run_all.sh --quick      skip the slow stress/legacy-scale steps
#   ./tests/run_all.sh --slow-only  run only those slow steps
#
# Requires: make release tools unit   (or simply `make test`)
# Logs:     tests/results/logs/<step>.log   JSON: tests/results/*.json
set -u
cd "$(dirname "$0")/.."
ROOT=$PWD
QUICK=0; ASAN=0; SLOW_ONLY=0
for a in "$@"; do case "$a" in --quick) QUICK=1;; --asan) ASAN=1;; --slow-only) SLOW_ONLY=1;; esac; done
ulimit -n "$(ulimit -Hn)" 2>/dev/null || true
mkdir -p tests/results/logs
export VELORA_BIN="${VELORA_BIN:-$ROOT/build/velora}"
[ $ASAN -eq 1 ] && export ASAN_OPTIONS="${ASAN_OPTIONS:-detect_leaks=1}" UBSAN_OPTIONS="${UBSAN_OPTIONS:-print_stacktrace=1}"
WS="python3 tests/lib/with_server.py"

NAMES=(); STATUS=(); TIMES=()
step() {  # step <name> <command...>
  local name=$1; shift
  local log="tests/results/logs/$(echo "$name" | tr -c 'A-Za-z0-9._-' '_').log"
  printf '%-44s ' "$name"
  local t0=$SECONDS
  if "$@" >"$log" 2>&1; then STATUS+=(PASS); echo -n "PASS"; else STATUS+=(FAIL); echo -n "FAIL"; fi
  NAMES+=("$name"); TIMES+=($((SECONDS - t0))); echo "  ($((SECONDS - t0))s)"
}

echo "Velora test suite  server=$VELORA_BIN  $(date -u +%FT%TZ)"
echo "-----------------------------------------------------------------"
if [ $SLOW_ONLY -eq 0 ]; then
step "unit: packet-view (ASan+UBSan)"        ./build/packet_view_test
step "unit: ring/codec/protocol (ASan+UBSan)" ./build/unit_core_test
step "functional (black-box conformance)"    python3 tests/functional.py
step "fuzz (oracle sweeps + model-based)"    python3 tests/fuzz.py
step "legacy: overall_single"                $WS --expect 'FSM WALK COMPLETE' -- bash tests/overall_single.sh
step "legacy: parser_walk"                   $WS --expect '9/9 checks passed' -- bash tests/parser_walk.sh
step "legacy: rx_stall (backpressure)"       $WS --expect '8/8 checks passed' -- bash tests/rx_stall.sh
step "legacy: churn 5000"                    $WS --expect 'Done' --forbid 'Failed at' -- bash tests/churn.sh 5000
step "legacy: concurrent_churn 5000"         $WS --expect 'Opened 5000' --expect 'Closed all' -- bash tests/concurrent_churn.sh 5000
step "bench smoke: packet_throughput"        $WS --expect 'RESULT\] PASS' -- ./build/tools/packet_throughput 127.0.0.1 22409 200 64 64 2
step "bench smoke: throughput_pingpong"      $WS --expect 'RESULT\] PASS' -- ./build/tools/throughput_pingpong 127.0.0.1 22409 200 16 2
fi
if [ $QUICK -eq 0 ] || [ $SLOW_ONLY -eq 1 ]; then
  step "legacy: conn_count 10000"            $WS --sigint-after 12 --expect 'Successfully opened 10000' -- bash tests/conn_count.sh 10000
  step "legacy: slowloris 2000"              $WS --sigint-after 15 --forbid '\[FATAL\]' --expect 'PHASE 3' -- bash tests/slowloris.sh 127.0.0.1 22409 2000 0.5
  step "stress (scale/leaks/overload/limits)" python3 tests/stress.py
fi

echo "-----------------------------------------------------------------"
fails=0; for s in "${STATUS[@]}"; do [ "$s" = FAIL ] && fails=$((fails+1)); done
echo "$((${#STATUS[@]} - fails))/${#STATUS[@]} steps passed"
echo
echo "Per-check results (python suites):"
python3 - <<'PY'
import json, os
for n in ("functional", "fuzz", "stress"):
    p = f"tests/results/{n}.json"
    if not os.path.exists(p): continue
    j = json.load(open(p)); r = j["results"]
    c = lambda s: sum(x["status"] == s for x in r)
    print(f"  {n:<11} {c('PASS'):>3} pass  {c('FAIL'):>3} fail  {c('XFAIL'):>3} known-issue(xfail)  {c('XPASS'):>3} xpass")
    for x in r:
        if x["status"] == "XFAIL": print(f"      known issue: {x['name'].replace('KNOWN ISSUE: ','')}")
        if x["status"] in ("FAIL", "XPASS"): print(f"      {x['status']}: {x['name']} -- {x['detail'][:150]}")
PY
if [ $fails -ne 0 ]; then echo; echo "FAILED steps (see tests/results/logs/):"; for i in "${!NAMES[@]}"; do [ "${STATUS[$i]}" = FAIL ] && echo "  - ${NAMES[$i]}"; done; exit 1; fi
exit 0
