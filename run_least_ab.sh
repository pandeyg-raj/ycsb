#!/bin/bash
# =============================================================================
# run_least_ab.sh
#
# A/B test of two LEAST commits, with exactly the same workload and steps as
# "least" in run_breakdown_compare_base.sh (that script does every run).
#   old = /mydata/least_old    2ea094b8a0  signal read iterator closed
#   new = /mydata/mycassandra  dcbf88cf8b  memtable-only EC signal read
# Both folders must be built on every node, with the same conf/ files.
#
# Runs come in pairs and the order alternates, so slow drift over the session
# affects both commits the same way:
#   pair 1: old new   pair 2: new old   pair 3: old new ...
#
# Results: result_ab_TIME/r1_old, r2_new, ... (one normal "least" result each),
#   runs.txt, and ab_summary.txt (updated after every run).
#
# Run from the YCSB folder, inside tmux:
#   ./run_least_ab.sh                         real runs
#   ./run_least_ab.sh --test                  tiny runs to check the setup
#   ./run_least_ab.sh --summary result_ab_X   rebuild ab_summary.txt
# =============================================================================

MAIN=./run_breakdown_compare_base.sh
DIR_old=/mydata/least_old
SHA_old=2ea094b8a0b1fd81c579d40f7080dc61c0510e20
DIR_new=/mydata/mycassandra
SHA_new=dcbf88cf8b3559957a5c965bd455928b7fefe383
PREFIX=result_ab

die() { echo "ERROR: $*"; exit 1; }
shopt -s nullglob          # a result glob with no match is empty, not literal

summary() {
    python3 - "$1" << 'PYEOF'
import json, os, re, sys
base = sys.argv[1]
runs = []
for d in sorted(os.listdir(base), key=lambda x: int(re.match(r'r(\d+)_', x).group(1)) if re.match(r'r\d+_(old|new)$', x) else 0):
    m = re.match(r'r(\d+)_(old|new)$', d)
    p = os.path.join(base, d, "summary.json")
    if m and os.path.exists(p):
        j = json.load(open(p))
        if j["build"] != "least":
            sys.exit(f"ERROR: {d} is not a least result")
        runs.append((int(m.group(1)), m.group(2), j, open(os.path.join(base, d, "settings.txt")).read()))
if not runs:
    sys.exit("no finished runs yet")
if len({r[3] for r in runs}) != 1:
    sys.exit("ERROR: the runs used different settings (see settings.txt)")
old = [r for r in runs if r[1] == "old"]
new = [r for r in runs if r[1] == "new"]
keys = []
for r in runs:
    keys += [k for k in r[2]["metrics"] if k not in keys]
avg = lambda rs, k: sum(r[2]["metrics"][k] for r in rs) / len(rs) if rs and all(k in r[2]["metrics"] for r in rs) else None
pct = lambda x, y: f"{(y - x) / x * 100:+.1f}%" if x and y is not None else "n/a"
# change within each complete pair (runs 2i-1 and 2i)
pairs = []
byrun = {r[0]: r for r in runs}
for i in range(1, max(byrun) + 1, 2):
    a, b = byrun.get(i), byrun.get(i + 1)
    if a and b:
        pairs.append({a[1]: a, b[1]: b})
heads = [f"r{r[0]}_{r[1]}" for r in runs] + ["old avg", "new avg", "new vs old"] + [f"pair{i + 1}" for i in range(len(pairs))]
lines = ["=== LEAST A/B: old = 2ea094b8a0 (iterator fix), new = dcbf88cf8b (memtable-only signal read) ===",
         f"{len(old)} old run(s), {len(new)} new run(s), {len(pairs)} complete pair(s)",
         f"{'Metric':36s}" + "".join(f"{h:>14s}" for h in heads)]
for k in keys:
    vals = [r[2]["metrics"].get(k) for r in runs]
    fmt = lambda v: f"{v:>14,.3f}" if isinstance(v, float) else (f"{v:>14,}" if v is not None else f"{'n/a':>14s}")
    o, n = avg(old, k), avg(new, k)
    pc = [pct(p["old"][2]["metrics"].get(k), p["new"][2]["metrics"].get(k)) for p in pairs]
    lines.append(f"{k:36s}" + "".join(fmt(v) for v in vals) + fmt(o) + fmt(n) + f"{pct(o, n):>14s}" + "".join(f"{c:>14s}" for c in pc))
lines.append("new vs old = change of the averages; pairN = change within that pair (new relative to old).")
lines.append("Latency, disk reads and refaults: lower is better. Throughput: higher is better.")
lines.append("p50/p95/p99 averages are averages of each run's percentile.")
for r in runs:
    lines += [f"WARNING (r{r[0]}_{r[1]}): {p}" for p in r[2]["problems"]]
text = "\n".join(lines) + "\n"
open(os.path.join(base, "ab_summary.txt"), "w").write(text)
print(text)
PYEOF
}

TEST=""
case "${1:-}" in
    --summary) [ $# -eq 2 ] && [ -d "$2" ] || die "usage: $0 --summary RESULT_FOLDER"; summary "$2"; exit $? ;;
    --test)    TEST=--test; PREFIX=result_TEST_ab ;;
    "") ;;
    *) die "unknown option '$1'" ;;
esac
[ -f "$MAIN" ] || die "run this from the YCSB folder ($MAIN not found)"

read -r -p "Number of pairs (each pair = one old and one new run): " PAIRS
read -r -p "Write (load) threads: " WTHREADS
read -r -p "Run threads (measure): " THREADS
[[ "$PAIRS" =~ ^[1-9]$ ]] || die "pairs must be 1-9"
[[ "$WTHREADS" =~ ^[1-9][0-9]*$ && "$THREADS" =~ ^[1-9][0-9]*$ ]] || die "thread counts must be positive numbers"

ORDER=()
for ((p = 1; p <= PAIRS; p++)); do
    if [ $((p % 2)) = 1 ]; then ORDER+=(old new); else ORDER+=(new old); fi
done
echo ""
echo "old = ${DIR_old} @ ${SHA_old:0:10}"
echo "new = ${DIR_new} @ ${SHA_new:0:10}"
echo "Run order: ${ORDER[*]}  (${#ORDER[@]} runs, threads ${WTHREADS}/${THREADS})"
echo "Each run stops Cassandra and deletes data/ and logs/ of its own folder before and after it."
echo "Every run first checks both folders on every node and stops if anything is wrong."
read -r -p "Continue? (yes/no): " ok
[ "$ok" = "yes" ] || { echo "Aborted. Nothing was changed."; exit 1; }

BASE="${PREFIX}_$(date +%Y%m%d_%H%M%S)"
mkdir "$BASE" || die "result folder ${BASE} already exists"
echo "old ${DIR_old} ${SHA_old}" > "${BASE}/builds.txt"
echo "new ${DIR_new} ${SHA_new}" >> "${BASE}/builds.txt"
for ((i = 1; i <= ${#ORDER[@]}; i++)); do
    v=${ORDER[i-1]}
    dvar="DIR_${v}"; svar="SHA_${v}"
    echo ""
    echo "################################################################"
    echo ">>> A/B run ${i} of ${#ORDER[@]}: ${v} (${!dvar} @ ${!svar:0:10})  $(date '+%F %T')"
    echo "################################################################"
    AB_DIR_least="${!dvar}" AB_SHA_least="${!svar}" AB_RESULT_PREFIX="${BASE}/r${i}_${v}" \
        bash "$MAIN" $TEST <<< "least"$'\n'"${WTHREADS}"$'\n'"${THREADS}"$'\n'"yes"
    rc=$?
    out=( "${BASE}/r${i}_${v}_least_"* )
    [ "$rc" = 0 ] || die "run ${i} (${v}) failed (exit ${rc}); results so far are in ${BASE}/ ${out[*]}"
    [ ${#out[@]} = 1 ] && [ -f "${out[0]}/summary.json" ] || die "run ${i} (${v}): result folder not found in ${BASE}/"
    mv "${out[0]}" "${BASE}/r${i}_${v}" || die "could not rename ${out[0]}"
    echo "r${i} ${v} ${!svar} $(date '+%F %T')" >> "${BASE}/runs.txt"
    summary "$BASE" > /dev/null || echo "WARNING: could not update ${BASE}/ab_summary.txt"
done
summary "$BASE"
echo ">>> A/B done: ${BASE}/"
