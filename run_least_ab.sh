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
# Optionally one Cassandra base run (/mydata/baseBranch, normal table) follows,
# with the same workload, so all three are measured with the same CPU settings.
#
# CPU speed: every machine (node0-node5) must run with the performance
# governor and the C1E and C6 idle states disabled (cpu_fixed.sh on). This is
# checked before the session and before every run; the session stops if it is
# not so. The CPU clock of every machine is sampled every 30 s (cpu_mhz.txt).
#
# Results: result_ab_TIME/r1_old, r2_new, ... (one normal "least" result each),
#   rN_base (the Cassandra base result, if chosen),
#   runs.txt, cpu.txt, cpu_mhz.txt, and ab_summary.txt (updated after every run).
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
DIR_base=/mydata/baseBranch    # only shown and recorded; the compare script checks it
SHA_base=56a7c3f76bd6220336272b9bea369497f99ac3ed
PREFIX=result_ab
SSH_USER=rzp5412
CPU_HOSTS="1 2 3 4 5 6"      # 10.10.1.1 = node0 (client), 10.10.1.2-6 = node1-node5
SAMPLE_SEC=30

die() { echo "ERROR: $*"; exit 1; }
shopt -s nullglob          # a result glob with no match is empty, not literal

# Prints "gov=[16 performance] deep_on=0 mhz=2400": the governors in use, how many
# C1E/C6 idle states are still enabled, and the average current clock.
CPU_STATE=$(cat << 'EOF'
c=/sys/devices/system/cpu
g=$(cat $c/cpu[0-9]*/cpufreq/scaling_governor | sort | uniq -c | xargs)
e=0
for s in $c/cpu[0-9]*/cpuidle/state*; do
    case $(cat $s/name) in C1E|C6) [ "$(cat $s/disable)" = 1 ] || e=$((e + 1)) ;; esac
done
m=$(awk '/MHz/{s+=$4; n++} END{printf "%.0f", s/n}' /proc/cpuinfo)
echo "gov=[$g] deep_on=$e mhz=$m"
EOF
)
cpu_state() { timeout 20 ssh ${SSH_USER}@10.10.1.$1 "$CPU_STATE" 2> /dev/null; }

# One line per machine; returns 1 if any machine is not at fixed speed.
cpu_check() {
    local n s bad=0 re='^gov=\[[0-9]+ performance\] deep_on=0 mhz=[0-9]+$'
    for n in $CPU_HOSTS; do
        s=$(cpu_state $n)
        if [[ "$s" =~ $re ]]; then echo "  node$((n - 1)) OK $s"; else echo "  node$((n - 1)) PROBLEM: ${s:-no answer}"; bad=1; fi
    done
    return $bad
}

# Every SAMPLE_SEC seconds: clock of every machine, labelled with the current run.
sampler() {
    local r n m
    while :; do
        r=$(cat "${BASE}/.current" 2> /dev/null)
        for n in $CPU_HOSTS; do
            m=$(cpu_state $n | grep -oE 'mhz=[0-9]+' | cut -d= -f2)
            echo "$(date '+%F %T') ${r:-none} node$((n - 1)) ${m:-NA}" >> "${BASE}/cpu_mhz.txt"
        done
        /bin/sleep $SAMPLE_SEC
    done
}

summary() {
    python3 - "$1" << 'PYEOF'
import json, os, re, sys
base = sys.argv[1]
TIMERS = ["CoordinatorReadTotal", "CoordinatorWriteTotal", "ReadCommandReplica", "WriteCommandReplica",
          "SStableRead", "MemtableRead", "encoding"]

def extras(d):
    """Server timers (average of the 5 servers) and CPU clock for run folder d."""
    m = {}
    p = os.path.join(base, d, "breakdown.txt")
    if os.path.exists(p):
        t = {}
        for line in open(p):
            x = re.match(r'^ycsb,(\w+),avg=([\d.]+),p95=([\d.]+),p99=([\d.]+),', line.strip())
            if x:
                t.setdefault(x.group(1), []).append((float(x.group(2)), float(x.group(4))))
        for name in TIMERS:
            if name in t:
                v = t[name]
                m[f"srv {name} avg us"] = sum(a for a, _ in v) / len(v)
                m[f"srv {name} p99 us"] = sum(b for _, b in v) / len(v)
    p = os.path.join(base, "cpu_mhz.txt")
    if os.path.exists(p):
        srv, cli = [], []
        for line in open(p):
            f = line.split()
            if len(f) == 5 and f[2] == d and f[4].isdigit():
                (cli if f[3] == "node0" else srv).append(int(f[4]))
        if srv:
            m["Server CPU MHz (avg)"] = sum(srv) / len(srv)
        if cli:
            m["Client CPU MHz (avg)"] = sum(cli) / len(cli)
    return m

runs = []
for d in sorted(os.listdir(base), key=lambda x: int(re.match(r'r(\d+)_', x).group(1)) if re.match(r'r\d+_(old|new|base)$', x) else 0):
    m = re.match(r'r(\d+)_(old|new|base)$', d)
    p = os.path.join(base, d, "summary.json")
    if m and os.path.exists(p):
        j = json.load(open(p))
        want = "cassandra" if m.group(2) == "base" else "least"
        if j["build"] != want:
            sys.exit(f"ERROR: {d} is not a {want} result")
        j["metrics"].update(extras(d))
        runs.append((int(m.group(1)), m.group(2), j, open(os.path.join(base, d, "settings.txt")).read()))
if not runs:
    sys.exit("no finished runs yet")
if len({r[3] for r in runs}) != 1:
    sys.exit("ERROR: the runs used different settings (see settings.txt)")
old = [r for r in runs if r[1] == "old"]
new = [r for r in runs if r[1] == "new"]
bas = [r for r in runs if r[1] == "base"]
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
    if a and b and {a[1], b[1]} == {"old", "new"}:
        pairs.append({a[1]: a, b[1]: b})
heads = [f"r{r[0]}_{r[1]}" for r in runs] + ["old avg", "new avg", "new vs old"] + [f"pair{i + 1}" for i in range(len(pairs))]
if bas:
    heads += ["old vs base", "new vs base"]
lines = ["=== LEAST A/B: old = 2ea094b8a0 (iterator fix), new = dcbf88cf8b (memtable-only signal read) ===",
         f"{len(old)} old run(s), {len(new)} new run(s), {len(pairs)} complete pair(s), {len(bas)} Cassandra base run(s) (56a7c3f76b, RF=3)",
         "CPU fixed speed checked before every run: " + ("yes (cpu.txt)" if os.path.exists(os.path.join(base, "cpu.txt")) else "NO (no cpu.txt)"),
         f"{'Metric':36s}" + "".join(f"{h:>14s}" for h in heads)]
for k in keys:
    vals = [r[2]["metrics"].get(k) for r in runs]
    fmt = lambda v: f"{v:>14,.3f}" if isinstance(v, float) else (f"{v:>14,}" if v is not None else f"{'n/a':>14s}")
    o, n = avg(old, k), avg(new, k)
    pc = [pct(p["old"][2]["metrics"].get(k), p["new"][2]["metrics"].get(k)) for p in pairs]
    if bas:
        b = avg(bas, k)
        pc += [pct(b, o), pct(b, n)]
    lines.append(f"{k:36s}" + "".join(fmt(v) for v in vals) + fmt(o) + fmt(n) + f"{pct(o, n):>14s}" + "".join(f"{c:>14s}" for c in pc))
lines.append("new vs old = change of the averages; pairN = change within that pair (new relative to old).")
lines.append("old/new vs base = LEAST average relative to the Cassandra base run (old avg and new avg do not include base).")
lines.append("Latency, disk reads and refaults: lower is better. Throughput: higher is better.")
lines.append("p50/p95/p99 averages are averages of each run's percentile.")
lines.append("srv = breakdown timer, average of the 5 servers. encoding and MemtableRead run the same code in both")
lines.append("builds: if they differ between old and new, the CPUs ran at different speeds.")
lines.append(f"CPU MHz = average of the samples taken every 30 s during the run (load + measure).")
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

echo "CPU settings (performance governor, C1E and C6 disabled, on node0-node5):"
cpu_check || die "not every machine is at fixed CPU speed. Run on node0:  for n in 1 2 3 4 5 6; do ssh 10.10.1.\$n 'sudo bash -s on' < cpu_fixed.sh; done"

read -r -p "Number of pairs (each pair = one old and one new run): " PAIRS
read -r -p "Write (load) threads: " WTHREADS
read -r -p "Run threads (measure): " THREADS
[[ "$PAIRS" =~ ^[1-9]$ ]] || die "pairs must be 1-9"
[[ "$WTHREADS" =~ ^[1-9][0-9]*$ && "$THREADS" =~ ^[1-9][0-9]*$ ]] || die "thread counts must be positive numbers"
read -r -p "Also run Cassandra base (baseBranch, normal table) after the LEAST runs? (yes/no): " WITH_BASE
[[ "$WITH_BASE" =~ ^(yes|no)$ ]] || die "answer yes or no"

ORDER=()
for ((p = 1; p <= PAIRS; p++)); do
    if [ $((p % 2)) = 1 ]; then ORDER+=(old new); else ORDER+=(new old); fi
done
[ "$WITH_BASE" = yes ] && ORDER+=(base)
echo ""
echo "old = ${DIR_old} @ ${SHA_old:0:10}"
echo "new = ${DIR_new} @ ${SHA_new:0:10}"
[ "$WITH_BASE" = yes ] && echo "base = ${DIR_base} @ ${SHA_base:0:10} (Cassandra, RF=3, normal table)"
echo "Run order: ${ORDER[*]}  (${#ORDER[@]} runs, threads ${WTHREADS}/${THREADS})"
echo "Each run stops Cassandra and deletes data/ and logs/ of its own folder before and after it."
echo "Every run first checks both folders on every node and the CPU settings, and stops if anything is wrong."
read -r -p "Continue? (yes/no): " ok
[ "$ok" = "yes" ] || { echo "Aborted. Nothing was changed."; exit 1; }

BASE="${PREFIX}_$(date +%Y%m%d_%H%M%S)"
mkdir "$BASE" || die "result folder ${BASE} already exists"
echo "old ${DIR_old} ${SHA_old}" > "${BASE}/builds.txt"
echo "new ${DIR_new} ${SHA_new}" >> "${BASE}/builds.txt"
[ "$WITH_BASE" = yes ] && echo "base ${DIR_base} ${SHA_base}" >> "${BASE}/builds.txt"
echo "between" > "${BASE}/.current"
sampler &
SAMPLER=$!
trap 'pkill -P $SAMPLER 2> /dev/null; kill $SAMPLER 2> /dev/null' EXIT
for ((i = 1; i <= ${#ORDER[@]}; i++)); do
    v=${ORDER[i-1]}
    dvar="DIR_${v}"; svar="SHA_${v}"
    echo ""
    echo "################################################################"
    echo ">>> A/B run ${i} of ${#ORDER[@]}: ${v} (${!dvar} @ ${!svar:0:10})  $(date '+%F %T')"
    echo "################################################################"
    cpu=$(cpu_check); crc=$?
    printf '== before r%s_%s %s\n%s\n' "$i" "$v" "$(date '+%F %T')" "$cpu" >> "${BASE}/cpu.txt"
    [ "$crc" = 0 ] || { echo "$cpu"; die "CPU is not at fixed speed before run ${i}; nothing was started (see ${BASE}/cpu.txt)"; }
    echo "r${i}_${v}" > "${BASE}/.current"
    if [ "$v" = base ]; then
        AB_RESULT_PREFIX="${BASE}/r${i}_${v}" \
            bash "$MAIN" $TEST <<< "cassandra"$'\n'"${WTHREADS}"$'\n'"${THREADS}"$'\n'"normal"$'\n'"yes"
        rc=$?
        b=cassandra
    else
        AB_DIR_least="${!dvar}" AB_SHA_least="${!svar}" AB_RESULT_PREFIX="${BASE}/r${i}_${v}" \
            bash "$MAIN" $TEST <<< "least"$'\n'"${WTHREADS}"$'\n'"${THREADS}"$'\n'"yes"
        rc=$?
        b=least
    fi
    echo "between" > "${BASE}/.current"
    out=( "${BASE}/r${i}_${v}_${b}_"* )
    [ "$rc" = 0 ] || die "run ${i} (${v}) failed (exit ${rc}); results so far are in ${BASE}/ ${out[*]}"
    [ ${#out[@]} = 1 ] && [ -f "${out[0]}/summary.json" ] || die "run ${i} (${v}): result folder not found in ${BASE}/"
    mv "${out[0]}" "${BASE}/r${i}_${v}" || die "could not rename ${out[0]}"
    echo "r${i} ${v} ${!svar} $(date '+%F %T')" >> "${BASE}/runs.txt"
    summary "$BASE" > /dev/null || echo "WARNING: could not update ${BASE}/ab_summary.txt"
done
cpu=$(cpu_check) || echo "WARNING: CPU settings changed during the session (see ${BASE}/cpu.txt)"
printf '== after all runs %s\n%s\n' "$(date '+%F %T')" "$cpu" >> "${BASE}/cpu.txt"
summary "$BASE"
echo ">>> A/B done: ${BASE}/"
