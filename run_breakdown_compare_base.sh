#!/bin/bash
# =============================================================================
# run_breakdown_compare_base.sh
#
# Same steps as old/run_breakdown_compare_fast27.sh. Compares regular Cassandra and LEAST:
#   cassandra = branch baseBranch  (56a7c3f76b), RF=3, create_table_rep_compr_on
#   least     = branch mycassandra (dcbf88cf8b), RF=5, create_table_ec_compr_on
# Both get the same records, warmup reads, threads, memory limit and workload.
# The script asks which table program cassandra uses:
#   normal = create_table_rep_compr_on       (speculative_retry default, 99p)
#   spec   = create_table_rep_compr_on_spec  (speculative_retry = 'ALWAYS')
#
# Per build (one run): wipe that build's data -> load -> settle -> 32GB cgroup
#   restart -> warmup -> 50/50 workload with compaction ON -> settle -> summary
#   -> stop Cassandra, save system.log, delete that build's data/ and logs/.
#   If a run fails, data/ and logs/ are kept so you can check what happened.
#
# "once" does one full run of each build: cassandra then least. It cleans up like
#   "both" and uses the same result folders, but with run1 only, no combined.txt.
#
# "both" does two full runs with the order swapped:
#   run1 = cassandra then least, run2 = least then cassandra.
#   Before each run, Cassandra is stopped and data/ and logs/ of BOTH builds
#   are deleted on every node. Result folders are never deleted.
#   Results: result_compare_base_TIME/{run1,run2}/{cassandra,least}/,
#   comparison.txt in each run folder, and combined.txt for both runs.
#
# Run from the YCSB folder, inside tmux:
#   ./run_breakdown_compare_base.sh                     real run
#   ./run_breakdown_compare_base.sh --test              tiny run to check the setup
#   ./run_breakdown_compare_base.sh --compare CASSANDRA LEAST  compare two result folders
#
# Both builds must already be built in the folders below on EVERY node,
# with the same active settings. Only one build runs at a time.
# =============================================================================

# -- Builds (edit the folders if yours are different) -------------------------
DIR_cassandra=/mydata/baseBranch
# run_least_ab.sh sets AB_DIR_least / AB_SHA_least / AB_RESULT_PREFIX to test another LEAST commit.
DIR_least=${AB_DIR_least:-/mydata/mycassandra}
SHA_cassandra=56a7c3f76bd6220336272b9bea369497f99ac3ed
SHA_least=${AB_SHA_least:-dcbf88cf8b3559957a5c965bd455928b7fefe383}

# -- Config (same values as old/run_breakdown_cachemiss.sh) -------------------
YCSB_DIR=bin/ycsb.sh
DB=cassandra-cql
MEASURE_OPS=10000000
FIELD_LENGTH=10000
RECORD_COUNT=7000000
CACHE_SIZE="32GB"
COMPRESSION="on"
REQUEST_DIST="uniform"
READ_PROP=0.5
UPDATE_PROP=0.5
MIN_WARMUP_OPS=1000000
SETTLE_SECS=60            # extra wait after every node sees all nodes UN
TEST_WAIT_SECS=0          # --test sets this: short wait instead of the compaction wait

BD_NODES=(1 2 3 4 5)       # servers node1-node5; node0 (10.10.1.1) is the client
SSH_USER=rzp5412
CGROUP=/sys/fs/cgroup/mylimitedgroup
DATA_DEV=dm-0              # /mydata LV
TABLE_BIN_cassandra="create_table_rep_compr_${COMPRESSION}"
TABLE_BIN_least="create_table_ec_compr_${COMPRESSION}"
RF_cassandra=3
RF_least=5
CONF_FILES="cassandra.yaml cassandra-env.sh jvm-server.options jvm11-server.options jvm17-server.options"
RESULT_PREFIX="${AB_RESULT_PREFIX:-result_compare_base}"

# =============================================================================
# Summary and comparison
# =============================================================================
analyze() {
    python3 - "$@" << 'PYEOF'
import json, os, re, sys
from array import array

def disk(path):
    d = {}
    for line in open(path):
        p = line.split()
        if len(p) >= 7:
            d[p[0]] = int(p[6]) * 512      # sectors read -> bytes
    return d

def memstat(path):
    d, node = {}, None
    for line in open(path):
        m = re.match(r'### (node\d+)', line)
        if m:
            node = m.group(1); d[node] = {}
            continue
        p = line.split()
        if node and len(p) == 2 and p[1].isdigit():
            d[node][p[0]] = int(p[1])
    return d

def compaction(path):
    out = 0
    for line in open(path):
        m = re.search(r'bytes_out=(\d+)', line)
        if m:
            out += int(m.group(1))
    return out

def summarize(outdir, build, expected_ops, nodes):
    f = lambda name: os.path.join(outdir, name)
    expected_ops, nodes = int(expected_ops), nodes.split()
    problems, m = [], {}

    lat = {}
    for line in open(f("Measure.scr")):
        p = line.split(',')
        if len(p) >= 3 and p[2].strip().isdigit():
            lat.setdefault(p[0].strip(), array('q')).append(int(p[2]))
    ok = failed = 0
    for op in sorted(lat):
        if op == "CLEANUP":
            continue
        v = sorted(lat[op]); n = len(v)
        if op.endswith("-FAILED"):
            failed += n
            m[f"{op} count"] = n
            continue
        ok += n
        q = lambda x: v[min(n - 1, int(n * x))] / 1000.0
        m[f"{op} count"] = n
        m[f"{op} mean ms"] = sum(v) / n / 1000.0
        m[f"{op} p50 ms"] = q(0.50)
        m[f"{op} p95 ms"] = q(0.95)
        m[f"{op} p99 ms"] = q(0.99)
    m["Failed ops"] = failed
    if ok != expected_ops:
        problems.append(f"{ok} successful ops, expected {expected_ops}")
    if failed:
        problems.append(f"{failed} failed ops")

    t = re.findall(r'\[OVERALL\], Throughput\(ops/sec\), ([0-9.Ee+]+)', open(f("measure.log")).read())
    if t:
        m["Throughput ops/s"] = float(t[-1])
    else:
        problems.append("no throughput line in measure.log")

    d = [disk(f(f"diskstats_{x}.txt")) for x in ("before", "workload_end", "after_settle")]
    if all(n in x for n in nodes for x in d):
        m["Disk read during workload GiB"] = sum(d[1][n] - d[0][n] for n in nodes) / 2**30
        m["Disk read incl. final settle GiB"] = sum(d[2][n] - d[0][n] for n in nodes) / 2**30
    else:
        problems.append("disk counters missing for some nodes")

    a, b = memstat(f("memstat_before.txt")), memstat(f("memstat_workload_end.txt"))
    for key, label in (("workingset_refault_file", "File refaults"), ("pgmajfault", "Major page faults")):
        if all(key in x.get(n, {}) for n in nodes for x in (a, b)):
            m[label] = sum(b[n][key] - a[n][key] for n in nodes)
        else:
            problems.append(f"{key} missing for some nodes")

    m["Compaction written incl. settle GB"] = (
        compaction(f("compaction_after.txt")) - compaction(f("compaction_before.txt"))) / 1e9

    json.dump({"build": build, "metrics": m, "problems": problems},
              open(f("summary.json"), "w"), indent=1)
    lines = [f"=== {build}: 50/50 workload, compaction ON ==="]
    lines += [f"{k:36s} {v:>16,.3f}" if isinstance(v, float) else f"{k:36s} {v:>16,}" for k, v in m.items()]
    lines += [f"WARNING: {p}" for p in problems] or ["All expected operations succeeded."]
    lines.append("Disk reads include compaction, so they are not a pure cache-miss measure.")
    text = "\n".join(lines) + "\n"
    open(f("summary.txt"), "w").write(text)
    print(text)

def compare(exp_dir, cur_dir, outfile=None):
    e, c = (json.load(open(os.path.join(x, "summary.json"))) for x in (exp_dir, cur_dir))
    if (e["build"], c["build"]) != ("cassandra", "least"):
        sys.exit("ERROR: give the cassandra folder first, then the least folder")
    s = [open(os.path.join(x, "settings.txt")).read() for x in (exp_dir, cur_dir)]
    if s[0] != s[1]:
        sys.exit("ERROR: the two runs used different settings (see settings.txt in each folder)")
    em, cm = e["metrics"], c["metrics"]
    fmt = lambda x: "n/a" if x is None else f"{x:,.3f}" if isinstance(x, float) else f"{x:,}"
    lines = ["=== cassandra vs least (change = least relative to cassandra) ===",
             f"{'Metric':36s} {'cassandra':>16s} {'least':>16s} {'change':>9s}"]
    for k in list(em) + [k for k in cm if k not in em]:
        x, y = em.get(k), cm.get(k)
        ch = f"{(y - x) / x * 100:+.1f}%" if x and y is not None else "n/a"
        lines.append(f"{k:36s} {fmt(x):>16s} {fmt(y):>16s} {ch:>9s}")
    lines.append("Throughput: higher is better. Latency, disk reads and refaults: lower is better.")
    lines.append("One run per build: small differences may just be run-to-run variation.")
    for r in (e, c):
        lines += [f"WARNING ({r['build']}): {p}" for p in r["problems"]]
    text = "\n".join(lines) + "\n"
    if outfile:
        open(outfile, "w").write(text)
    print(text)

def combine(base):
    runs, settings, notes = [], set(), []
    for r in ("run1", "run2"):
        run = {}
        for b in ("cassandra", "least"):
            d = os.path.join(base, r, b)
            j = json.load(open(os.path.join(d, "summary.json")))
            if j["build"] != b:
                sys.exit(f"ERROR: {d} has results for {j['build']}")
            settings.add(open(os.path.join(d, "settings.txt")).read())
            notes += [f"WARNING ({r} {b}): {p}" for p in j["problems"]]
            run[b] = j["metrics"]
        runs.append(run)
    if len(settings) != 1:
        sys.exit("ERROR: the runs used different settings")
    pct = lambda x, y: f"{(y - x) / x * 100:+.1f}%" if x else "n/a"
    heads = ("cassandra r1", "cassandra r2", "least r1", "least r2", "change r1", "change r2", "change avg")
    lines = ["=== Both runs (change = least relative to cassandra) ===",
             "run1 = cassandra first, run2 = least first",
             f"{'Metric':36s}" + "".join(f"{h:>16s}" for h in heads)]
    keys = []
    for run in runs:
        for b in ("cassandra", "least"):
            keys += [k for k in run[b] if k not in keys]
    for k in keys:
        f = [run["cassandra"].get(k) for run in runs]
        c = [run["least"].get(k) for run in runs]
        if None in f + c:
            lines.append(f"{k:36s}  missing in at least one result")
            continue
        lines.append(f"{k:36s}" + "".join(f"{v:>16,.3f}" for v in f + c)
                     + "".join(f"{pct(x, y):>16s}" for x, y in zip(f, c)) + f"{pct(sum(f), sum(c)):>16s}")
    lines.append("change avg compares the average of the two runs. For p50/p95/p99 it is an")
    lines.append("average of percentiles, not the percentile of all operations together.")
    text = "\n".join(lines + notes) + "\n"
    open(os.path.join(base, "combined.txt"), "w").write(text)
    print(text)

{"summarize": summarize, "compare": compare, "combine": combine}[sys.argv[1]](*sys.argv[2:])
PYEOF
}

# =============================================================================
# Cluster helpers
# =============================================================================
die() { echo "ERROR: $*"; exit 1; }

# IPs are offset by 1: node1 = 10.10.1.2 ... node5 = 10.10.1.6
node_ip() { echo "10.10.1.$(($1 + 1))"; }

remote() { local node=$1; shift; ssh ${SSH_USER}@$(node_ip $node) "$@"; }

# Check both builds on every node. Nothing is stopped or deleted here.
preflight() {
    echo "--- Checking both builds on every node ---"
    local bad=0 node
    for node in "${BD_NODES[@]}"; do
        echo "node${node} ($(node_ip $node)):"
        ssh ${SSH_USER}@$(node_ip $node) bash -s -- \
            "$DIR_cassandra" "$SHA_cassandra" "$DIR_least" "$SHA_least" \
            "$CGROUP" "$DATA_DEV" "$(node_ip $node)" $CONF_FILES << 'EOF' || bad=1
d1=$1; s1=$2; d2=$3; s2=$4; cgroup=$5; dev=$6; myip=$7; shift 7
rsjar=JavaReedSolomon.jar
rc=0
fail() { echo "  PROBLEM: $*"; rc=1; }
# active settings only
norm() { tr -d '\r' < "$1" | sed 's/[[:space:]]*$//' | grep -vE '^[[:space:]]*(#|$)'; }
active() {
    case "$1" in
        *.options)         norm "$1" | sort -u ;;                                        # repeated options are harmless
        */cassandra-env.sh) norm "$1" | grep -v 'com.sun.management.jmxremote' ;;        # only used by nodetool
        *)                 norm "$1" ;;
    esac
}
check() {
    local dir=$1 sha=$2 head dirty
    [ -x "$dir/bin/cassandra" ] || { fail "$dir/bin/cassandra not found"; return; }
    ls "$dir"/build/apache-cassandra*.jar > /dev/null 2>&1 || fail "$dir is not built (no jar in build/)"
    head=$(git -C "$dir" rev-parse HEAD 2>&1)
    [ "$head" = "$sha" ] || fail "$dir is at '$head', expected $sha"
    dirty=$(git -C "$dir" status --porcelain --untracked-files=no -- src 2>&1)
    [ -z "$dirty" ] || fail "$dir has local changes under src/ (or git failed): $dirty"
    [ -L "$dir/data" ] && fail "$dir/data is a symlink; each build needs its own data folder"
    [ -L "$dir/logs" ] && fail "$dir/logs is a symlink; each build needs its own logs folder"
    grep -nE '^(data_file_directories|local_system_data_file_directory|commitlog_directory|saved_caches_directory|hints_directory|cdc_raw_directory):' "$dir/conf/cassandra.yaml" \
        && fail "$dir/conf/cassandra.yaml sets the paths above, so the builds could share data"
    norm "$dir/conf/cassandra.yaml" | grep -qE "^listen_address:[[:space:]]*[\"']?${myip}[\"']?([[:space:]]+#.*)?\$" \
        || fail "$dir/conf/cassandra.yaml does not have listen_address: $myip"
}
check "$d1" "$s1"
check "$d2" "$s2"
# LEAST only. bin/cassandra loads lib/*.jar only. Without this jar every EC encode
# fails, but Cassandra still runs and serves full values.
if [ ! -f "$d2/lib/$rsjar" ]; then
    fail "$d2/lib/$rsjar is missing (fix: cp $d2/$rsjar $d2/lib/)"
elif ! cmp -s "$d2/$rsjar" "$d2/lib/$rsjar"; then
    fail "$d2/lib/$rsjar does not match $d2/$rsjar"
fi
ec="$d2/conf/ECConfig.yaml"
if [ ! -f "$ec" ]; then fail "$ec is missing"
else
    norm "$ec" | grep -qE "^ec_column:[[:space:]]*[\"']?field0[\"']?([[:space:]]+#.*)?\$" || fail "$ec: ec_column must be field0"
    norm "$ec" | grep -qE '^data_shards:[[:space:]]*3([[:space:]]+#.*)?$' || fail "$ec: data_shards must be 3"
    norm "$ec" | grep -qE '^parity_shards:[[:space:]]*2([[:space:]]+#.*)?$' || fail "$ec: parity_shards must be 2"
    norm "$ec" | grep -E '^ec_configs:' | grep -qF "${myip}:" || fail "$ec: ec_configs does not have $myip"
fi
[ "$(readlink -f "$d1")" != "$(readlink -f "$d2")" ] || fail "both builds use the same folder"
for c in "$@"; do
    [ ! -e "$d1/conf/$c" ] && [ ! -e "$d2/conf/$c" ] && continue
    if [ ! -e "$d1/conf/$c" ] || [ ! -e "$d2/conf/$c" ]; then fail "conf/$c is missing in one build"; continue; fi
    d=$(diff <(active "$d1/conf/$c") <(active "$d2/conf/$c")) || fail "conf/$c differs (< $d1, > $d2):
$d"
done
[ -d "$cgroup" ] || fail "cgroup $cgroup missing"
command -v vmtouch > /dev/null || fail "vmtouch missing"
grep -qw "$dev" /proc/diskstats || fail "$dev not in /proc/diskstats"
[ "$rc" = 0 ] && echo "  OK"
exit $rc
EOF
    done
    [ "$bad" = "0" ] || die "setup check failed. Nothing was stopped or deleted."
}

# Stops whichever build is running (matches any Cassandra java process).
stop_cluster() {
    echo "=== Stopping Cassandra on all nodes ==="
    local node attempts
    for node in "${BD_NODES[@]}"; do
        remote $node "ps -ef | grep '[j]ava' | grep -i 'cassandra' | awk '{print \$2}' | xargs -r kill 2>/dev/null; true" &
    done
    wait
    for node in "${BD_NODES[@]}"; do
        attempts=0
        while remote $node "ps -ef | grep '[j]ava' | grep -i 'cassandra' > /dev/null 2>&1"; do
            sleep 10; attempts=$((attempts + 1))
            if [ "$attempts" -eq 6 ]; then
                remote $node "ps -ef | grep '[j]ava' | grep -i 'cassandra' | awk '{print \$2}' | xargs -r kill -9 2>/dev/null; true"
            fi
            [ "$attempts" -ge 8 ] && die "could not stop Cassandra on node${node}"
        done
        echo "  node${node} stopped"
    done
}

wait_un() {
    local node=$1 a=0
    until remote $node "${CASS_DIR}/bin/nodetool status 2>/dev/null | grep -w '$(node_ip $node)' | grep -q '^UN'"; do
        sleep 10; a=$((a + 1)); echo "  waiting for node${node} UN... (${a}/30)"
        [ "$a" -ge 30 ] && die "node${node} not UN after 5 min. Check ${CASS_DIR}/logs/system.log"
    done
    echo "  node${node} UN"
}

# Every node must see all nodes UN before a workload starts.
wait_cluster_ready() {
    local total=${#BD_NODES[@]} a=0 ok node c
    while true; do
        ok=1
        for node in "${BD_NODES[@]}"; do
            c=$(remote $node "${CASS_DIR}/bin/nodetool status 2>/dev/null | grep -c '^UN'")
            [ "${c:-0}" = "$total" ] || ok=0
        done
        [ "$ok" = "1" ] && break
        a=$((a + 1)); [ "$a" -ge 60 ] && die "cluster not fully UN after 10 min"
        sleep 10
    done
    echo "  all nodes see ${total}/${total} UN; waiting ${SETTLE_SECS}s more"
    sleep "$SETTLE_SECS"
}

# Check the code that is actually running ("-dirty" from config edits is fine).
check_running_build() {
    local node sha
    for node in "${BD_NODES[@]}"; do
        sha=$(remote $node "${CASS_DIR}/bin/nodetool version -v 2>/dev/null | awk '/GitSHA/{print \$NF}'")
        echo "node${node} GitSHA=${sha}" | tee -a "${OUT_DIR}/running_build.txt"
        [ "${sha%-dirty}" = "$EXPECTED_SHA" ] || \
            die "node${node} runs '${sha}', expected ${EXPECTED_SHA}. Rebuild ${CASS_DIR} with: ant clean && ant"
    done
}

# Count the replicas of every token range, as seen by every node.
check_rf() {
    local node counts
    collect "${OUT_DIR}/describering.txt" describering ycsb
    for node in "${BD_NODES[@]}"; do
        counts=$(awk -v n="-- node${node} " 'index($0, "-- node") == 1 {on = (index($0, n) == 1); next} on' "${OUT_DIR}/describering.txt" \
            | grep -oE ', endpoints:\[[^]]*\]' | awk -F, '{print NF - 1}' | sort -u | tr '\n' ' ')
        [ "$counts" = "${RF} " ] || die "node${node}: the table's RF is '${counts% }', expected ${RF} (see ${OUT_DIR}/describering.txt)"
    done
    echo "  RF=${RF} on all nodes"
}

fresh_start() {
    local node
    stop_cluster
    echo "=== Wiping ${CASS_DIR}/data on all nodes, then starting ${BUILD} ==="
    for node in "${BD_NODES[@]}"; do
        remote $node "rm -rf ${CASS_DIR}/data/ && test ! -e ${CASS_DIR}/data" || die "could not wipe data on node${node}"
    done
    for node in "${BD_NODES[@]}"; do
        remote $node "cd ${CASS_DIR} && mkdir -p logs && bin/cassandra > /dev/null 2>&1"
        wait_un $node
    done
    wait_cluster_ready
    check_running_build
    echo "  Creating table via /mydata/${CREATE_TABLE_BIN}..."
    /mydata/${CREATE_TABLE_BIN} || die "create table failed"
    check_rf
}

# After a build finishes: save every system.log, then delete data/ and logs/.
# Call only after stop_cluster. If a log can't be saved, that node keeps logs/.
cleanup_build() {
    local node log dirs d unsaved=" "
    mkdir -p "${OUT_DIR}/logs"
    echo "=== Saving system.log, then deleting data/ and logs/ in ${CASS_DIR} on all nodes ==="
    for node in "${BD_NODES[@]}"; do
        log="${OUT_DIR}/logs/node${node}_system.log.gz"
        if ! remote $node "gzip -c ${CASS_DIR}/logs/system.log" > "$log"; then
            rm -f "$log"
            unsaved="${unsaved}${node} "
            echo "  WARNING: could not save system.log from node${node}; keeping its logs/" | tee -a "${OUT_DIR}/run.log"
        fi
    done
    for node in "${BD_NODES[@]}"; do
        dirs="${CASS_DIR}/data"
        [[ "$unsaved" == *" ${node} "* ]] || dirs="${dirs} ${CASS_DIR}/logs"
        for d in $dirs; do
            remote $node "rm -rf ${d}/ && test ! -e ${d}" || die "could not delete ${d} on node${node}"
        done
        echo "  node${node} cleaned: ${dirs}"
    done
}

# Before each "once" or "both" run: stop Cassandra, then delete data/ and logs/ of both
# builds on every node, so run1 and run2 start the same way.
clean_all() {
    local node d
    stop_cluster
    echo "=== Deleting data/ and logs/ of both builds on all nodes ==="
    for node in "${BD_NODES[@]}"; do
        for d in "$DIR_cassandra/data" "$DIR_cassandra/logs" "$DIR_least/data" "$DIR_least/logs"; do
            remote $node "rm -rf ${d}/ && test ! -e ${d}" || die "could not delete ${d} on node${node}"
        done
        echo "  node${node} clean"
    done
}

# Same order as the base script: one node at a time, page cache evicted.
restart_in_cgroup() {
    local cache_gb="${CACHE_SIZE//GB/}" node
    local mem_bytes=$((cache_gb * 1024 * 1024 * 1024))
    echo "=== Restarting in ${CACHE_SIZE} cgroup, page cache evicted ==="
    for node in "${BD_NODES[@]}"; do
        local all=("${BD_NODES[@]}")
        BD_NODES=($node); stop_cluster; BD_NODES=("${all[@]}")
        remote $node "cd ${CASS_DIR} && \
            mkdir -p logs && echo ${mem_bytes} | sudo tee ${CGROUP}/memory.max > /dev/null && \
            echo \$\$ | sudo tee ${CGROUP}/cgroup.procs > /dev/null && \
            vmtouch -e data/ > /dev/null 2>&1 && \
            bin/cassandra > /dev/null 2>&1"
        wait_un $node
    done
    wait_cluster_ready
}

# pending == 0 and the ycsb compaction count unchanged for 3 polls in a row
wait_for_compaction_settle() {
    local poll=30 needed=3 node stable prev pending hist
    # Not 0: EC encoding runs in the background and needs time to finish.
    if [ "$TEST_WAIT_SECS" -gt 0 ]; then
        echo "--- TEST MODE: skipping the compaction wait, waiting ${TEST_WAIT_SECS}s for EC encoding ---"
        sleep "$TEST_WAIT_SECS"
        return 0
    fi
    echo "--- Waiting for compaction to settle ---"
    for node in "${BD_NODES[@]}"; do
        stable=0; prev=-1
        while [ "$stable" -lt "$needed" ]; do
            pending=$(remote $node "${CASS_DIR}/bin/nodetool compactionstats 2>/dev/null | awk '/pending tasks/{print \$NF}'")
            hist=$(remote $node "${CASS_DIR}/bin/nodetool compactionhistory 2>/dev/null | awk '\$2==\"ycsb\"' | wc -l")
            if [ "${pending:-1}" = "0" ] && [ "$hist" = "$prev" ]; then stable=$((stable + 1)); else stable=0; fi
            prev="$hist"
            echo "  node${node}: pending=${pending:-?} ycsb_compactions=${hist} stable=${stable}/${needed}"
            [ "$stable" -lt "$needed" ] && sleep "$poll"
        done
    done
}

# Run a nodetool command on every node and save the output.
collect() {
    local outfile=$1 node; shift
    : > "$outfile"
    for node in "${BD_NODES[@]}"; do
        echo "-- node${node} ($(node_ip $node)) --" >> "$outfile"
        remote $node "${CASS_DIR}/bin/nodetool $*" >> "$outfile" 2>&1
    done
}

collect_compaction() {
    collect "$1" "compactionhistory | awk '\$2==\"ycsb\"{i+=\$5; o+=\$6; k++} END{printf \"bytes_in=%.0f,bytes_out=%.0f,count=%d\\n\", i, o, k}'"
}

snapshot_counters() {
    local tag=$1 node
    : > "${OUT_DIR}/memstat_${tag}.txt"
    : > "${OUT_DIR}/diskstats_${tag}.txt"
    for node in "${BD_NODES[@]}"; do
        echo "### node${node}" >> "${OUT_DIR}/memstat_${tag}.txt"
        remote $node "sudo cat ${CGROUP}/memory.stat | grep -E '^(file|pgfault|pgmajfault|workingset_refault_file) '" \
            >> "${OUT_DIR}/memstat_${tag}.txt"
        echo "node${node} $(remote $node "grep -w ${DATA_DEV} /proc/diskstats | head -1")" \
            >> "${OUT_DIR}/diskstats_${tag}.txt"
    done
}

save_configs() {
    local node c
    for node in "${BD_NODES[@]}"; do
        mkdir -p "${OUT_DIR}/config/node${node}"
        for c in $CONF_FILES ECConfig.yaml; do
            remote $node "cat ${CASS_DIR}/conf/${c} 2>/dev/null" > "${OUT_DIR}/config/node${node}/${c}"
        done
        remote $node "java -version 2>&1; ps -eo args | grep '[C]assandraDaemon'" \
            > "${OUT_DIR}/config/node${node}/java.txt"
    done
    cp commonworkload "${OUT_DIR}/config/"
}

# =============================================================================
# One complete run of one build
# =============================================================================
run_build() {
    BUILD=$1
    OUT_DIR=$2
    local dir_var="DIR_${BUILD}" sha_var="SHA_${BUILD}" bin_var="TABLE_BIN_${BUILD}" rf_var="RF_${BUILD}" node
    CASS_DIR="${!dir_var}"
    EXPECTED_SHA="${!sha_var}"
    CREATE_TABLE_BIN="${!bin_var}"
    RF="${!rf_var}"
    mkdir "$OUT_DIR" || die "result folder ${OUT_DIR} already exists"
    local LOG="${OUT_DIR}/run.log"
    echo "records=${RECORD_COUNT} field=${FIELD_LENGTH} ops=${MEASURE_OPS} read=${READ_PROP} update=${UPDATE_PROP} dist=${REQUEST_DIST} cache=${CACHE_SIZE} compression=${COMPRESSION} load_threads=${WTHREADS} run_threads=${THREADS} cl=QUORUM compaction=on" \
        > "${OUT_DIR}/settings.txt"
    echo "/mydata/${CREATE_TABLE_BIN}" > "${OUT_DIR}/table_program.txt"

    echo ""
    echo "################################################################"
    echo ">>> ${BUILD} | ${CASS_DIR} | ${EXPECTED_SHA:0:10}"
    echo ">>> $(cat "${OUT_DIR}/settings.txt")"
    echo ">>> table program: /mydata/${CREATE_TABLE_BIN}"
    echo "################################################################"

    # 1) Fresh cluster + load (load CL comes from commonworkload, as in the base script)
    fresh_start
    echo "--- Loading ${RECORD_COUNT} x ${FIELD_LENGTH}B ---"
    $YCSB_DIR load $DB -threads $WTHREADS \
        -p recordcount=${RECORD_COUNT} -p fieldlength=${FIELD_LENGTH} \
        -p cassandra.isEC=true \
        -p measurement.raw.output_file="${OUT_DIR}/Load.scr" \
        -P commonworkload -s >> "$LOG" 2>&1
    local loaded
    loaded=$(grep -c '^INSERT,' "${OUT_DIR}/Load.scr" 2>/dev/null)
    echo "--- Load done: ${loaded:-0} inserts ---"
    [ "${loaded:-0}" -ge $((RECORD_COUNT * 99 / 100)) ] || die "load incomplete, see ${LOG}"

    wait_for_compaction_settle
    echo "--- Draining ---"
    for node in "${BD_NODES[@]}"; do remote $node "${CASS_DIR}/bin/nodetool drain" & done
    wait

    # 2) 32GB cap + warmup
    restart_in_cgroup
    check_running_build
    save_configs

    local cache_gb="${CACHE_SIZE//GB/}" fit warmup
    fit=$(( (cache_gb - 8) * 1024 * 1024 * 1024 / (FIELD_LENGTH / 3) ))
    warmup=$(( fit < RECORD_COUNT ? fit : RECORD_COUNT ))
    [ "$warmup" -lt "$MIN_WARMUP_OPS" ] && warmup=$MIN_WARMUP_OPS
    echo "--- Warmup: ${warmup} reads ---"
    $YCSB_DIR run $DB -threads $THREADS \
        -p operationcount=$warmup \
        -p readproportion=1.0 -p updateproportion=0.0 -p insertproportion=0.0 \
        -p recordcount=${RECORD_COUNT} -p requestdistribution=${REQUEST_DIST} \
        -p cassandra.isEC=true \
        -p measurement.raw.output_file="${OUT_DIR}/Warmup.scr" \
        -p cassandra.writeconsistencylevel=QUORUM -p cassandra.readconsistencylevel=QUORUM \
        -P commonworkload -s >> "$LOG" 2>&1

    # 3) Measure 50/50, compaction ON
    wait_for_compaction_settle
    for node in "${BD_NODES[@]}"; do
        remote $node "${CASS_DIR}/bin/nodetool breakdown --reset" >> "$LOG" 2>&1 \
            || die "could not reset counters on node${node}"
        [ "$BUILD" = "least" ] || continue       # only LEAST has ecreadstats
        remote $node "${CASS_DIR}/bin/nodetool ecreadstats --reset" >> "$LOG" 2>&1 \
            || die "could not reset EC read counters on node${node}"
    done
    collect "${OUT_DIR}/tablestats_before.txt" tablestats ycsb.usertable
    collect_compaction "${OUT_DIR}/compaction_before.txt"
    snapshot_counters before

    echo "=== MEASURE (${BUILD}): 50/50 ${REQUEST_DIST} | ${MEASURE_OPS} ops | compaction ON ==="
    $YCSB_DIR run $DB -threads $THREADS \
        -p operationcount=$MEASURE_OPS \
        -p readproportion=${READ_PROP} -p updateproportion=${UPDATE_PROP} \
        -p insertproportion=0.0 -p scanproportion=0.0 \
        -p requestdistribution=${REQUEST_DIST} \
        -p recordcount=${RECORD_COUNT} -p fieldlength=${FIELD_LENGTH} \
        -p cassandra.isEC=true \
        -p measurement.raw.output_file="${OUT_DIR}/Measure.scr" \
        -p cassandra.writeconsistencylevel=QUORUM -p cassandra.readconsistencylevel=QUORUM \
        -P commonworkload -s > "${OUT_DIR}/measure.log" 2>&1
    echo "=== MEASURE done ==="
    snapshot_counters workload_end
    [ "$BUILD" = "least" ] && collect "${OUT_DIR}/ecreadstats.txt" ecreadstats

    echo "--- Flush + settle after 50/50 ---"
    for node in "${BD_NODES[@]}"; do remote $node "${CASS_DIR}/bin/nodetool flush" & done
    wait
    wait_for_compaction_settle
    snapshot_counters after_settle
    collect "${OUT_DIR}/breakdown.txt" "breakdown | grep -E 'keyspace|ycsb'"
    collect "${OUT_DIR}/tablestats_after.txt" tablestats ycsb.usertable
    collect_compaction "${OUT_DIR}/compaction_after.txt"

    # 4) Summary
    analyze summarize "$OUT_DIR" "$BUILD" "$MEASURE_OPS" "${BD_NODES[*]/#/node}" || die "summary failed"
    stop_cluster
    cleanup_build
    echo ">>> ${BUILD} done: ${OUT_DIR}/"
}

# =============================================================================
# Main
# =============================================================================
case "${1:-}" in
    --compare)
        [ $# -eq 3 ] || die "usage: $0 --compare CASSANDRA_DIR LEAST_DIR"
        analyze compare "$2" "$3"; exit $? ;;
    --test)
        RECORD_COUNT=10000; MEASURE_OPS=2000; MIN_WARMUP_OPS=2000; TEST_WAIT_SECS=15
        RESULT_PREFIX="${AB_RESULT_PREFIX:-result_TEST_compare_base}"
        echo ">>> TEST MODE: ${RECORD_COUNT} records, ${MEASURE_OPS} ops (results are not meaningful)" ;;
    "") ;;
    *) die "unknown option '$1'" ;;
esac

[ -x "$YCSB_DIR" ] && [ -f commonworkload ] || die "run this from the YCSB folder"
for t in "$TABLE_BIN_cassandra" "$TABLE_BIN_least"; do
    [ -x "/mydata/${t}" ] || die "/mydata/${t} missing"
done

echo "once = cassandra then least, 1 run.  both = 2 runs with the order swapped."
read -r -p "Which build? (cassandra/least/once/both): " CHOICE
case "$CHOICE" in
    cassandra|least) BUILDS=("$CHOICE"); ORDERS=() ;;
    once)           BUILDS=(cassandra least); ORDERS=("cassandra least") ;;
    both)           BUILDS=(cassandra least); ORDERS=("cassandra least" "least cassandra") ;;
    *) die "choose cassandra, least, once or both" ;;
esac
RUNS=${#ORDERS[@]}         # 0 = only one build was chosen
read -r -p "Write (load) threads: " WTHREADS
read -r -p "Run threads (measure): " THREADS
[[ "$WTHREADS" =~ ^[1-9][0-9]*$ && "$THREADS" =~ ^[1-9][0-9]*$ ]] || die "thread counts must be positive numbers"
if [[ " ${BUILDS[*]} " == *" cassandra "* ]]; then
    read -r -p "Cassandra table: normal or spec (speculative_retry = 'ALWAYS')? (normal/spec): " TBL
    case "$TBL" in
        normal) ;;
        spec)   TABLE_BIN_cassandra="${TABLE_BIN_cassandra}_spec" ;;
        *) die "choose normal or spec" ;;
    esac
    [ -x "/mydata/${TABLE_BIN_cassandra}" ] || die "/mydata/${TABLE_BIN_cassandra} missing"
fi

preflight

echo ""
echo "This STOPS all Cassandra processes on ${BD_NODES[*]/#/node} and DELETES:"
if [ "$RUNS" -gt 0 ]; then WHEN="before each run and after each build"; LOGS_WHEN="$WHEN"
else WHEN="before and after its run"; LOGS_WHEN="after its run"; fi
for b in "${BUILDS[@]}"; do v="DIR_${b}"; echo "  ${!v}/data (${WHEN})"; echo "  ${!v}/logs (${LOGS_WHEN})"; done
[ "$CHOICE" = "once" ] && echo "One run: cassandra then least.  Results are kept."
[ "$CHOICE" = "both" ] && echo "Run 1: cassandra then least.  Run 2: least then cassandra.  Results are kept."
[[ " ${BUILDS[*]} " == *" cassandra "* ]] && echo "Cassandra table program: /mydata/${TABLE_BIN_cassandra}"
read -r -p "Continue? (yes/no): " ok
[ "$ok" = "yes" ] || { echo "Aborted. Nothing was changed."; exit 1; }

RUN_TS=$(date +%Y%m%d_%H%M%S)
if [ "$RUNS" -eq 0 ]; then
    run_build "$CHOICE" "${RESULT_PREFIX}_${CHOICE}_${RUN_TS}"
    exit 0
fi

BASE="${RESULT_PREFIX}_${RUN_TS}"
mkdir "$BASE" || die "result folder ${BASE} already exists"
for ((r = 1; r <= RUNS; r++)); do
    RUN_DIR="${BASE}/run${r}"
    mkdir "$RUN_DIR" || die "could not create ${RUN_DIR}"
    echo "${ORDERS[r-1]}" > "${RUN_DIR}/order.txt"
    echo ""
    echo ">>> RUN ${r} of ${RUNS}, order: ${ORDERS[r-1]}"
    clean_all
    for b in ${ORDERS[r-1]}; do run_build "$b" "${RUN_DIR}/${b}"; done
    # A failed table must not cancel the next run. It can be made again with --compare.
    analyze compare "${RUN_DIR}/cassandra" "${RUN_DIR}/least" "${RUN_DIR}/comparison.txt" \
        || echo "WARNING: could not compare run ${r}; its results are still in ${RUN_DIR}/"
done
if [ "$RUNS" -eq 1 ]; then
    echo ">>> Run done: ${BASE}/run1/"
    exit 0
fi
analyze combine "$BASE" || die "could not combine the runs; the results are still in ${BASE}/"
echo ">>> Both runs done: ${BASE}/"
