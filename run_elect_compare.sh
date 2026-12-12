#!/bin/bash
# =============================================================================
# run_elect_compare.sh
#
# ELECT vs Cassandra vs LEAST, 10 KB values, 7M records, 32 GB memory limit, ONE round.
# All three use ELECT's table setup (leveled compaction, 4 MB SSTables, fanout 10,
# compression off; caching off, read_repair NONE) and LEAST's values for the settings
# they share (elect_setup/configure_elect.sh). ELECT keeps its parity on the data
# nodes (enable_migration: false). ELECT's size-dependent settings (max_level_count,
# initial_delay, concurrent_ec, max_send_sstables) are written into its elect.yaml
# before every ELECT run, computed with the formulas of ELECT's experiment scripts
# (scripts/common.sh, settings.sh) for this data and the README's table settings.
#
# Order: elect, cassandra, least. Each run:
#   1. stop all Cassandra/ELECT processes, delete this build's data/ and logs/
#      (ELECT: also restart and empty its cold tier)
#   2. start the build, create the tables, check the running build and the RF
#   3. load (CL=ALL); failed inserts are retried
#   DEFAULT (NO_WAIT=yes, LIMIT_FROM_START=yes), as a running deployment:
#   4. every system starts inside the 32 GB limit with an empty page cache (step 2) and
#      is never restarted. ELECT codes from the start (initial_delay 0; its tasks run every
#      minute and code last-level SSTables at least task_delay = 1 min old), as LEAST
#      encodes on write. No wait after the load: storage is saved right after it, and
#      storage_timeline.txt records disk use (and ELECT's parity files) every minute
#      from the start of the load to the end of the run
#   5. (nothing: no flush, no wait, no restart)
#   OLD METHOD (NO_WAIT=no, LIMIT_FROM_START=no): load with no memory limit, wait until
#      LEAST's encoding / ELECT's coding (initial_delay from ELECT's formula) and
#      compaction are done, drain, restart with the 32 GB limit (ELECT: coldStartup
#      backup before and reload after the restart)
#   6. read-only warmup, fixed size as in the paper's scripts:
#      (32 GB - heap) / bytes per copy, at most the record count, at least 1M
#   7. B -> D (latest) -> A -> F (RMW) -> C -> E (scan), one after another with
#      no reload, restart or wait in between. E runs last because ELECT's scans
#      rebuild coded data back into full copies (online recovery). E stops after
#      E_MAX_SECS (YCSB maxexecutiontime) and reports the scans it finished.
#      ELECT only: after E, E_ONE = E again with reads at CL ONE (ELECT's own
#      setting), reported separately; it runs on the data E left behind
#   8. scan check: YCSB-style scans compared with scans bounded to one token range
#   9. save results and logs, stop, delete this build's data/ and logs/
#
# Run from the YCSB folder, inside tmux:
#   bash run_elect_compare.sh                     real run
#   bash run_elect_compare.sh --test              tiny run of every step
#   bash run_elect_compare.sh --resume DIR        continue after a stop (add --test for a test folder)
#   bash run_elect_compare.sh --summarize DIR     make the tables again
#   bash run_elect_compare.sh --status [DIR]      progress of the latest (or given) run;
#                                                 only reads files, safe at any time
#
# Failed operations (for example, scan timeouts) do NOT stop the script. They are
# counted, shown as warnings and listed in summary.txt. It does stop if every
# operation of one type fails, a node goes down between steps, or too many inserts
# are missing. If the script stops, it keeps that run's data and logs.
# A node whose Cassandra/ELECT process dies DURING the warmup or a workload (checked
# every WATCH_SECS), or YCSB making no progress for STALL_SECS (for example a JVM that
# ran out of heap but has not exited), ends that system's run: YCSB is stopped, the reason goes to
# <system>/FAILED and summary.txt, the logs are saved, the workloads it finished are
# kept, and the next system runs.
# --resume skips finished (and FAILED) runs and starts the stopped one again from a new load.
#
# Heap: HEAP_GB for all three systems (MAX_HEAP_SIZE at start, -Xmx checked). 12 GB is
# the heap of ELECT's own setup script (scripts/setupOnEachNode.sh: -Xmx12g); with
# cassandra-env.sh's automatic 8 GB, ELECT's nodes ran out of heap in workload A
# (run 20261210_080423). Every node is limited to CACHE_GB in total (heap included).
# Result folders are never deleted.
# =============================================================================

# -- Systems ------------------------------------------------------------------
SYSTEMS=(elect cassandra least)     # in this order

DIR_elect=/mydata/elect/src/elect   # ELECT, github.com/adslabcuhk/elect
SHA_elect=397cd0295bc8309e4ca1be0ea590859773666009
TABLE_BIN_elect=create_table_elect_compr_off
RF_elect=3
TABLE_elect=usertable0              # ELECT's own table name (it adds usertable1/2)
START_elect=bin/elect
YAML_elect=elect.yaml

DIR_cassandra=/mydata/baseBranch
SHA_cassandra=7163009bdbd8b5a921443f32fa01ed0a26a05379   # b180d84a13 + per-read INFO log line commented out
TABLE_BIN_cassandra=create_table_rep_lcs4_compr_off
RF_cassandra=3
TABLE_cassandra=usertable
START_cassandra=bin/cassandra
YAML_cassandra=cassandra.yaml

DIR_least=/mydata/mycassandra       # branch mycassandra
SHA_least=dba94a77c1e2a1e395dbc0c0d4118b67a4ef4813
TABLE_BIN_least=create_table_ec_lcs4_compr_off
RF_least=5
TABLE_least=usertable
START_least=bin/cassandra
YAML_least=cassandra.yaml

# ELECT's cold tier. With enable_migration: false nothing is stored there, but ELECT
# connects to it, so it runs (emptied) during every ELECT run.
COLD_TIER_IP=10.10.1.7
COLD_TIER_PORT=8000
COLD_TIER_DIR=/mydata/elect/src/coldTier

# ELECT's size-dependent settings, with the formulas of its experiment scripts
# (scripts/common.sh treeSizeEstimation and initialDelayEstimation, settings.sh
# concurrentEC), for the table settings used here (ELECT's README: 4 MB SSTables,
# fanout 10). ELECT's yaml defaults (max_level_count: 2) are not sized for the data.
ELECT_SSTABLE_MB=4
ELECT_FANOUT=10
ELECT_KEY_LENGTH=24                 # commonworkload keylength
ELECT_COLDSTARTUP_WAIT=10           # s after coldStartup backup (copyDB.sh), 5 after reload
# initial_delay is in MINUTES: ELECT starts its coding tasks that long after it starts
# (CassandraDaemon: scheduleWithFixedDelay(..., initial_delay, 1, TimeUnit.MINUTES)).
# The coding check waits for it, plus this margin, and then for the first parity files.
ELECT_CODING_START_MARGIN_MIN=10
ELECT_CODING_FIRST_PARITY_HOURS=2   # stop if no parity files appear this long after the delay
# initial_delay also delays ELECT's parity-update task (CassandraDaemon L468), the only
# thing that empties the in-heap queues of whole old/new SSTable copies that compactions
# of coded SSTables create. With 317 min after the 32 GB restart, updates filled the heap
# (OOM in workload A at 8 and 12 GB). So before that restart initial_delay is set to
# this (ELECT's tasks then run every minute during the workloads, as in a long-running
# ELECT). It must be longer than a node's restart + coldStartup reload (checked).
ELECT_RUN_INITIAL_DELAY_MIN=10

# -- Workload -----------------------------------------------------------------
SIZES=(10000)                       # value size in bytes (one size)
DB_BYTES=0                          # not used: FIXED_RECORDS is always set
FIXED_RECORDS=7000000               # 7M x 10 KB = 70 GB of values per full copy
MEASURE_OPS=10000000                # B, D, A, F and C (as in the paper)
SCAN_OPS=1000000                    # E (as in the paper)
MAX_SCAN_LENGTH=50
RUN_THREADS=8                       # warmup, B, D, A, F and C
SCAN_THREADS=2                      # E only: each scan reads many rows, so use fewer threads
DEFAULT_LOAD_THREADS=32
WORKLOADS=(B D A F C E)             # E last (see above)
# E stops after this long and reports the scans it finished (all systems; YCSB's
# maxexecutiontime). ELECT's QUORUM scans rebuild whole coded SSTables, which could
# take days; Cassandra and LEAST are expected to finish all scans well before this.
E_MAX_SECS=21600                    # 6 h
ELECT_EXTRA_E_ONE=yes               # ELECT only: E again at CL ONE after E (E_ONE)
E_ONE_MAX_SECS=7200                 # 2 h: E_ONE is a side measurement; its throughput is clear by then
SCAN_CHECK_SAMPLES=50               # step 8
SCAN_CHECK_TIMEOUT=120              # s per cqlsh query (ELECT's QUORUM scans can wait on recovery)

# -- Warmup (as in the paper's scripts) ----------------------------------------
# reads = (CACHE_GB - HEAP_GB) GiB / bytes per copy, at most the record count, at least
# WARMUP_MIN. Bytes per copy: the value size; for LEAST a third of it (3+2 coding).
# ELECT counts as a full copy, as in old/run_breakdown_cachemiss_elect.sh.
HEAP_GB=12                          # all three systems (see "Heap" at the top)
LIMIT_FROM_START=yes                # every system starts inside the memory limit before the load, with an
                                    # empty page cache, and is never restarted; the warmup starts from
                                    # whatever the load left in the page cache
NO_WAIT=yes                         # no wait for encoding/coding/compaction after the load; ELECT codes
                                    # from the start (initial_delay ELECT_NOWAIT_INITIAL_DELAY_MIN)
ELECT_NOWAIT_INITIAL_DELAY_MIN=0    # minutes; LEAST encodes on write, so ELECT starts at once too
STORAGE_TIMELINE_SECS=60            # disk use (and ELECT's parity files) on every node, whole run
WARMUP_MIN=1000000

# -- Watching the nodes during workloads --------------------------------------
WATCH_SECS=60                       # check that every node's process still runs
STALL_SECS=1200                     # and that YCSB's operation count grew in this time
STALL_SECS_E=3600                   # E and E_ONE: ELECT's scans can wait long on recovery
HEAP_SAMPLE_SECS=300                # heap use of every node, saved in <workload>.heap

# -- Checks and pauses --------------------------------------------------------
MAX_MISSING_INSERTS=0.1             # % of records that may be missing after the load
MIN_ENCODED=99                      # % of 5 encodings per record needed after the load
PAUSE_AFTER_FIRST_LOAD=no
PAUSE_AFTER_FIRST_SIZE=no


# -- Cluster --------------------------------------------------------------------
YCSB=bin/ycsb.sh
DB=cassandra-cql
CACHE_GB=32
NODES=(1 2 3 4 5)                   # node1-node5; node0 (10.10.1.1) is the client
SSH_USER=rzp5412
CGROUP=/sys/fs/cgroup/mylimitedgroup
DATA_DEV=dm-0                       # /mydata LV
BIN_DIR=/mydata                     # create_table_* programs on node0
DATA_MOUNT=/mydata                  # checked for free space
SETTLE_SECS=60                      # extra wait after every node sees all nodes UN
POLL_SECS=30                        # between encoding and compaction checks
CONF_FILES="cassandra-env.sh jvm-server.options jvm11-server.options jvm17-server.options"   # + each build's YAML
RESULT_PREFIX=result_elect_compare
CQLSH=/mydata/cassandra/bin/cqlsh   # on node0; ELECT's own cqlsh lacks the Python driver
# After the load, compaction runs unthrottled until it is done (same for all systems),
# then goes back to COMPACTION_MBPS (the configured 64 MiB/s) before the warmup.
COMPACTION_MBPS=64
MAX_SETTLE_HOURS=24                 # stop if compaction/coding is not done by then
ELECT_CODING_STABLE_POLLS=20        # about 10 min without change; coding runs in bursts
IDLE_POLLS=40                       # rounds (about 30 min): compaction counts as done when idle this long
# CPU power settings on node0-node5, checked before every run (both systems use the same):
#   default = schedutil governor, C1E and C6 enabled (the machines' normal settings)
#   fixed   = performance governor, C1E and C6 disabled (cpu_fixed.sh on)
CPU_MODE=default
CPU_HOSTS=(0 1 2 3 4 5)             # node0 (client) and node1-node5
CPU_SAMPLE_SECS=30                  # CPU clock samples (cpu_mhz.txt)
TEST_MODE=no
TEST_WAIT_SECS=15                   # --test: replaces the compaction wait

# =============================================================================
# Results
# =============================================================================
analyze() {
    python3 - "$@" << 'PYEOF'
import csv, glob, json, os, re, sys
from array import array

ORDER = ["B", "D", "A", "F", "C", "E"]
EXTRA = {"elect": ["E_ONE"]}           # ELECT only, when ELECT_EXTRA_E_ONE=yes
NAMES = {"B": "95% read, 5% update", "D": "95% read latest, 5% insert",
         "E": "95% scan, 5% insert", "A": "50% read, 50% update",
         "F": "50% read, 50% read-modify-write", "C": "100% read",
         "E_ONE": "ELECT only: E again with reads at CL ONE, after E"}


def snap(path):
    d = {}
    for line in open(path):
        p = line.split()
        if p and re.fullmatch(r"node\d+", p[0]):
            d[p[0]] = {k: int(v) for k, v in (x.split("=", 1) for x in p[1:]) if v.lstrip("-").isdigit()}
    return d


def delta(a, b, key):
    if not a or set(a) != set(b) or any(key not in x[n] for x in (a, b) for n in a):
        return None
    return sum(b[n][key] - a[n][key] for n in a)


def timers(path):
    """{timer: (average, count)} for the ycsb keyspace, all nodes together"""
    t = {}
    for line in open(path):
        m = re.match(r"ycsb,(\w+),avg=([\d.]+),.*count=(\d+)", line)
        if m:
            s = t.setdefault(m[1], [0.0, 0])
            s[0] += float(m[2]) * int(m[3])
            s[1] += int(m[3])
    return {k: (v[0] / v[1], v[1]) for k, v in t.items() if v[1]}


def counters(path):
    d = {}
    for k, v in re.findall(r"(?<![\w])([a-z_]+)=(\d+)", open(path).read()):
        d[k] = d.get(k, 0) + int(v)
    return d


def compaction_out(path):
    return sum(int(x) for x in re.findall(r"bytes_out=(\d+)", open(path).read()))


def live_bytes(path):
    v = [int(x) for x in re.findall(r"Space used \(live\): (\d+)", open(path).read())]
    return v


def disk_per_op(before, after, ops):
    d = delta(snap(before), snap(after), "disk_read_sectors")
    if d is None:
        sys.exit("disk counters missing for some nodes")
    print(f"{d * 512 / int(ops):.1f}")


def workload(outdir, system, name, ops, nodes):
    ops, nodes = int(ops), int(nodes)
    f = lambda x: os.path.join(outdir, f"{name}.{x}")
    m, errors, warnings, lat = {}, [], [], {}
    for line in open(f("scr")):
        p = line.split(",")
        if len(p) >= 3 and p[2].strip().isdigit():
            lat.setdefault(p[0].strip(), array("q")).append(int(p[2]))
    lat.pop("CLEANUP", None)
    n = {op: len(v) for op, v in lat.items()}
    count = lambda *k: sum(n.get(x, 0) for x in k)
    allowed = {"B": ("READ", "INSERT", "UPDATE"), "A": ("READ", "INSERT", "UPDATE"),
               "D": ("READ", "INSERT"), "E": ("SCAN", "INSERT"), "E_ONE": ("SCAN", "INSERT"), "C": ("READ",),
               "F": ("READ", "UPDATE", "READ-MODIFY-WRITE")}[name]
    # Failed operations are reported, but do not stop the script.
    requests = [op for op in allowed if op != "READ-MODIFY-WRITE"]
    total = lambda *k: sum(n.get(x, 0) + n.get(x + "-FAILED", 0) for x in k)
    for op in n:
        if op not in allowed and op not in [x + "-FAILED" for x in requests]:
            warnings.append(f"unexpected operation {op}: {n[op]}")
    failed = {op: n[op + "-FAILED"] for op in requests if n.get(op + "-FAILED", 0)}
    for op, k in failed.items():
        warnings.append(f"{k:,} of {total(op):,} {op} operations failed ({100.0 * k / total(op):.2f}%)")
    for op in requests:
        if total(op) and not count(op):
            errors.append(f"every {op} operation failed ({total(op):,})")
    if not total(*requests):
        errors.append("no operations were recorded")
    if name == "F":
        if total("READ") != ops or total("UPDATE") != count("READ-MODIFY-WRITE"):
            warnings.append(f"F did not finish all its operations: {n}")
    elif total(*requests) != ops:
        warnings.append(f"{total(*requests):,} operations finished, expected {ops:,}")

    log = open(f("log")).read()
    t = re.findall(r"\[OVERALL\], Throughput\(ops/sec\), ([0-9.Ee+]+)", log)
    if t:
        m["Throughput ops/s"] = float(t[-1])
    else:
        errors.append("no throughput line in the YCSB log")
    all_requests, all_failed = total(*requests), sum(failed.values())
    if t and name != "F" and all_requests:      # YCSB's throughput also counts failed operations
        m["Successful ops/s"] = m["Throughput ops/s"] * (all_requests - all_failed) / all_requests
    m["Failed requests"] = all_failed
    m["Failed requests %"] = 100.0 * all_failed / all_requests if all_requests else 0.0
    for op in allowed:
        if op in lat:
            v = sorted(lat[op])
            q = lambda x: v[min(len(v) - 1, int(len(v) * x))] / 1000.0
            m[f"{op} count"] = len(v)
            m[f"{op} mean ms"] = sum(v) / len(v) / 1000.0
            for x in (50, 95, 99):
                m[f"{op} p{x} ms"] = q(x / 100)

    a, b = snap(f("before")), snap(f("after"))
    if len(a) != nodes or len(b) != nodes:
        errors.append("resource counters are missing for some nodes")
    for key, label, scale in (("disk_read_sectors", "Disk read GiB", 512 / 2**30),
                              ("disk_write_sectors", "Disk written GiB", 512 / 2**30),
                              ("net_rx", "Network received GiB", 1 / 2**30),
                              ("net_tx", "Network sent GiB", 1 / 2**30),
                              ("workingset_refault_file", "File refaults", 1),
                              ("pgmajfault", "Major page faults", 1)):
        d = delta(a, b, key)
        if d is None:
            warnings.append(f"{key} missing for some nodes")
        else:
            m[label] = d * scale
    busy, total = delta(a, b, "cpu_busy"), delta(a, b, "cpu_total")
    if busy is None or not total:
        warnings.append("CPU counters missing for some nodes")
    else:
        m["Server CPU %"] = 100.0 * busy / total
    m["Compaction written GB"] = (compaction_out(f("compaction_after")) - compaction_out(f("compaction_before"))) / 1e9

    tm = timers(f("breakdown")) if system != "elect" else {}    # ELECT has no breakdown timers
    if not tm and system != "elect":
        errors.append("no ycsb timers in the breakdown output")
    for k in ("CoordinatorReadTotal", "CoordinatorWriteTotal", "ReadCommandReplica", "WriteCommandReplica",
              "SStableRead", "MemtableRead"):
        if k in tm:
            m[f"{k} us"] = tm[k][0]
    writes = count("INSERT", "UPDATE")
    m["Writes"] = writes
    if system == "least":
        m["Encodings recorded"] = tm.get("encoding", (0, 0))[1]
        s = counters(f("ecreadstats"))
        for k, label in (("whole_value", "LEAST full-value reads"), ("simple_combine", "LEAST direct reads"),
                         ("decode", "LEAST decoded reads"), ("retries", "LEAST read retries"),
                         ("cannot_reconstruct_latest", "LEAST could not rebuild (before retry)"),
                         ("read_repair_replicas", "LEAST replicas repaired")):
            if k in s:
                m[label] = s[k]
        if "whole_value" not in s:
            errors.append("no ecreadstats output")
        if s.get("fingerprint_mismatch", 0):    # wrong data, not just a failed operation
            errors.append(f"fingerprint_mismatch={s['fingerprint_mismatch']}")
        for k in ("retries", "cannot_reconstruct_latest", "retries_exhausted", "read_repair_timeouts"):
            if s.get(k, 0):
                warnings.append(f"{k}={s[k]}")
    json.dump({"workload": name, "system": system, "metrics": m, "errors": errors, "warnings": warnings},
              open(f("json"), "w"), indent=1)
    print(f"  {name}: {m.get('Throughput ops/s', 0):,.0f} ops/s  {n}")
    for x in warnings:
        print(f"  WARNING ({name}): {x}")
    for x in errors:
        print(f"  PROBLEM ({name}): {x}")
    sys.exit(2 if errors else 0)


def disk_bytes(path):
    """bytes per node from 'NODE BYTES' lines (du -sb of the data and parity folders)"""
    return [int(x) for x in re.findall(r"^bytes=(\d+)$", open(path).read(), flags=re.M)]


def finish(outdir, system, nodes):
    nodes = int(nodes)
    names = ORDER + [w for w in EXTRA.get(system, []) if os.path.exists(os.path.join(outdir, f"{w}.json"))]
    res = {w: json.load(open(os.path.join(outdir, f"{w}.json"))) for w in names}
    out = {"system": system, "warnings": [], "metrics": {}}
    tags = [("after_load", "after load"), ("before_E", "before E"), ("after_E", "after E")]
    if "E_ONE" in res:
        tags.append(("end", "after E_ONE"))
    for tag, label in tags:
        v = live_bytes(os.path.join(outdir, f"tablestats_{tag}.txt"))
        if not v:
            sys.exit(f"storage numbers missing in tablestats_{tag}.txt")
        d = disk_bytes(os.path.join(outdir, f"disk_{tag}.txt"))
        if len(d) != nodes:
            sys.exit(f"disk numbers missing in disk_{tag}.txt")
        out["metrics"][f"Disk used total {label} GB"] = sum(d) / 1e9
        out["metrics"][f"Disk used per node {label} GB"] = sum(d) / nodes / 1e9
        out["metrics"][f"Live SSTables total {label} GB"] = sum(v) / 1e9
    out["metrics"]["Failed requests, all workloads"] = sum(r["metrics"]["Failed requests"] for r in res.values())
    load = open(os.path.join(outdir, "load.log")).read()
    out["metrics"]["Load inserts/s"] = float(re.findall(r"\[OVERALL\], Throughput\(ops/sec\), ([0-9.Ee+]+)", load)[-1])
    sc = open(os.path.join(outdir, "scan_check.txt")).read()
    m = re.search(r"^correct=(\d+) wrong=(\d+) no_result=(\d+)$", sc, flags=re.M)
    if not m:
        sys.exit("scan_check.txt has no result line")
    out["metrics"]["Scan check: correct"] = int(m[1])
    out["metrics"]["Scan check: WRONG rows"] = int(m[2])
    out["metrics"]["Scan check: no result"] = int(m[3])
    if int(m[2]):
        out["warnings"].append(f"{m[2]} of {sum(map(int, m.groups()))} YCSB-style scans returned wrong rows (see scan_check.txt)")
    if system == "least":
        writes = sum(r["metrics"]["Writes"] for r in res.values())
        enc = sum(r["metrics"]["Encodings recorded"] for r in res.values())
        pct = 100.0 * enc / (5 * writes) if writes else 0.0
        out["metrics"]["Encodings recorded, % of 5 per write"] = pct
        if pct < 99:
            out["warnings"].append(f"only {pct:.2f}% of 5 encodings per write were recorded over all six workloads")
    if system == "elect":
        p = counters(os.path.join(outdir, "elect_paths.txt"))
        for k, label in (("online_recovery", "ELECT online recoveries (whole run)"),
                         ("cold_download", "ELECT cold-tier downloads (whole run)"),
                         ("digest_mismatch", "ELECT digest mismatches (whole run)")):
            out["metrics"][label] = p.get(k, 0)
    json.dump(out, open(os.path.join(outdir, "run.json"), "w"), indent=1)
    for k, v in out["metrics"].items():
        print(f"  {k}: {v:,.2f}")
    for x in out["warnings"]:
        print(f"  WARNING: {x}")


def table(base):
    systems = ("elect", "cassandra", "least")
    data, notes, rows = {}, [], []
    for s in systems:
        d = os.path.join(base, s)
        failed = os.path.join(d, "FAILED")
        if os.path.exists(failed):
            notes.append(f"FAILED ({s}): {open(failed).read().strip()}. Only the workloads it finished before are shown.")
        elif not os.path.exists(os.path.join(d, "DONE")):
            notes.append(f"NOT FINISHED: {s}")
            continue
        if os.path.exists(os.path.join(d, "run.json")):
            r = json.load(open(os.path.join(d, "run.json")))
            data[s, "run"] = r["metrics"]
            notes += [f"WARNING ({s}): {x}" for x in r["warnings"]]
        for w in ORDER + EXTRA.get(s, []):
            if not os.path.exists(os.path.join(d, f"{w}.json")):
                continue
            j = json.load(open(os.path.join(d, f"{w}.json")))
            data[s, w] = j["metrics"]
            notes += [f"WARNING ({s} {w}): {x}" for x in j["warnings"]]
    fmt = lambda x: "-" if x is None else f"{x:,.3f}" if isinstance(x, float) else f"{x:,}"
    ch = lambda a, b: f"{(b - a) / a * 100:+.1f}%" if a and b is not None else "-"
    lines = ["=== 10 KB, 7M records: ELECT vs Cassandra vs LEAST ===",
             "(L vs C = LEAST relative to Cassandra, L vs E = LEAST relative to ELECT)"]
    for part in ORDER + ["E_ONE", "run"]:
        cols = [data.get((s, part)) or {} for s in systems]
        if not any(cols):
            continue
        lines += ["", "#### " + ("Load and storage" if part == "run" else f"Workload {part}: {NAMES[part]}")]
        lines.append(f"{'':42s}{'elect':>14s}{'cassandra':>14s}{'least':>14s}{'L vs C':>9s}{'L vs E':>9s}")
        keys = []
        for c in cols:
            keys += [k for k in c if k not in keys]
        for k in keys:
            e, c, l = (x.get(k) for x in cols)
            lines.append(f"  {k:40s}{fmt(e):>14s}{fmt(c):>14s}{fmt(l):>14s}{ch(c, l):>9s}{ch(e, l):>9s}")
            for s, v in zip(systems, (e, c, l)):
                if v is not None:
                    rows.append((s, part, k, v))
    lines += ["", "Throughput: higher is better. Latency: lower is better.",
              "One round: small differences may just be normal variation.",
              "Throughput includes failed operations; successful ops/s does not (not shown for F).",
              "Failed operations are left out of their own latency numbers, so check the failures too.",
              "E uses its own thread count (scan_threads in settings.txt) and runs last.",
              "E stops after e_max_secs (settings.txt): if fewer scans than expected finished, see the warnings.",
              "E_ONE (ELECT only): E again with reads at CL ONE, ELECT's own setting, run after E on the data E left",
              "  and stopped after e_one_max_secs (settings.txt).",
              "F does 2 requests for each RMW, so do not compare its throughput with the other workloads.",
              "Workloads run one after another on the same data, so compare systems within a workload.",
              "Load uses CL=ALL: 3 acknowledgments for Cassandra and ELECT, 5 for LEAST. It is not a fair insert test.",
              "ELECT has no server-side timers (nodetool breakdown is a LEAST/Cassandra patch).",
              "Heap: heap_gb (settings.txt) for all three, the heap of ELECT's own setup script; with the automatic",
              "  8 GB ELECT ran out of heap in workload A. The 32 GB limit per node includes the heap.",
              "<workload>.heap in each system folder: heap use of every node during the workload.",
              "no_wait=yes (settings.txt): all systems start inside the 32 GB limit, load and run the workloads with no",
              "  wait and no restart. ELECT codes from the start (initial_delay 0) while LEAST encodes on write, so ELECT",
              "  may still be coding during the workloads: see storage_timeline.txt (disk use and parity files per minute).",
              "Scan check: YCSB-style scans whose rows differ from the same scan bounded to one token range.",
              "If a system's scan check shows WRONG rows, its E numbers measure wrong answers."]
    text = "\n".join(lines + notes) + "\n"
    open(os.path.join(base, "summary.txt"), "w").write(text)
    with open(os.path.join(base, "summary.csv"), "w", newline="") as fh:
        wr = csv.writer(fh)
        wr.writerow(("system", "workload", "metric", "value"))
        wr.writerows(rows)
    print(text)


{"workload": workload, "finish": finish, "table": table, "disk_per_op": disk_per_op}[sys.argv[1]](*sys.argv[2:])
PYEOF
}

# =============================================================================
# Helpers
# =============================================================================
BASE=""
die() {
    echo ""
    echo "ERROR: $*"
    if [ -n "$BASE" ] && [ -f "$BASE/settings.txt" ]; then
        echo "$(date '+%F %T') ERROR: $*" >> "$BASE/progress.log"
        local t=""; [ "$TEST_MODE" = "yes" ] && t=" --test"
        echo "Nothing more was deleted. To continue later: bash $(basename "$0")${t} --resume ${BASE}"
    fi
    exit 1
}
say() { echo "$(date '+%F %T') $*"; [ -z "$BASE" ] || echo "$(date '+%F %T') $*" >> "$BASE/progress.log"; }
phase() {
    echo "$(date +%s) $1" >> "$OUT/timings.txt"; say "[${SIZE} B ${SYSTEM}] $1"
    [ -z "$BASE" ] || echo "${SIZE}B_${SYSTEM} ${1// /_}" > "$BASE/.cpu_label"
}

# -- CPU power settings ----------------------------------------------------------
# Prints "gov=[16 schedutil] c1e_c6_off=0/32 mhz=1200": the governors in use, how many
# of the C1E/C6 idle states are disabled (of all C1E/C6 states), and the average clock.
CPU_STATE=$(cat << 'EOF'
c=/sys/devices/system/cpu
g=$(cat $c/cpu[0-9]*/cpufreq/scaling_governor | sort | uniq -c | xargs)
off=0; all=0
for s in $c/cpu[0-9]*/cpuidle/state*; do
    case $(cat $s/name) in C1E|C6) all=$((all + 1)); [ "$(cat $s/disable)" = 1 ] && off=$((off + 1)) ;; esac
done
m=$(awk '/MHz/{s+=$4; n++} END{printf "%.0f", s/n}' /proc/cpuinfo)
echo "gov=[$g] c1e_c6_off=$off/$all mhz=$m"
EOF
)
cpu_state() { timeout 20 ssh -n "${SSH_USER}@$(node_ip "$1")" "$CPU_STATE" 2> /dev/null; }
cpu_ok() {          # state line -> true if it matches CPU_MODE
    local re='^gov=\[[0-9]+ ([a-z]+)\] c1e_c6_off=([0-9]+)/([0-9]+) mhz=[0-9]+$'
    [[ "$1" =~ $re ]] && [ "${BASH_REMATCH[3]}" -gt 0 ] || return 1
    case $CPU_MODE in
        default) [ "${BASH_REMATCH[1]}" = schedutil ] && [ "${BASH_REMATCH[2]}" = 0 ] ;;
        fixed)   [ "${BASH_REMATCH[1]}" = performance ] && [ "${BASH_REMATCH[2]}" = "${BASH_REMATCH[3]}" ] ;;
        *) return 1 ;;
    esac
}
cpu_check() {       # one line per machine; returns 1 if any machine is not at CPU_MODE
    local n s bad=0
    for n in "${CPU_HOSTS[@]}"; do
        s=$(cpu_state "$n")
        if cpu_ok "$s"; then echo "  node${n} OK ${s}"; else echo "  node${n} PROBLEM (want ${CPU_MODE}): ${s:-no answer}"; bad=1; fi
    done
    return $bad
}
cpu_check_logged() { # label: check, append to BASE/cpu.txt, stop if wrong
    local out rc
    out=$(cpu_check); rc=$?
    printf '== %s %s (want %s)\n%s\n' "$1" "$(date '+%F %T')" "$CPU_MODE" "$out" >> "$BASE/cpu.txt"
    [ "$rc" = 0 ] && return 0
    echo "$out"
    die "the CPU settings are not '${CPU_MODE}' on every machine ($1). Nothing was stopped or deleted for this run. See ${BASE}/cpu.txt"
}
cpu_sampler() {     # main PID: every CPU_SAMPLE_SECS "date time label phase node MHz" in BASE/cpu_mhz.txt
    local l n m
    while kill -0 "$1" 2> /dev/null; do
        l=$(cat "$BASE/.cpu_label" 2> /dev/null); l=${l:-none none}
        for n in "${CPU_HOSTS[@]}"; do
            m=$(cpu_state "$n" | grep -oE 'mhz=[0-9]+' | cut -d= -f2)
            echo "$(date '+%F %T') ${l} node${n} ${m:-NA}" >> "$BASE/cpu_mhz.txt"
        done
        /bin/sleep "$CPU_SAMPLE_SECS"
    done
}
cpu_mhz_summary() { # run label -> average clock during that run's workload phases
    awk -v l="$1" '$3 == l && $4 ~ /^workload_/ && $6 ~ /^[0-9]+$/ {
        if ($5 == "node0") { c += $6; nc++ } else { s += $6; ns++ } }
        END { printf "cpu_mode=%s servers_mhz=%s client_mhz=%s samples=%d\n", mode,
              ns ? sprintf("%.0f", s / ns) : "NA", nc ? sprintf("%.0f", c / nc) : "NA", ns + nc }' \
        mode="$CPU_MODE" "$BASE/cpu_mhz.txt" 2> /dev/null
}

# IPs are offset by 1: node1 = 10.10.1.2 ... node5 = 10.10.1.6
node_ip() { echo "10.10.1.$(($1 + 1))"; }
# -n: ssh must not read the keys typed for this script
remote() { local node=$1; shift; ssh -n "${SSH_USER}@$(node_ip "$node")" "$@"; }

use_system() {
    local v
    SYSTEM=$1
    v="DIR_$1";       CASS_DIR=${!v}
    v="SHA_$1";       EXPECTED_SHA=${!v}
    v="TABLE_BIN_$1"; TABLE_BIN=${!v}
    v="RF_$1";        RF=${!v}
    v="TABLE_$1";     TABLE=${!v}
    v="START_$1";     START_BIN=${!v}
    v="YAML_$1";      YAML=${!v}
}

# Start the current build on one node (inside a cgroup if the caller put the shell there).
# ELECT needs its data/ subfolders and is started detached, as in its README.
# Heap: MAX_HEAP_SIZE overrides cassandra-env.sh's automatic size (all three use G1, so
# HEAP_NEWSIZE is not needed); check_running_build checks the -Xmx of the process.
start_cmd() {
    if [ "$SYSTEM" = "elect" ]; then
        echo "cd ${CASS_DIR} && mkdir -p logs data/receivedParityHashes data/localParityHashes data/ECMetadata data/tmp && (MAX_HEAP_SIZE=${HEAP_GB}G nohup ${START_BIN} >> logs/stdout.log 2>&1 < /dev/null &)"
    else
        echo "cd ${CASS_DIR} && mkdir -p logs && MAX_HEAP_SIZE=${HEAP_GB}G ${START_BIN} > /dev/null 2>&1"
    fi
}

# ELECT's cold tier: stop, empty, start, check that a data node can reach it.
reset_cold_tier() {
    ssh -n "${SSH_USER}@${COLD_TIER_IP}" "pkill -f '^java OSSServer'; sleep 2; rm -rf ${COLD_TIER_DIR}/data && mkdir -p ${COLD_TIER_DIR}/data && cd ${COLD_TIER_DIR} && (nohup java OSSServer ${COLD_TIER_PORT} > coldStorage.log 2>&1 < /dev/null &); sleep 3; grep -q 'Server started' coldStorage.log" \
        || die "could not restart the cold tier on ${COLD_TIER_IP}"
    remote 1 "timeout 5 bash -c '</dev/tcp/${COLD_TIER_IP}/${COLD_TIER_PORT}'" || die "node1 cannot reach the cold tier ${COLD_TIER_IP}:${COLD_TIER_PORT}"
    say "cold tier on ${COLD_TIER_IP}:${COLD_TIER_PORT} restarted and empty"
}
records_for() { echo "$FIXED_RECORDS"; }

# -- ELECT's formulas (see ELECT_SSTABLE_MB above), for RECORDS x SIZE on our nodes --
elect_data_gib() {  # dataSizeEstimation: GiB per node with 3 copies
    awk -v r="$RECORDS" -v k="$ELECT_KEY_LENGTH" -v v="$SIZE" -v n="${#NODES[@]}" 'BEGIN{printf "%.2f", r * (k + v) / n / 1024 / 1024 / 1024 * 3}'
}
elect_size_settings() {
    local target=$((RECORDS * (ELECT_KEY_LENGTH + SIZE) / ${#NODES[@]} / 1024 / 1024 / 4)) count=$ELECT_SSTABLE_MB level=1 c
    while [ "$count" -lt "$target" ]; do count=$((count * ELECT_FANOUT)); level=$((level + 1)); done   # treeSizeEstimation
    [ "$level" -lt 2 ] && level=2       # tiny test data: keep ELECT's default of 2 levels
    c=$((64 * 4 / ELECT_SSTABLE_MB))    # concurrentEC
    local delay
    if [ "$NO_WAIT" = "yes" ]; then delay=$ELECT_NOWAIT_INITIAL_DELAY_MIN
    else delay=$(awk -v d="$(elect_data_gib)" 'BEGIN{printf "%.0f", d * 8 + 3}'); fi
    echo "max_level_count=${level} initial_delay=${delay} concurrent_ec=${c} max_send_sstables=$((c / 2))"
}
# Writes them into conf/elect.yaml on every node (ELECT must be stopped) and checks them.
set_elect_size_settings() {
    local node kv k v cmd="" want got
    want=$(elect_size_settings)
    for kv in $want; do
        k=${kv%%=*}; v=${kv#*=}
        cmd="${cmd} [ \"\$(grep -c '^${k}:' conf/${YAML})\" = 1 ] || { echo '${k} is not set exactly once'; exit 1; }; sed -i 's/^${k}:.*\$/${k}: ${v}/' conf/${YAML};"
    done
    for node in "${NODES[@]}"; do
        remote "$node" "cd ${CASS_DIR} && ${cmd}" || die "could not set ELECT's size settings on node${node}"
        got=$(remote "$node" "grep -E '^(max_level_count|initial_delay|concurrent_ec|max_send_sstables):' ${CASS_DIR}/conf/${YAML}" | sed 's/: */=/' | sort | xargs)
        [ "$got" = "$(echo "$want" | tr ' ' '\n' | sort | xargs)" ] || die "node${node}: ELECT's elect.yaml has '${got}', expected '${want}'"
    done
    say "ELECT size settings in elect.yaml: ${want}"
}
# Before the 32 GB restart: initial_delay -> ELECT_RUN_INITIAL_DELAY_MIN (see there).
# elect.yaml is read only at start, so the running ELECT is not affected.
set_elect_run_delay() {
    local node got
    for node in "${NODES[@]}"; do
        got=$(remote "$node" "cd ${CASS_DIR} && [ \"\$(grep -c '^initial_delay:' conf/${YAML})\" = 1 ] && sed -i 's/^initial_delay:.*\$/initial_delay: ${ELECT_RUN_INITIAL_DELAY_MIN}/' conf/${YAML} && grep '^initial_delay:' conf/${YAML}")
        [ "$got" = "initial_delay: ${ELECT_RUN_INITIAL_DELAY_MIN}" ] || die "node${node}: could not set initial_delay to ${ELECT_RUN_INITIAL_DELAY_MIN} in ${YAML} (got '${got}')"
    done
    say "ELECT initial_delay for the workloads: ${ELECT_RUN_INITIAL_DELAY_MIN} min after the restart (its tasks then run every minute)"
}

# Fixed warmup size, as in the paper's scripts.
warmup_ops() {
    local copy=$SIZE n
    [ "$SYSTEM" = "least" ] && copy=$((SIZE / 3))
    n=$(( (CACHE_GB - HEAP_GB) * 1024 * 1024 * 1024 / copy ))
    [ "$n" -gt "$RECORDS" ] && n=$RECORDS
    [ "$n" -lt "$WARMUP_MIN" ] && n=$WARMUP_MIN
    echo "$n"
}

# Two separate Enter presses. Keys typed before the pause are ignored.
press_enter_twice() {
    local junk
    if [ -t 0 ]; then
        while read -r -s -t 0.2 -n 10000 junk; do :; done
    fi
    printf '\a'
    read -r -p "Press Enter to continue (1 of 2): " junk || die "no keyboard input, so the script stopped at the pause"
    echo ""
    read -r -p "Press Enter again to really continue (2 of 2): " junk || die "no keyboard input, so the script stopped at the pause"
    echo ""
}

pause_once() {      # marker file, message
    [ -e "$BASE/$1" ] && return 0
    echo ""
    echo "################################################################"
    echo ">>> PAUSED: $2"
    echo ">>> To stop here, press Ctrl+C. You can use --resume later."
    echo "################################################################"
    say "paused: $2"
    press_enter_twice
    touch "$BASE/$1"
    say "continuing"
}

# Run one command on every node at the same time; output in node order.
collect() {
    local outfile=$1 node bad=0 pids=() i=0; shift
    for node in "${NODES[@]}"; do
        remote "$node" "$@" > "${outfile}.tmp${node}" 2>&1 &
        pids+=($!)
    done
    for i in "${!pids[@]}"; do wait "${pids[$i]}" || bad=1; done
    : > "$outfile"
    for node in "${NODES[@]}"; do
        echo "-- node${node} ($(node_ip "$node")) --" >> "$outfile"
        cat "${outfile}.tmp${node}" >> "$outfile"
        rm -f "${outfile}.tmp${node}"
    done
    return $bad
}

# =============================================================================
# Checks before anything is stopped or deleted
# =============================================================================
check_settings() {
    local s v
    for s in "$@"; do
        use_system "$s"
        [[ "$CASS_DIR" == /*/* ]] || die "set DIR_${s} (full path) at the top of the script"
        [[ "$CASS_DIR" =~ ^[A-Za-z0-9_./-]+$ && "$CASS_DIR" != *..* && "$CASS_DIR" != */ ]] || die "DIR_${s} is not a plain path: ${CASS_DIR}"
        [[ "$EXPECTED_SHA" =~ ^[0-9a-f]{40}$ ]] || die "set SHA_${s} (40-character commit) at the top of the script"
        [ -x "${BIN_DIR}/${TABLE_BIN}" ] || die "${BIN_DIR}/${TABLE_BIN} missing"
    done
    [ -x "$CQLSH" ] || die "${CQLSH} missing"
    [[ "$SCAN_CHECK_SAMPLES" =~ ^[1-9][0-9]*$ ]] || die "SCAN_CHECK_SAMPLES must be a positive number"
    [ -x "$YCSB" ] && [ -f commonworkload ] || die "run this from the YCSB folder"
    [[ "$RUN_THREADS" =~ ^[1-9][0-9]*$ && "$SCAN_THREADS" =~ ^[1-9][0-9]*$ ]] || die "RUN_THREADS and SCAN_THREADS must be positive numbers"
    # YCSB reads recordcount (load), insertcount and operationcount as a 32-bit int.
    local size n max=2147483647
    for size in "${SIZES[@]}"; do
        n=$(( $(records_for "$size") + MEASURE_OPS ))
        [ "$n" -le "$max" ] || die "${size} B: $(records_for "$size") records + ${MEASURE_OPS} operations = ${n} is more than YCSB can count (${max}, a 32-bit int). Use a larger size or a smaller DB_BYTES"
    done
    grep -qE '^[[:space:]]*fieldcount=1[[:space:]]*$' commonworkload || die "commonworkload must have fieldcount=1"
    grep -qE '^[[:space:]]*valuepool\.file' commonworkload && die "commonworkload sets valuepool.file, so fieldlength would be ignored"
    command -v python3 > /dev/null || die "python3 missing on this node"
    return 0
}

preflight() {       # systems to check
    local node bad=0 args=() s
    for s in "$@"; do use_system "$s"; args+=("$s" "$CASS_DIR" "$EXPECTED_SHA" "$START_BIN" "$YAML"); done
    echo "--- Checking the builds on every node (nothing is stopped or deleted) ---"
    for node in "${NODES[@]}"; do
        echo "node${node} ($(node_ip "$node")):"
        ssh "${SSH_USER}@$(node_ip "$node")" bash -s -- \
            "$CGROUP" "$DATA_DEV" "$DATA_MOUNT" "$(node_ip "$node")" "$#" "${args[@]}" $CONF_FILES << 'EOF' || bad=1
cgroup=$1; dev=$2; mount=$3; myip=$4; count=$5; shift 5
rc=0; dirs=()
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
for ((i = 0; i < count; i++)); do
    name=$1; dir=$2; sha=$3; start=$4; yaml=$5; shift 5
    [ "$name" = elect ] || dirs+=("$dir")
    [ -x "$dir/$start" ] || { fail "$dir/$start not found"; continue; }
    ls "$dir"/build/apache-cassandra*.jar > /dev/null 2>&1 || fail "$dir is not built (no jar in build/)"
    head=$(git -C "$dir" rev-parse HEAD 2>&1)
    [ "$head" = "$sha" ] || fail "$dir is at '$head', expected $sha"
    dirty=$(git -C "$dir" status --porcelain --untracked-files=no -- src 2>&1 | grep -v '^ M conf/')
    [ -z "$dirty" ] || fail "$dir has local changes under src/ (or git failed): $dirty"
    [ -L "$dir/data" ] && fail "$dir/data is a symlink"
    [ -L "$dir/logs" ] && fail "$dir/logs is a symlink"
    grep -nE '^(data_file_directories|local_system_data_file_directory|commitlog_directory|saved_caches_directory|hints_directory|cdc_raw_directory):' "$dir/conf/$yaml" \
        && fail "$dir/conf/$yaml sets the paths above, so the builds could share data"
    norm "$dir/conf/$yaml" | grep -qE "^listen_address:[[:space:]]*[\"']?${myip}[\"']?([[:space:]]+#.*)?\$" \
        || fail "$dir/conf/$yaml does not have listen_address: $myip"
    if [ "$name" = "elect" ]; then
        y="$dir/conf/$yaml"
        for kv in 'ec_data_nodes: 3' 'parity_nodes: 2' 'enable_erasure_coding: true' 'enable_migration: false' \
                  'disk_access_mode: mmap_index_only' 'concurrent_compactors: 8' 'memtable_allocation_type: offheap_objects'; do
            norm "$y" | grep -qxF "$kv" || fail "$y: expected '$kv' (run elect_setup/configure_elect.sh)"
        done
        grep -qxF -- '-XX:+UseG1GC' "$dir/conf/jvm11-server.options" || fail "$dir/conf/jvm11-server.options: G1 is not on"
        [ -f "$dir/lib/sigar-bin/libec.so" ] || fail "$dir/lib/sigar-bin/libec.so missing (ELECT's native coder)"
    fi
    if [ "$name" = "least" ]; then
        # Without this jar every encode fails, but Cassandra still runs with full values.
        jar=JavaReedSolomon.jar
        if [ ! -f "$dir/lib/$jar" ]; then fail "$dir/lib/$jar is missing (fix: cp $dir/$jar $dir/lib/)"
        elif ! cmp -s "$dir/$jar" "$dir/lib/$jar"; then fail "$dir/lib/$jar does not match $dir/$jar"; fi
        ec="$dir/conf/ECConfig.yaml"
        if [ ! -f "$ec" ]; then fail "$ec is missing"
        else
            norm "$ec" | grep -qE "^ec_column:[[:space:]]*[\"']?field0[\"']?([[:space:]]+#.*)?\$" || fail "$ec: ec_column must be field0"
            norm "$ec" | grep -qE '^data_shards:[[:space:]]*3([[:space:]]+#.*)?$' || fail "$ec: data_shards must be 3"
            norm "$ec" | grep -qE '^parity_shards:[[:space:]]*2([[:space:]]+#.*)?$' || fail "$ec: parity_shards must be 2"
            norm "$ec" | grep -E '^ec_configs:' | grep -qF "${myip}:" || fail "$ec: ec_configs does not have $myip"
        fi
    fi
done
if [ "${#dirs[@]}" = 2 ] && [ "$rc" = 0 ]; then    # Cassandra and LEAST must have the same config
    set -- "$@" cassandra.yaml
    [ "$(readlink -f "${dirs[0]}")" != "$(readlink -f "${dirs[1]}")" ] || fail "both systems use the same folder"
    for c in "$@"; do
        a="${dirs[0]}/conf/$c"; b="${dirs[1]}/conf/$c"
        [ ! -e "$a" ] && [ ! -e "$b" ] && continue
        if [ ! -e "$a" ] || [ ! -e "$b" ]; then fail "conf/$c is missing in one build"; continue; fi
        d=$(diff <(active "$a") <(active "$b")) || fail "conf/$c differs (< ${dirs[0]}, > ${dirs[1]}):
$d"
    done
fi
[ -d "$cgroup" ] || fail "cgroup $cgroup missing"
sudo -n true 2> /dev/null || fail "sudo needs a password"
command -v vmtouch > /dev/null || fail "vmtouch missing"
grep -qw "$dev" /proc/diskstats || fail "$dev not in /proc/diskstats"
echo "  free space on $mount: $(df -BG --output=avail "$mount" | tail -1 | tr -d ' ')"
[ "$rc" = 0 ] && echo "  OK"
exit $rc
EOF
    done
    [ "$bad" = "0" ] || die "setup check failed. Nothing was stopped or deleted."
}

# =============================================================================
# Cluster
# =============================================================================
# Stops whichever build is running (matches any Cassandra java process).
stop_nodes() {      # node numbers
    local node attempts state
    for node in "$@"; do
        remote "$node" "ps -ef | grep '[j]ava' | grep -i 'cassandra' | awk '{print \$2}' | xargs -r kill 2>/dev/null; true" &
    done
    wait
    for node in "$@"; do
        attempts=0
        while true; do
            # The node must answer "stopped". A failed ssh does not count, because data is deleted next.
            state=$(remote "$node" "if ps -ef | grep '[j]ava' | grep -i 'cassandra' > /dev/null 2>&1; then echo running; else echo stopped; fi")
            [ "$state" = "stopped" ] && break
            sleep 10; attempts=$((attempts + 1))
            if [ "$attempts" -eq 6 ]; then
                remote "$node" "ps -ef | grep '[j]ava' | grep -i 'cassandra' | awk '{print \$2}' | xargs -r kill -9 2>/dev/null; true"
            fi
            [ "$attempts" -ge 8 ] && die "could not stop Cassandra on node${node} (last answer: '${state}')"
        done
    done
}

# Deletes data/ and logs/ of the current system's build only. Cassandra must be stopped.
delete_build_data() {
    local node d
    for node in "${NODES[@]}"; do
        for d in "${CASS_DIR}/data" "${CASS_DIR}/logs"; do
            remote "$node" "rm -rf ${d}/ && test ! -e ${d}" || die "could not delete ${d} on node${node}"
        done
    done
    say "deleted data/ and logs/ in ${CASS_DIR} on all nodes"
}

wait_un() {
    local node=$1 a=0
    until remote "$node" "${CASS_DIR}/bin/nodetool status 2>/dev/null | grep -w '$(node_ip "$node")' | grep -q '^UN'"; do
        sleep 10; a=$((a + 1))
        [ "$a" -ge 30 ] && die "node${node} not UN after 5 min. Check ${CASS_DIR}/logs/system.log"
    done
    echo "  node${node} UN"
}

# Every node must see all nodes UN.
wait_cluster_ready() {
    local a=0 ok node c
    while true; do
        ok=1
        for node in "${NODES[@]}"; do
            c=$(remote "$node" "${CASS_DIR}/bin/nodetool status 2>/dev/null | grep -c '^UN'")
            [ "${c:-0}" = "${#NODES[@]}" ] || ok=0
        done
        [ "$ok" = "1" ] && break
        a=$((a + 1)); [ "$a" -ge 60 ] && die "cluster not fully UN after 10 min"
        sleep 10
    done
    sleep "$SETTLE_SECS"
}

# Failed operations are allowed, but a node that is down is not. A node that was
# only marked down for a moment gets up to 5 minutes to come back.
check_nodes_up() {  # what just ran
    local a=0 ok f="${OUT}/nodes_up.txt"
    while true; do
        ok=no
        if collect "$f" "${CASS_DIR}/bin/nodetool status 2>/dev/null | grep -c '^UN'"; then
            [ "$(grep -v '^--' "$f" | sort -u | tr '\n' ' ')" = "${#NODES[@]} " ] && ok=yes
        fi
        [ "$ok" = "yes" ] && break
        a=$((a + 1))
        [ "$a" -eq 1 ] && say "WARNING: not every node is up after $1. Waiting up to 5 minutes (see $f)"
        [ "$a" -ge 30 ] && die "a node is down after $1 (see $f), so the results would not be valid. Check ${CASS_DIR}/logs/system.log on the nodes"
        sleep 10
    done
    [ "$a" -eq 0 ] || say "all nodes are up again after $1"
    return 0
}

# The heap of the running processes (see "Heap" at the top).
check_heap() {
    local node want="-Xmx${HEAP_GB}G"
    for node in "${NODES[@]}"; do
        remote "$node" "ps -eo args | grep '[C]assandraDaemon' | tr ' ' '\n' | grep -qxF -- '${want}'" \
            || die "node${node}: ${SYSTEM} does not run with ${want}"
    done
    echo "  heap ${want#-Xmx} on all nodes"
}

# Check the code that is actually running ("-dirty" from config edits is fine).
check_running_build() {
    local node sha
    check_heap
    if [ "$SYSTEM" = "elect" ]; then
        collect "${OUT}/running_build.txt" "${CASS_DIR}/bin/nodetool version; git -C ${CASS_DIR} rev-parse HEAD" || die "nodetool version failed on a node"
        [ "$(grep -c "^${EXPECTED_SHA}\$" "${OUT}/running_build.txt")" = "${#NODES[@]}" ] || die "ELECT is not at ${EXPECTED_SHA} on every node (see ${OUT}/running_build.txt)"
        echo "  all nodes run ELECT ${EXPECTED_SHA:0:10}"
        return 0
    fi
    for node in "${NODES[@]}"; do
        sha=$(remote "$node" "${CASS_DIR}/bin/nodetool version -v 2>/dev/null | awk '/GitSHA/{print \$NF}'")
        echo "node${node} GitSHA=${sha}" >> "${OUT}/running_build.txt"
        [ "${sha%-dirty}" = "$EXPECTED_SHA" ] || \
            die "node${node} runs '${sha}', expected ${EXPECTED_SHA}. Rebuild ${CASS_DIR} with: ant clean && ant jar"
    done
    echo "  all nodes run ${EXPECTED_SHA:0:10}"
}

# Count the replicas of every token range, as seen by every node.
check_rf() {
    local node counts
    collect "${OUT}/describering.txt" "${CASS_DIR}/bin/nodetool describering ycsb" || die "nodetool describering failed. See ${OUT}/describering.txt"
    for node in "${NODES[@]}"; do
        counts=$(awk -v n="-- node${node} " 'index($0, "-- node") == 1 {on = (index($0, n) == 1); next} on' "${OUT}/describering.txt" \
            | grep -oE ', endpoints:\[[^]]*\]' | awk -F, '{print NF - 1}' | sort -u | tr '\n' ' ')
        [ "$counts" = "${RF} " ] || die "node${node}: the table's RF is '${counts% }', expected ${RF}. Was ${TABLE_BIN} the right program?"
    done
    echo "  RF=${RF} on all nodes"
}

save_table_and_configs() {
    local node c
    if "$CQLSH" "$(node_ip 1)" -e 'DESCRIBE KEYSPACE ycsb' > "${OUT}/table.cql" 2>&1 && grep -q 'CREATE TABLE' "${OUT}/table.cql"; then
        [ "$(grep -c 'LeveledCompactionStrategy' "${OUT}/table.cql")" = "$(grep -c 'CREATE TABLE' "${OUT}/table.cql")" ] \
            || die "not every table uses leveled compaction (see ${OUT}/table.cql)"
        grep -qE "'sstable_size_in_mb': *'4'" "${OUT}/table.cql" || die "the tables do not use 4 MB SSTables (see ${OUT}/table.cql)"
        grep -qE "compression = \{'enabled': *'false'\}" "${OUT}/table.cql" || die "compression is not off (see ${OUT}/table.cql)"
    else
        die "cqlsh could not read the table settings (see ${OUT}/table.cql)"
    fi
    for node in "${NODES[@]}"; do
        mkdir -p "${OUT}/config/node${node}"
        for c in $CONF_FILES $YAML ECConfig.yaml logback.xml; do
            remote "$node" "cat ${CASS_DIR}/conf/${c} 2>/dev/null" > "${OUT}/config/node${node}/${c}"
        done
        remote "$node" "java -version 2>&1; ps -eo args | grep '[C]assandraDaemon'" > "${OUT}/config/node${node}/java.txt"
    done
    cp commonworkload "${OUT}/config/"
}

# Enough room for this run? Uses values + a 24 B key; real data is larger.
check_space() {
    local records=$1 node free raw need
    raw=$((records * (SIZE + 25) / ${#NODES[@]} * RF))
    need=$((raw * 3 / 2))
    for node in "${NODES[@]}"; do
        free=$(remote "$node" "df -B1 --output=avail ${DATA_MOUNT} | tail -1" | tr -d ' ')
        [[ "$free" =~ ^[0-9]+$ ]] || die "could not read the free space on node${node}"
        [ "$free" -ge "$need" ] || die "node${node} has $((free / 1000000000)) GB free, but this run needs at least $((need / 1000000000)) GB"
        [ "$free" -ge $((raw * 3)) ] || say "WARNING: node${node} has only $((free / 1000000000)) GB free. Compaction may need up to about $((raw * 3 / 1000000000)) GB"
    done
}

fresh_start() {
    local node
    say "stopping Cassandra on all nodes"
    stop_nodes "${NODES[@]}"
    delete_build_data
    check_space "$RECORDS"
    if [ "$SYSTEM" = "elect" ]; then
        reset_cold_tier
        set_elect_size_settings
    fi
    for node in "${NODES[@]}"; do
        if [ "$LIMIT_FROM_START" = "yes" ]; then
            start_in_limit "$node" yes      # empty the page cache once, before the load
        else
            remote "$node" "$(start_cmd)"
        fi
        wait_un "$node"
        [ "$LIMIT_FROM_START" = "yes" ] && check_in_limit "$node"
    done
    wait_cluster_ready
    # every ELECT node has started by now: its coding begins initial_delay minutes later
    [ "$SYSTEM" = "elect" ] && date +%s > "$OUT/elect_started_at"
    check_running_build
    "${BIN_DIR}/${TABLE_BIN}" > "${OUT}/create_table.log" 2>&1 < /dev/null || die "create table failed. See ${OUT}/create_table.log"
    check_rf
    save_table_and_configs
}

# Start one node inside the memory limit (cgroup), optionally evicting its data files first.
start_in_limit() {  # node, evict (yes|no)
    local bytes=$((CACHE_GB * 1024 * 1024 * 1024)) evict=":"
    [ "$2" = "yes" ] && evict="vmtouch -e data/ > /dev/null 2>&1"
    remote "$1" "cd ${CASS_DIR} && mkdir -p logs && \
        echo ${bytes} | sudo tee ${CGROUP}/memory.max > /dev/null && \
        echo \$\$ | sudo tee ${CGROUP}/cgroup.procs > /dev/null && \
        ${evict} && \
        $(start_cmd | sed 's/^cd [^&]*&& //')" || die "could not start node${1} with the ${CACHE_GB} GB limit"
}

check_in_limit() {  # node
    local bytes=$((CACHE_GB * 1024 * 1024 * 1024))
    [ "$(remote "$1" "cat ${CGROUP}/memory.max")" = "$bytes" ] || die "node${1}: memory.max is not ${bytes}"
    remote "$1" "for p in \$(pgrep -f '[C]assandraDaemon'); do grep -qF '/${CGROUP##*/}' /proc/\$p/cgroup && exit 0; done; exit 1" \
        || die "node${1}: Cassandra is not inside the ${CGROUP##*/} cgroup"
}

# --limit-from-start: instead of the restart. The page cache was emptied only when the system first
# started (before the load); here the warmup starts from whatever the load left in the cache, as in
# a running system. Only record how much is cached, and check every process is still in the limit.
before_warmup_without_restart() {
    local node
    collect "$OUT/cached_before_warmup.txt" "cd ${CASS_DIR} && vmtouch data/ | tail -4; sudo -n cat ${CGROUP}/memory.stat | grep -E '^(anon|file|active_file|inactive_file) '" \
        || say "WARNING: could not measure the page cache before the warmup"
    for node in "${NODES[@]}"; do check_in_limit "$node"; done
    say "no restart (--limit-from-start); resident before warmup: $(grep -h 'Resident Pages' "$OUT/cached_before_warmup.txt" | awk '{print $NF}' | tr '\n' ' ')"
}

# One node at a time, page cache cleared, 32 GB limit.
restart_with_limit() {
    local node bytes=$((CACHE_GB * 1024 * 1024 * 1024)) t0 took
    for node in "${NODES[@]}"; do
        stop_nodes "$node"
        t0=$(date +%s)
        remote "$node" "cd ${CASS_DIR} && mkdir -p logs && \
            echo ${bytes} | sudo tee ${CGROUP}/memory.max > /dev/null && \
            echo \$\$ | sudo tee ${CGROUP}/cgroup.procs > /dev/null && \
            vmtouch -e data/ > /dev/null 2>&1 && \
            $(start_cmd | sed 's/^cd [^&]*&& //')" || die "could not restart node${node} with the ${CACHE_GB} GB limit"
        wait_un "$node"
        # ELECT: load its saved coding bookkeeping right away, before its coding tasks
        # start (initial_delay after the start)
        if [ "$SYSTEM" = "elect" ]; then
            remote "$node" "${CASS_DIR}/bin/nodetool coldStartup reload" >> "$OUT/coldstartup_reload.txt" 2>&1 \
                || die "node${node}: coldStartup reload failed. See $OUT/coldstartup_reload.txt"
            took=$(( $(date +%s) - t0 ))
            echo "  node${node}: coldStartup reload done ${took} s after the start"
            echo "node${node} reload_after_start_secs=${took}" >> "$OUT/coldstartup_reload.txt"
            [ "$took" -lt $(( (ELECT_RUN_INITIAL_DELAY_MIN - 2) * 60 )) ] \
                || die "node${node}: coldStartup reload finished ${took} s after the start, too close to initial_delay (${ELECT_RUN_INITIAL_DELAY_MIN} min)"
        fi
        [ "$(remote "$node" "cat ${CGROUP}/memory.max")" = "$bytes" ] || die "node${node}: memory.max is not ${bytes}"
        remote "$node" "for p in \$(pgrep -f '[C]assandraDaemon'); do grep -qF '/${CGROUP##*/}' /proc/\$p/cgroup && exit 0; done; exit 1" \
            || die "node${node}: Cassandra is not inside the ${CGROUP##*/} cgroup"
    done
    wait_cluster_ready
}

wait_for_compaction() {
    # All nodes are checked in each round. Done when, on every node, nothing is running and
    # pending and the compaction history did not change:
    #   - for 3 rounds with pending=0 on every node (Cassandra, LEAST), or
    #   - for IDLE_POLLS rounds with tasks still pending (ELECT: its coded primary SSTables
    #     are never compacted, LeveledManifest.getCandidatesForELECT).
    local needed=3 node cs p a h state prev="" zero busy ok rz=0 ri=0 failures=0
    local deadline=$(( $(date +%s) + MAX_SETTLE_HOURS * 3600 ))
    if [ "$TEST_MODE" = "yes" ]; then
        echo "--- TEST MODE: skipping the compaction wait, waiting ${TEST_WAIT_SECS}s ---"
        sleep "$TEST_WAIT_SECS"
        return 0
    fi
    while true; do
        state=""; zero=1; busy=0; ok=1
        for node in "${NODES[@]}"; do
            cs=$(remote "$node" "${CASS_DIR}/bin/nodetool compactionstats 2>/dev/null")
            p=$(echo "$cs" | awk '/pending tasks/{print $NF}')
            a=$(echo "$cs" | grep -cE '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}')
            h=$(remote "$node" "${CASS_DIR}/bin/nodetool compactionhistory 2>/dev/null | awk '\$2==\"ycsb\"' | wc -l")
            [[ "$p" =~ ^[0-9]+$ && "$h" =~ ^[0-9]+$ ]] || ok=0
            [ "$p" = 0 ] || zero=0
            [ "$a" = 0 ] || busy=1
            state="${state} n${node}:${p:-?}/${h:-?}"
        done
        if [ "$ok" = 1 ]; then failures=0; else failures=$((failures + 1)); [ "$failures" -ge 10 ] && die "cannot read compactionstats"; fi
        if [ "$ok" = 1 ] && [ "$busy" = 0 ] && [ "$state" = "$prev" ]; then
            ri=$((ri + 1)); [ "$zero" = 1 ] && rz=$((rz + 1)) || rz=0
        else
            ri=0; rz=0
        fi
        prev=$state
        echo "  compaction (pending/history):${state} running=${busy} done_at_0=${rz}/${needed} idle=${ri}/${IDLE_POLLS}"
        [ "$rz" -ge "$needed" ] && return 0
        if [ "$ri" -ge "$IDLE_POLLS" ]; then
            say "compaction idle for ${IDLE_POLLS} rounds with tasks still pending (pending/history:${state})"
            return 0
        fi
        [ "$(date +%s)" -lt "$deadline" ] || die "compaction not done after ${MAX_SETTLE_HOURS} h (pending/history:${state})"
        sleep "$POLL_SECS"
    done
}

encodings_now() {   # total over all nodes, or nothing if a node did not answer
    collect "${OUT}/encoding_now.txt" "${CASS_DIR}/bin/nodetool breakdown" || return 1
    awk -F'count=' '/^ycsb,encoding,/{s += $2} END{printf "%.0f\n", s}' "${OUT}/encoding_now.txt"
}

# Waits until the count stops changing. Sets ENCODED_PCT. Does not decide if it is enough.
wait_for_encoding() {
    local expected=$((5 * $1)) prev=-1 stable=0 failures=0 now
    while [ "$stable" -lt 3 ]; do
        if now=$(encodings_now) && [[ "$now" =~ ^[0-9]+$ ]]; then
            failures=0
            if [ "$now" = "$prev" ]; then stable=$((stable + 1)); else stable=0; fi
            prev=$now
            ENCODED_PCT=$(awk -v a="$now" -v b="$expected" 'BEGIN{printf "%.2f", 100 * a / b}')
            echo "  encodings: ${now} of ${expected} (${ENCODED_PCT}%) stable=${stable}/3"
        else
            failures=$((failures + 1))
            [ "$failures" -ge 10 ] && die "cannot read the encoding counts"
        fi
        [ "$stable" -lt 3 ] && sleep "$POLL_SECS"
    done
    return 0
}

# ELECT codes in bursts (about once a minute). Done when the parity files and the
# replica trees (usertable1/2) stop changing for ELECT_CODING_STABLE_POLLS polls.
elect_coding_state() {
    local cmd
    cmd='cd '"${CASS_DIR}"' && echo parity=$(find data/localParityHashes data/receivedParityHashes -type f | wc -l) replicas=$(bin/nodetool tablestats ycsb.usertable1 ycsb.usertable2 2>/dev/null | awk '"'"'/Space used \(live\)/{s += $NF} END{printf "%.0f", s}'"'"')'
    collect "${OUT}/elect_coding_now.txt" "$cmd" || return 1
    awk -F'[= ]+' '/^parity=/{p += $2; r += $4; n++} END{if (n == nodes) printf "%d %d\n", p, r}' nodes="${#NODES[@]}" "${OUT}/elect_coding_now.txt"
}

wait_for_elect_coding() {
    local prev="" stable=0 failures=0 now deadline=$(( $(date +%s) + MAX_SETTLE_HOURS * 3600 ))
    local delay_min started coding_at left first_parity_by
    # 1. ELECT starts coding initial_delay minutes after it started (see ELECT_CODING_START_MARGIN_MIN)
    delay_min=$(elect_size_settings | grep -oE 'initial_delay=[0-9]+' | cut -d= -f2)
    started=$(cat "$OUT/elect_started_at" 2> /dev/null)
    [[ "$delay_min" =~ ^[0-9]+$ && "$started" =~ ^[0-9]+$ ]] || die "cannot tell when ELECT's coding starts (initial_delay '${delay_min}', ${OUT}/elect_started_at '${started}')"
    coding_at=$((started + (delay_min + ELECT_CODING_START_MARGIN_MIN) * 60))
    say "ELECT starts coding ${delay_min} min after its start; waiting until $(date -d "@${coding_at}" '+%F %T') (+${ELECT_CODING_START_MARGIN_MIN} min margin)"
    while left=$((coding_at - $(date +%s))); [ "$left" -gt 0 ]; do
        echo "  waiting for ELECT's coding to start: $((left / 60)) min left"
        sleep $(( left < 600 ? left : 600 ))
    done
    first_parity_by=$(( $(date +%s) + ELECT_CODING_FIRST_PARITY_HOURS * 3600 ))
    # 2. done when parity files exist and nothing changed for ELECT_CODING_STABLE_POLLS polls
    while [ "$stable" -lt "$ELECT_CODING_STABLE_POLLS" ]; do
        if now=$(elect_coding_state) && [ -n "$now" ]; then
            failures=0
            if [ "$now" = "$prev" ]; then stable=$((stable + 1)); else stable=0; fi
            # no parity yet: not done (except in test mode, where there may be too little data)
            if [ "${now% *}" = 0 ] && [ "$TEST_MODE" != "yes" ]; then
                stable=0
                [ "$(date +%s)" -lt "$first_parity_by" ] || die "ELECT wrote no parity files ${ELECT_CODING_FIRST_PARITY_HOURS} h after its coding should have started"
            fi
            prev=$now
            echo "  ELECT coding: parity_files=${now% *} replica_tree_bytes=${now#* } stable=${stable}/${ELECT_CODING_STABLE_POLLS}"
        else
            failures=$((failures + 1)); [ "$failures" -ge 10 ] && die "cannot read ELECT's coding state"
        fi
        [ "$(date +%s)" -lt "$deadline" ] || die "ELECT coding not done after ${MAX_SETTLE_HOURS} h"
        [ "$stable" -lt "$ELECT_CODING_STABLE_POLLS" ] && sleep "$POLL_SECS"
    done
    if [ "${prev% *}" = 0 ]; then
        [ "$TEST_MODE" = "yes" ] || die "ELECT wrote no parity files: its coding did not run"
        say "WARNING: ELECT wrote no parity files (test mode: too little data to code?)"
    fi
    return 0
}

# Every STORAGE_TIMELINE_SECS: "epoch nodeN bytes=<data + ELECT parity> parity_files=<N>" per node.
storage_timeline_loop() {
    local node cmd
    cmd='cd '"${CASS_DIR}"'/data && b=$(du -sb data/ycsb $(ls -d localParityHashes receivedParityHashes 2>/dev/null) 2>/dev/null | awk '"'"'{s += $1} END{print s + 0}'"'"') && p=$( (find localParityHashes receivedParityHashes -type f 2>/dev/null || true) | wc -l) && echo "bytes=${b} parity_files=${p}"'
    while :; do
        for node in "${NODES[@]}"; do
            echo "$(date +%s) node${node} $(timeout 50 ssh -n "${SSH_USER}@$(node_ip "$node")" "$cmd" 2> /dev/null)" &
        done
        wait
        sleep "$STORAGE_TIMELINE_SECS"
    done
}
storage_timeline_start() {
    storage_timeline_stop
    ( storage_timeline_loop >> "$OUT/storage_timeline.txt" 2> /dev/null & echo $! > "$BASE/.storage_timeline_pid" )
}
storage_timeline_stop() {
    local p
    p=$(cat "$BASE/.storage_timeline_pid" 2> /dev/null) || return 0
    [ -n "$p" ] && { pkill -P "$p" 2> /dev/null; kill "$p" 2> /dev/null; }
    rm -f "$BASE/.storage_timeline_pid"
    return 0
}

# Storage: tablestats (live SSTables) and the bytes on disk (data, and ELECT's parity).
save_storage() {    # tag
    local cmd
    collect "$OUT/tablestats_$1.txt" "${CASS_DIR}/bin/nodetool tablestats ycsb" || die "tablestats failed"
    cmd='cd '"${CASS_DIR}"'/data && echo bytes=$(du -sb data/ycsb $(ls -d localParityHashes receivedParityHashes 2>/dev/null) | awk '"'"'{s += $1} END{print s}'"'"')'
    collect "$OUT/disk_$1.txt" "$cmd" || die "could not measure the disk use"
    say "storage $1: $(awk -F= '/^bytes=/{s += $2; n++} END{if (n) printf "%.2f GB per node on disk", s / n / 1e9}' "$OUT/disk_$1.txt")"
}

# ELECT only: how its reads were served, over the whole run (all debug logs, also rotated ones).
save_elect_paths() {
    local cmd
    cmd='cd '"${CASS_DIR}"'/logs; c() { { cat debug.log; for z in debug.log.*.zip; do [ -f "$z" ] && unzip -p "$z"; done; } | grep -c "$1"; }; echo online_recovery=$(c "Start online recovery") cold_download=$(c "Start online retrive") digest_mismatch=$(c "digest mismatch") errors=$(grep -c ERROR system.log)'
    collect "$OUT/elect_paths.txt" "$cmd" || say "WARNING: could not count ELECT's read paths"
}

# YCSB-style scans (token >= start LIMIT n) compared with the same scans bounded to the
# token range the start falls in. Uses this system's ring tokens; changes no data.
scan_check() {
    local f="$OUT/scan_check.txt" tokens pairs t b n ok=0 wrong=0 none=0 exp act ne
    tokens=$(remote 1 "${CASS_DIR}/bin/nodetool ring ycsb" | awk '$NF ~ /^-?[0-9]+$/ && NF > 3 {print $NF}' | sort -u)
    n=$(echo "$tokens" | grep -c .)
    [ "$n" -ge "${#NODES[@]}" ] || die "could not read the ring tokens (got ${n})"
    # start token and the end of its token range (exact integers, in python)
    pairs=$(echo "$tokens" | python3 -c '
import random, sys
T = sorted(int(x) for x in sys.stdin.read().split())
for _ in range(int(sys.argv[1])):
    t = random.randint(-2**63 + 1, 2**63 - 1)
    print(t, next((x for x in T if x >= t), 2**63 - 1))' "$SCAN_CHECK_SAMPLES") || die "could not make the scan check samples"
    echo "# ${n} ring tokens, ${SCAN_CHECK_SAMPLES} samples, CL=QUORUM, LIMIT ${MAX_SCAN_LENGTH}, timeout ${SCAN_CHECK_TIMEOUT} s per query" > "$f"
    while read -r t b; do
        exp=$("$CQLSH" "$(node_ip 1)" --request-timeout="${SCAN_CHECK_TIMEOUT}" -e "CONSISTENCY QUORUM; SELECT y_id FROM ycsb.${TABLE} WHERE token(y_id) >= ${t} AND token(y_id) <= ${b} LIMIT ${MAX_SCAN_LENGTH};" 2>/dev/null < /dev/null | grep -oE 'user[0-9]+')
        act=$("$CQLSH" "$(node_ip 1)" --request-timeout="${SCAN_CHECK_TIMEOUT}" -e "CONSISTENCY QUORUM; SELECT y_id FROM ycsb.${TABLE} WHERE token(y_id) >= ${t} LIMIT ${MAX_SCAN_LENGTH};" 2>/dev/null < /dev/null | grep -oE 'user[0-9]+')
        ne=$(echo "$exp" | grep -c user)
        if [ -z "$act" ] || [ "$ne" = 0 ]; then none=$((none + 1)); echo "start=${t} end=${b}: no result" >> "$f"
        elif [ "$(echo "$act" | head -"$ne")" = "$exp" ]; then ok=$((ok + 1))
        else wrong=$((wrong + 1)); echo "start=${t} end=${b}: rows differ (expected ${ne} in range, got $(echo "$act" | grep -c user))" >> "$f"
        fi
    done <<< "$pairs"
    echo "correct=${ok} wrong=${wrong} no_result=${none}" >> "$f"
    say "scan check: correct=${ok} WRONG=${wrong} no_result=${none} of ${SCAN_CHECK_SAMPLES}"
}

# =============================================================================
# Counters
# =============================================================================
snapshot() {        # output file
    local node
    for node in "${NODES[@]}"; do
        ssh "${SSH_USER}@$(node_ip "$node")" bash -s -- "node${node}" "$(node_ip "$node")" "$CGROUP" "$DATA_DEV" > "$1.tmp${node}" 2>/dev/null << 'EOF' &
name=$1; addr=$2; cgroup=$3; dev=$4
nic=$(ip -o -4 addr show | awk -v a="$addr/" 'index($4, a) == 1 {print $2; exit}')
set -- $(awk -v d="$dev" '$3 == d {print $6, $10; exit}' /proc/diskstats)
line="$name disk_read_sectors=$1 disk_write_sectors=$2"
set -- $(awk '/^cpu /{t = 0; for (i = 2; i <= 9; i++) t += $i; print t - $5 - $6, t; exit}' /proc/stat)
line="$line cpu_busy=$1 cpu_total=$2"
line="$line net_rx=$(cat /sys/class/net/$nic/statistics/rx_bytes) net_tx=$(cat /sys/class/net/$nic/statistics/tx_bytes)"
line="$line $(sudo -n cat $cgroup/memory.stat | awk '/^(pgmajfault|workingset_refault_file) /{printf "%s=%s ", $1, $2}')"
echo "$line"
EOF
    done
    wait
    : > "$1"
    for node in "${NODES[@]}"; do cat "$1.tmp${node}" >> "$1"; rm -f "$1.tmp${node}"; done
}

collect_compaction() {
    collect "$1" "${CASS_DIR}/bin/nodetool compactionhistory | awk '\$2==\"ycsb\"{o+=\$6} END{printf \"bytes_out=%.0f\\n\", o}'" \
        || die "nodetool compactionhistory failed. See $1"
}

# Save and reset in one command per node, so as little as possible is missed in between.
save_and_reset_timers() {       # output name prefix
    local nt="${CASS_DIR}/bin/nodetool"
    if [ "$SYSTEM" = "elect" ]; then echo "ELECT has no breakdown timers" > "$1.breakdown"; return 0; fi
    collect "$1.breakdown" "o=\$(${nt} breakdown) && echo \"\$o\" | awk '/keyspace|ycsb/' && ${nt} breakdown --reset > /dev/null" \
        || die "could not save and reset the timers. See $1.breakdown"
    if [ "$SYSTEM" = "least" ]; then
        collect "$1.ecreadstats" "o=\$(${nt} ecreadstats) && echo \"\$o\" && ${nt} ecreadstats --reset > /dev/null" \
            || die "could not save and reset ecreadstats. See $1.ecreadstats"
    fi
}

# =============================================================================
# Load, warmup, workloads
# =============================================================================
ycsb() { "$YCSB" "$1" "$DB" "${@:2}" -P commonworkload -s < /dev/null; }

# For runs in hdrhistogram mode. Failures are reported, but only stop the script if
# more than this % did not succeed, or none did.
check_hdr() {       # log, operation, expected, max % missing
    local ok other
    grep -q '^\[OVERALL\], Throughput' "$1" || die "YCSB did not finish. See $1"
    ok=$(awk -v p="[$2], Return=OK, " 'index($0, p) == 1 {print substr($0, length(p) + 1); exit}' "$1" | tr -d '[:space:]')
    ok=${ok:-0}
    [[ "$ok" =~ ^[0-9]+$ ]] || die "could not read the $2 count in $1"
    [ "$ok" -gt 0 ] || die "every $2 operation failed. See $1"
    awk -v ok="$ok" -v n="$3" -v max="$4" 'BEGIN{exit !((n - ok) * 100 <= max * n)}' \
        || die "only ${ok} successful $2 operations, expected $3 (at most $4% may be missing). See $1"
    [ "$ok" = "$3" ] || say "WARNING: ${ok} successful $2 operations, expected $3. See $1"
    other=$(grep -F "[$2], Return=" "$1" | grep -vF "[$2], Return=OK," | tr '\n' ' ')
    [ -z "$other" ] || say "WARNING: some $2 attempts failed (inserts are retried): ${other}"
}

load_data() {       # threads
    say "loading ${RECORDS} records x ${SIZE} B with $1 threads (CL=ALL)"
    ycsb load -threads "$1" \
        -p recordcount="$RECORDS" -p fieldlength="$SIZE" -p cassandra.isEC=true -p table="$TABLE" \
        -p cassandra.writeconsistencylevel=ALL -p cassandra.readconsistencylevel=ALL \
        -p measurementtype=hdrhistogram > "${OUT}/load.log" 2>&1 || die "load failed. See ${OUT}/load.log"
    check_hdr "${OUT}/load.log" INSERT "$RECORDS" "$MAX_MISSING_INSERTS"
    say "load done: $(awk -F', ' '/^\[OVERALL\], Throughput/{printf "%.0f", $3}' "${OUT}/load.log") inserts/s"
}

warmup_batch() {    # batch number, reads -> sets DISK_PER_READ; returns 1 (FAIL_REASON) like run_workload
    local p="${OUT}/warmup_$1" ypid
    snapshot "${p}.before"
    ycsb run -threads "$RUN_THREADS" \
        -p operationcount="$2" -p recordcount="$RECORDS" -p fieldlength="$SIZE" -p cassandra.isEC=true -p table="$TABLE" \
        -p readproportion=1.0 -p updateproportion=0 -p insertproportion=0 -p scanproportion=0 -p readmodifywriteproportion=0 \
        -p requestdistribution=uniform \
        -p cassandra.writeconsistencylevel=QUORUM -p cassandra.readconsistencylevel=QUORUM \
        -p measurementtype=hdrhistogram > "${p}.log" 2>&1 &
    ypid=$!
    if ! watch_nodes "$ypid" "${p}.heap" "${p}.log" "$STALL_SECS"; then
        kill_tree "$ypid"
        wait "$ypid" 2> /dev/null
        FAIL_REASON="${WATCH_PROBLEM} during the warmup (YCSB was stopped; see warmup_$1.log and logs/)"
        return 1
    fi
    wait "$ypid" || die "warmup failed. See ${p}.log"
    snapshot "${p}.after"
    check_hdr "${p}.log" READ "$2" 100
    check_nodes_up "warmup batch $1"
    DISK_PER_READ=$(analyze disk_per_op "${p}.before" "${p}.after" "$2") || die "could not read the disk counters for the warmup"
    echo "$1 $2 ${DISK_PER_READ}" >> "${OUT}/warmup.txt"
    say "  warmup batch $1: $2 reads, ${DISK_PER_READ} disk bytes per read"
}

warmup() {
    local n
    n=$(warmup_ops)
    echo "# batch reads disk_bytes_per_read" > "${OUT}/warmup.txt"
    say "warmup: ${n} reads (fixed, as in the paper's scripts)"
    warmup_batch 1 "$n"
}

# "up" or "down" for the Cassandra/ELECT process on one node; nothing if ssh failed.
node_state() {
    timeout 30 ssh -n "${SSH_USER}@$(node_ip "$1")" "if pgrep -f '[C]assandraDaemon' > /dev/null; then echo up; else echo down; fi" 2> /dev/null
}
heap_sample() {     # output file: one line per node, "time nodeN used / max MB"
    local node h
    for node in "${NODES[@]}"; do
        h=$(timeout 60 ssh -n "${SSH_USER}@$(node_ip "$node")" "${CASS_DIR}/bin/nodetool info 2> /dev/null | grep -m1 '^Heap Memory'" 2> /dev/null | sed 's/.*: *//')
        echo "$(date '+%F %T') node${node} ${h:-no answer}" >> "$1"
    done
}
kill_tree() { local c; for c in $(pgrep -P "$1"); do kill_tree "$c"; done; kill "$1" 2> /dev/null; }

# While YCSB runs (its pid): every WATCH_SECS check that every node's process still
# runs and that YCSB's operation count (its 10 s status line) grew within STALL_SECS;
# every HEAP_SAMPLE_SECS save the heap use. Returns 1 with WATCH_PROBLEM set if a
# node's process is gone in two checks in a row (a failed ssh does not count) or YCSB
# made no progress for STALL_SECS.
watch_nodes() {     # ycsb pid, heap file, ycsb log, stall seconds
    local pid=$1 t=0 node s down strikes=0 ops last_ops=-1 last_change=0 stall=$4
    WATCH_PROBLEM=""
    heap_sample "$2"
    while kill -0 "$pid" 2> /dev/null; do
        sleep 5; t=$((t + 5))
        kill -0 "$pid" 2> /dev/null || break
        [ $((t % HEAP_SAMPLE_SECS)) -eq 0 ] && heap_sample "$2"
        [ $((t % WATCH_SECS)) -eq 0 ] || continue
        ops=$(grep -aoE '[0-9]+ operations;' "$3" 2> /dev/null | tail -1 | cut -d' ' -f1)
        ops=${ops:-0}
        if [ "$ops" != "$last_ops" ]; then last_ops=$ops; last_change=$t
        elif [ $((t - last_change)) -ge "$stall" ]; then
            WATCH_PROBLEM="YCSB made no progress for $((stall / 60)) min (stuck at ${ops} operations)"
            return 1
        fi
        down=""
        for node in "${NODES[@]}"; do
            s=$(node_state "$node")
            [ "$s" = "down" ] && down="${down} node${node}"
        done
        if [ -z "$down" ]; then strikes=0; continue; fi
        strikes=$((strikes + 1))
        [ "$strikes" -eq 1 ] && say "WARNING: no ${SYSTEM} process on${down}; checking again in ${WATCH_SECS} s"
        if [ "$strikes" -ge 2 ]; then WATCH_PROBLEM="the ${SYSTEM} process stopped on${down}"; return 1; fi
    done
    heap_sample "$2"
    return 0
}

# Returns 1 (FAIL_REASON set) if a node's process died during the workload.
run_workload() {    # B D A F C E or E_ONE
    local w=$1 p="${OUT}/$1" ops=$MEASURE_OPS threads=$RUN_THREADS mix dist=uniform extra=() read_cl=QUORUM
    local rc_total=$RECORDS ypid stall=$STALL_SECS
    case "$w" in        # read update insert scan rmw
        B) mix=(0.95 0.05 0 0 0) ;;
        D) mix=(0.95 0 0.05 0 0); dist=latest ;;
        # E inserts after every key D could have used, and scans start at the loaded keys.
        # (E runs last here; D's inserts are the only new keys before it.)
        E) mix=(0 0 0.05 0.95 0); ops=$SCAN_OPS; threads=$SCAN_THREADS
           rc_total=$((RECORDS + MEASURE_OPS)); extra=(-p insertcount="$RECORDS" -p maxexecutiontime="$E_MAX_SECS"); stall=$STALL_SECS_E ;;
        # Same as E, reads at ONE. Its inserts start after the keys E could insert.
        E_ONE) mix=(0 0 0.05 0.95 0); ops=$SCAN_OPS; threads=$SCAN_THREADS; read_cl=ONE
           rc_total=$((RECORDS + MEASURE_OPS + SCAN_OPS)); extra=(-p insertcount="$RECORDS" -p maxexecutiontime="$E_ONE_MAX_SECS"); stall=$STALL_SECS_E ;;
        A) mix=(0.5 0.5 0 0 0) ;;
        F) mix=(0.5 0 0 0 0.5) ;;
        C) mix=(1.0 0 0 0 0) ;;
        *) die "unknown workload $w" ;;
    esac
    collect_compaction "${p}.compaction_before"
    snapshot "${p}.before"
    ycsb run -threads "$threads" \
        -p operationcount="$ops" -p recordcount="$rc_total" "${extra[@]}" -p fieldlength="$SIZE" -p cassandra.isEC=true -p table="$TABLE" \
        -p readproportion="${mix[0]}" -p updateproportion="${mix[1]}" -p insertproportion="${mix[2]}" \
        -p scanproportion="${mix[3]}" -p readmodifywriteproportion="${mix[4]}" \
        -p requestdistribution="$dist" -p maxscanlength="$MAX_SCAN_LENGTH" -p scanlengthdistribution=uniform \
        -p cassandra.writeconsistencylevel=QUORUM -p cassandra.readconsistencylevel="$read_cl" \
        -p measurementtype=raw -p measurement.raw.output_file="${p}.scr" > "${p}.log" 2>&1 &
    ypid=$!
    if ! watch_nodes "$ypid" "${p}.heap" "${p}.log" "$stall"; then
        kill_tree "$ypid"
        wait "$ypid" 2> /dev/null
        snapshot "${p}.after"
        FAIL_REASON="${WATCH_PROBLEM} during workload ${w} (YCSB was stopped; see ${w}.log, ${w}.heap and logs/)"
        return 1
    fi
    wait "$ypid" || die "workload $w failed. See ${p}.log"
    snapshot "${p}.after"
    check_nodes_up "workload $w"
    save_and_reset_timers "$p"
    collect "${p}.tpstats" "${CASS_DIR}/bin/nodetool tpstats; ${CASS_DIR}/bin/nodetool compactionstats" || say "WARNING: could not save tpstats after $w"
    collect_compaction "${p}.compaction_after"
    analyze workload "$OUT" "$SYSTEM" "$w" "$ops" "${#NODES[@]}" || die "workload $w cannot be used (see above)"
}

save_logs() {       # folder; never stops the script
    local node f
    mkdir -p "$1"
    for node in "${NODES[@]}"; do
        f="$1/node${node}_system_logs.tar.gz"
        if ! remote "$node" "cd ${CASS_DIR}/logs && tar -czf - system.log*" > "$f" 2> /dev/null; then
            rm -f "$f"
            say "WARNING: no system.log saved from node${node}"
        fi
    done
}

# If the script stopped after a finished run but before its data was deleted.
finish_cleanup() {
    [ -s "$BASE/cleanup_pending" ] || return 0
    local keep=$SYSTEM
    use_system "$(cat "$BASE/cleanup_pending")"
    stop_nodes "${NODES[@]}"
    delete_build_data
    rm -f "$BASE/cleanup_pending"
    [ -z "$keep" ] || use_system "$keep"
}

# A node's process died during a workload: keep what finished, save the logs, clean up,
# and let the next system run.
system_failed() {   # reason
    local node
    say "ERROR (${SYSTEM}): $1. Its remaining steps are skipped; its finished workloads are kept and the next system runs"
    echo "$1" > "$OUT/FAILED"
    collect "$OUT/status_at_failure.txt" "${CASS_DIR}/bin/nodetool status; ls -l ${CASS_DIR}/*.hprof 2> /dev/null" \
        || say "WARNING: nodetool status failed on a node (see $OUT/status_at_failure.txt)"
    for node in "${NODES[@]}"; do
        remote "$node" "grep -E 'OutOfMemory|java_pid[0-9]+\.hprof' ${CASS_DIR}/logs/stdout.log ${CASS_DIR}/logs/system.log 2> /dev/null | tail -5" \
            >> "$OUT/oom_at_failure.txt" 2>&1
    done
    cpu_mhz_summary "${SIZE}B_${SYSTEM}" > "$OUT/cpu_mhz.txt"
    storage_timeline_stop
    stop_nodes "${NODES[@]}"
    save_logs "$OUT/logs"
    phase "failed"
    echo "$SYSTEM" > "$BASE/cleanup_pending"
    echo "between none" > "$BASE/.cpu_label"
    finish_cleanup
}

# =============================================================================
# One run: one system at one size
# =============================================================================
run_one() {
    local w ok now
    SIZE=$1
    use_system "$2"
    OUT="$BASE/${SYSTEM}"
    RECORDS=$(records_for "$SIZE")
    if [ -f "$OUT/DONE" ]; then say "skipping ${SYSTEM}: already done"; return 0; fi
    if [ -f "$OUT/FAILED" ]; then say "skipping ${SYSTEM}: it failed before ($(cat "$OUT/FAILED"))"; return 0; fi
    cpu_check_logged "before ${SYSTEM}"
    finish_cleanup
    if [ -d "$OUT" ]; then
        echo ""
        echo "${SYSTEM} did not finish last time. Saving its server logs first."
        save_logs "$OUT/logs_when_resumed"
        echo "Its results will be kept in a separate folder. Its data/ and logs/ in ${CASS_DIR}"
        echo "will be DELETED on all nodes, and the run will start again from a new load."
        read -r -p "Continue? (yes/no): " ok
        [ "$ok" = "yes" ] || die "stopped. The unfinished run was not deleted"
        mv "$OUT" "${OUT}_unfinished_$(date +%Y%m%d_%H%M%S)" || die "could not move ${OUT}"
    fi
    mkdir -p "$OUT" || die "could not create ${OUT}"
    echo ""
    echo "################################################################"
    say ">>> ${SYSTEM} | ${RECORDS} records x ${SIZE} B | ${CASS_DIR} | ${EXPECTED_SHA:0:10} | table ${TABLE}"
    echo "################################################################"

    phase "start"
    fresh_start
    storage_timeline_start
    phase "load"
    load_data "$LOAD_THREADS"
    if [ "$NO_WAIT" = "yes" ]; then
    phase "right after the load (no wait)"
    collect "$OUT/throughput.txt" "${CASS_DIR}/bin/nodetool setcompactionthroughput ${COMPACTION_MBPS} && ${CASS_DIR}/bin/nodetool getcompactionthroughput" \
        || die "could not set compaction to ${COMPACTION_MBPS} MiB/s"
    if [ "$SYSTEM" = "least" ]; then
        now=$(encodings_now) && say "LEAST encodings right after the load: ${now} of $((5 * RECORDS)) ($(awk -v a="$now" -v b=$((5 * RECORDS)) 'BEGIN{printf "%.2f", 100 * a / b}')%)"
    fi
    if [ "$SYSTEM" = "elect" ]; then
        now=$(elect_coding_state) && say "ELECT right after the load: parity_files=${now% *} replica_tree_bytes=${now#* }"
    fi
    save_storage after_load
    if [ "$SYSTEM" != "elect" ]; then
        collect "$OUT/load.breakdown" "${CASS_DIR}/bin/nodetool breakdown | awk '/keyspace|ycsb/'" || die "nodetool breakdown failed"
    fi
    else
    phase "flush and wait (compaction unthrottled)"
    collect "$OUT/flush.txt" "${CASS_DIR}/bin/nodetool flush" || die "flush failed. See $OUT/flush.txt"
    collect "$OUT/throughput.txt" "${CASS_DIR}/bin/nodetool setcompactionthroughput 0" || die "could not unthrottle compaction"
    if [ "$SYSTEM" = "least" ]; then
        wait_for_encoding "$RECORDS"
        say "encoded: ${ENCODED_PCT}% of 5 per record"
        if ! awk -v a="$ENCODED_PCT" -v b="$MIN_ENCODED" 'BEGIN{exit !(a >= b)}'; then
            [ "$TEST_MODE" = "yes" ] && [ "$ENCODED_PCT" != "0.00" ] || die "only ${ENCODED_PCT}% of the encodings finished, need ${MIN_ENCODED}%"
            say "WARNING: less than ${MIN_ENCODED}% encoded (ignored in test mode)"
        fi
    fi
    wait_for_compaction
    if [ "$SYSTEM" = "elect" ]; then
        wait_for_elect_coding
        wait_for_compaction
    fi
    collect "$OUT/throughput.txt" "${CASS_DIR}/bin/nodetool setcompactionthroughput ${COMPACTION_MBPS} && ${CASS_DIR}/bin/nodetool getcompactionthroughput" \
        || die "could not set compaction back to ${COMPACTION_MBPS} MiB/s"
    save_storage after_load
    if [ "$SYSTEM" != "elect" ]; then
        collect "$OUT/load.breakdown" "${CASS_DIR}/bin/nodetool breakdown | awk '/keyspace|ycsb/'" || die "nodetool breakdown failed"
    fi
    fi
    [ "$PAUSE_AFTER_FIRST_LOAD" = "yes" ] && pause_once paused_after_first_load \
        "the first load (${SYSTEM}) is done. Check $OUT/load.log, table.cql and tablestats_after_load.txt. If you stop now, --resume will load this again."

    if [ "$LIMIT_FROM_START" = "yes" ]; then
    phase "check the memory limit (no restart)"
    before_warmup_without_restart
    else
    phase "restart with ${CACHE_GB} GB"
    if [ "$SYSTEM" = "elect" ]; then
        # Its maps go to <start folder>/data/inMemoryData/ (ECNetutils.getInMemoryDataDir)
        collect "$OUT/coldstartup_backup.txt" "${CASS_DIR}/bin/nodetool coldStartup backup" || die "coldStartup backup failed. See $OUT/coldstartup_backup.txt"
        sleep "$ELECT_COLDSTARTUP_WAIT"
        collect "$OUT/inmemory_files.txt" "ls -l ${CASS_DIR}/data/inMemoryData/ && test -s ${CASS_DIR}/data/inMemoryData/globalStripIdToECMetadataMap" \
            || die "ELECT's coldStartup backup did not write data/inMemoryData/ (see $OUT/inmemory_files.txt)"
        set_elect_run_delay
    fi
    collect "$OUT/drain.txt" "${CASS_DIR}/bin/nodetool drain" || die "drain failed. See $OUT/drain.txt"
    restart_with_limit      # ELECT: also coldStartup reload on each node
    fi
    check_running_build
    phase "warmup"
    warmup || { system_failed "$FAIL_REASON"; return 0; }
    save_and_reset_timers "$OUT/warmup"
    for w in "${WORKLOADS[@]}"; do
        [ "$w" = E ] && save_storage before_E
        phase "workload $w"
        run_workload "$w" || { system_failed "$FAIL_REASON"; return 0; }
        [ "$w" = E ] && save_storage after_E
    done
    if [ "$SYSTEM" = "elect" ] && [ "$ELECT_EXTRA_E_ONE" = "yes" ]; then
        phase "workload E_ONE"
        run_workload E_ONE || { system_failed "$FAIL_REASON"; return 0; }
    fi
    phase "scan check"
    scan_check
    phase "save results"
    save_storage end
    [ "$SYSTEM" = "elect" ] && save_elect_paths
    analyze finish "$OUT" "$SYSTEM" "${#NODES[@]}" || die "could not finish the results in ${OUT}"
    cpu_mhz_summary "${SIZE}B_${SYSTEM}" > "$OUT/cpu_mhz.txt"
    say "CPU during the workloads: $(cat "$OUT/cpu_mhz.txt")"
    storage_timeline_stop
    stop_nodes "${NODES[@]}"
    save_logs "$OUT/logs"
    phase "done"
    echo "$SYSTEM" > "$BASE/cleanup_pending"
    touch "$OUT/DONE"
    echo "between none" > "$BASE/.cpu_label"
    finish_cleanup
}

# =============================================================================
# --status: progress, read only from the result folder (changes nothing)
# =============================================================================
fmt_secs() {        # seconds -> "2h 05m" or "4m 10s"
    local s=$1
    [ "$s" -gt 0 ] 2> /dev/null || s=0
    if [ "$s" -ge 3600 ]; then printf '%dh %02dm' $((s / 3600)) $((s % 3600 / 60)); else printf '%dm %02ds' $((s / 60)) $((s % 60)); fi
}

ycsb_progress() {   # log, total ops: from YCSB's status line, written every 10 s
    local line
    line=$(grep -aoE '[0-9]+ operations; [0-9.]+ current ops/sec' "$1" 2> /dev/null | tail -1)
    [ -n "$line" ] || { echo "starting"; return 0; }
    awk -v line="$line" -v t="$2" 'BEGIN {
        split(line, f, " "); n = f[1]; r = f[3]
        printf "%d of %d (%.1f%%), %.0f ops/s", n, t, (t > 0 ? 100 * n / t : 0), r
        if (r > 0 && t > n) { s = int((t - n) / r); printf ", about %dh %02dm left", int(s / 3600), int((s % 3600) / 60) } }'
}

status_main() {     # [result folder]
    local b=${1%/} now pid state last sizes systems ops scan_ops size sys out recs
    local first lastts phase detail n total done_runs=0 all_runs=0 w wdone
    if [ -z "$b" ]; then
        b=$(ls -dt result_elect_compare_2* result_TEST_elect_compare_2* 2> /dev/null | head -1)
        [ -n "$b" ] || die "no result folder found here (run this from the YCSB folder)"
    fi
    [ -f "$b/settings.txt" ] || die "${b}/settings.txt not found"
    now=$(date +%s)
    sizes=$(sed -n 's/.* sizes=\([0-9 ]*\) systems=.*/\1/p' "$b/settings.txt")
    systems=$(sed -n 's/.* systems=\([a-z ]*\) workloads=.*/\1/p' "$b/settings.txt")
    ops=$(grep -oE '^ops=[0-9]+' "$b/settings.txt" | cut -d= -f2)
    scan_ops=$(grep -oE 'scan_ops=[0-9]+' "$b/settings.txt" | cut -d= -f2)

    pid=$(cat "$b/.pid" 2> /dev/null)
    if [ -n "$pid" ] && kill -0 "$pid" 2> /dev/null && grep -qaF "$(basename "$0")" "/proc/$pid/cmdline" 2> /dev/null; then
        state=running
    else
        state=stopped
    fi
    last=$(tail -1 "$b/progress.log" 2> /dev/null)
    first=$(head -1 "$b/progress.log" 2> /dev/null | cut -c1-19)
    echo "Results: ${b}/   started ${first}"
    if [[ "$last" == *"ALL RUNS DONE"* ]]; then
        echo "State:   FINISHED (${last:0:19})"
    elif [ "$state" = running ] && [[ "$last" == *" paused: "* ]]; then
        echo "State:   WAITING FOR YOU: press Enter twice in the script's window (paused since ${last:11:8})"
    elif [ "$state" = running ]; then
        echo "State:   running, $(fmt_secs $((now - $(date -d "$first" +%s 2> /dev/null || echo "$now")))) so far"
    else
        n=$(grep 'ERROR' "$b/progress.log" 2> /dev/null | tail -1 | cut -c21-)
        echo "State:   NOT RUNNING. Last error: ${n:-none logged (the script was stopped, killed, or the machine restarted)}"
        echo "         Continue with: bash $(basename "$0") --resume ${b}"
    fi
    echo ""
    for size in $sizes; do
        recs=$(grep -oE "^records_${size}B=[0-9]+" "$b/settings.txt" | cut -d= -f2)
        for sys in $systems; do
            all_runs=$((all_runs + 1))
            out="$b/${sys}"
            if [ -f "$out/DONE" ]; then
                done_runs=$((done_runs + 1))
                printf '  [done]  %4s B %-9s  took %s\n' "$size" "$sys" \
                    "$(fmt_secs $(( $(tail -1 "$out/timings.txt" | cut -d' ' -f1) - $(head -1 "$out/timings.txt" | cut -d' ' -f1) )))"
            elif [ -f "$out/FAILED" ]; then
                done_runs=$((done_runs + 1))
                printf '  [FAIL]  %4s B %-9s  %s\n' "$size" "$sys" "$(cat "$out/FAILED")"
            elif [ -f "$out/timings.txt" ]; then
                lastts=$(tail -1 "$out/timings.txt" | cut -d' ' -f1)
                phase=$(tail -1 "$out/timings.txt" | cut -d' ' -f2-)
                detail=""
                case "$phase" in
                    load) detail=$(ycsb_progress "$out/load.log" "$recs") ;;
                    warmup)
                        total=$(grep -oE "^warmup_${sys}=[0-9]+" "$b/settings.txt" | cut -d= -f2)
                        [ -f "$out/warmup_1.log" ] && detail=$(ycsb_progress "$out/warmup_1.log" "$total") ;;
                    "workload "*)
                        w=${phase#workload }; total=$ops; [ "$w" = E ] || [ "$w" = E_ONE ] && total=$scan_ops
                        detail=$(ycsb_progress "$out/${w}.log" "$total") ;;
                esac
                wdone=$(for w in $(sed -n 's/.* workloads=\([A-Z ]*\)$/\1/p' "$b/settings.txt"); do [ -f "$out/${w}.json" ] && printf '%s ' "$w"; done)
                [ "$state" = running ] && printf '  [now]   ' || printf '  [STOP]  '
                printf '%4s B %-9s  %s (%s in this step)%s\n' "$size" "$sys" "$phase" "$(fmt_secs $((now - lastts)))" "${wdone:+; workloads done: ${wdone}}"
                [ -z "$detail" ] || echo "                            ${detail}"
            else
                printf '  [ ]     %4s B %-9s  %s records\n' "$size" "$sys" "$recs"
            fi
        done
    done
    echo ""
    echo "Runs done: ${done_runs} of ${all_runs}"
    if [ -s "$b/cpu_mhz.txt" ]; then
        echo "CPU clock (MHz) at $(tail -1 "$b/cpu_mhz.txt" | cut -c12-19): $(tail -6 "$b/cpu_mhz.txt" | sort -k5,5 | awk '{printf "%s=%s ", $5, $6}')"
    fi
    echo "Last log line: ${last}"
}

# =============================================================================
# Main
# =============================================================================
print_settings() {
    local s
    echo "test=${TEST_MODE} sizes=${SIZES[*]} systems=${SYSTEMS[*]} workloads=${WORKLOADS[*]}"
    for s in "${SIZES[@]}"; do echo "records_${s}B=$(records_for "$s")"; done
    for s in "${SYSTEMS[@]}"; do use_system "$s"; echo "${s}: dir=${CASS_DIR} sha=${EXPECTED_SHA} table_program=${TABLE_BIN} table=${TABLE} rf=${RF} start=${START_BIN} yaml=${YAML}"; done
    for s in "${SYSTEMS[@]}"; do use_system "$s"; SIZE=${SIZES[0]}; RECORDS=$(records_for "$SIZE"); echo "warmup_${s}=$(warmup_ops)"; done
    echo "ops=${MEASURE_OPS} scan_ops=${SCAN_OPS} max_scan_length=${MAX_SCAN_LENGTH} d_distribution=latest others=uniform"
    echo "e_max_secs=${E_MAX_SECS} elect_extra_e_one=${ELECT_EXTRA_E_ONE} e_one_max_secs=${E_ONE_MAX_SECS} scan_check_timeout=${SCAN_CHECK_TIMEOUT}"
    echo "load_threads=${LOAD_THREADS} run_threads=${RUN_THREADS} scan_threads=${SCAN_THREADS} memory_gb=${CACHE_GB} heap_gb=${HEAP_GB} watch_secs=${WATCH_SECS} stall_secs=${STALL_SECS} stall_secs_e=${STALL_SECS_E} elect_run_initial_delay_min=${ELECT_RUN_INITIAL_DELAY_MIN} load_cl=ALL run_cl=QUORUM marker_byte=on values=ycsb_random"
    echo "tables=leveled_4MB_fanout10 compression=off caching=none read_repair=none compaction_mbps=${COMPACTION_MBPS} unthrottled_after_load=yes max_settle_hours=${MAX_SETTLE_HOURS}"
    echo "elect_cold_tier=${COLD_TIER_IP}:${COLD_TIER_PORT} elect_migration=off scan_check_samples=${SCAN_CHECK_SAMPLES}"
    SIZE=${SIZES[0]}; RECORDS=$(records_for "$SIZE")
    echo "elect_size_settings: $(elect_size_settings) (formulas of ELECT's scripts, ${ELECT_SSTABLE_MB} MB SSTables, fanout ${ELECT_FANOUT}) elect_coldstartup_backup_reload=yes"
    echo "max_missing_inserts_pct=${MAX_MISSING_INSERTS} min_encoded_pct=${MIN_ENCODED}"
    echo "cpu_mode=${CPU_MODE}"
    echo "commonworkload=$(md5sum < commonworkload | cut -d' ' -f1)"
    echo "limit_from_start=${LIMIT_FROM_START} no_wait=${NO_WAIT} elect_nowait_initial_delay_min=${ELECT_NOWAIT_INITIAL_DELAY_MIN} storage_timeline_secs=${STORAGE_TIMELINE_SECS}"
}
RESUME_DIR=""
SYSTEM=""
while [ $# -gt 0 ]; do
    case "$1" in
        --test)      TEST_MODE=yes ;;
        --resume)    [ -n "${2:-}" ] || die "usage: $0 [--test] --resume DIR"; RESUME_DIR=${2%/}; shift ;;
        --summarize) [ -d "${2:-}" ] || die "usage: $0 --summarize DIR"; analyze table "${2%/}"; exit $? ;;
        --status)    status_main "${2:-}"; exit $? ;;
        *) die "unknown option '$1'" ;;
    esac
    shift
done
if [ "$TEST_MODE" = "yes" ]; then
    FIXED_RECORDS=10000; MEASURE_OPS=2000; SCAN_OPS=200; WARMUP_MIN=2000
    SCAN_CHECK_SAMPLES=5; POLL_SECS=5; ELECT_CODING_STABLE_POLLS=3; WATCH_SECS=5; HEAP_SAMPLE_SECS=10; STALL_SECS=300; STALL_SECS_E=300
    RESULT_PREFIX=result_TEST_elect_compare
    echo ">>> TEST MODE: ${FIXED_RECORDS} records, ${MEASURE_OPS} ops (results are not meaningful)"
fi
check_settings "${SYSTEMS[@]}"
if [ -n "$RESUME_DIR" ]; then
    [ -f "$RESUME_DIR/settings.txt" ] || die "${RESUME_DIR}/settings.txt not found"
    LOAD_THREADS=$(grep -oE '^load_threads=[0-9]+' "$RESUME_DIR/settings.txt" | cut -d= -f2)
else
    read -r -p "Load threads [${DEFAULT_LOAD_THREADS}]: " LOAD_THREADS
    LOAD_THREADS=${LOAD_THREADS:-$DEFAULT_LOAD_THREADS}
fi
[[ "$LOAD_THREADS" =~ ^[1-9][0-9]*$ ]] || die "load threads must be a positive number"
if [ -n "$RESUME_DIR" ]; then
    # A changed build line ("<system>: dir=... sha=...") is allowed only for a system that has no
    # results in this folder yet (no DONE, no workload .json): its numbers all come from the new build.
    # Every other change still stops the resume. Accepted changes go to settings_changes.txt.
    changed=$(diff <(print_settings) "$RESUME_DIR/settings.txt" | grep -E '^[<>] ' || true)
    if [ -n "$changed" ]; then
        printf '%s
' "$changed"
        bad=$(printf '%s
' "$changed" | while read -r side line; do
            s=${line%%:*}
            if [[ " ${SYSTEMS[*]} " == *" ${s} "* ]] && [[ "$line" == "${s}: dir="* ]]                && [ ! -f "$RESUME_DIR/${s}/DONE" ] && ! ls "$RESUME_DIR/${s}"/*.json > /dev/null 2>&1; then
                continue
            fi
            printf '%s %s
' "$side" "$line"
        done)
        [ -z "$bad" ] || die "the settings changed since ${RESUME_DIR} was started (< now, > then). Mixing them would not be fair"
        { echo "== $(date '+%F %T') resume accepted a changed build of system(s) with no results yet in this folder (< now, > then):"
          printf '%s
' "$changed"; } >> "$RESUME_DIR/settings_changes.txt"
        echo "The build of a system with no results yet changed; recorded in ${RESUME_DIR}/settings_changes.txt"
    fi
fi

preflight "${SYSTEMS[@]}"

echo ""
echo "Runs, in order:"
for size in "${SIZES[@]}"; do
    for s in "${SYSTEMS[@]}"; do
        note=""
        [ -n "$RESUME_DIR" ] && [ -f "$RESUME_DIR/${s}/DONE" ] && note="  (already done, will be skipped)"
        echo "  ${s}  $(records_for "$size") records x ${size} B${note}"
    done
done
echo "Workloads: ${WORKLOADS[*]}, ${MEASURE_OPS} operations each (E: ${SCAN_OPS}, stopped after $((E_MAX_SECS / 3600)) h)"
[ "$ELECT_EXTRA_E_ONE" = "yes" ] && echo "ELECT only: E_ONE after E (E with reads at CL ONE, stopped after $((E_ONE_MAX_SECS / 3600)) h)"
echo "Threads: ${LOAD_THREADS} for the load, ${RUN_THREADS} for the warmup and workloads, ${SCAN_THREADS} for E (scan)"
echo ""
echo "This STOPS all Cassandra/ELECT processes on ${NODES[*]/#/node}, restarts and EMPTIES ELECT's cold tier"
echo "on ${COLD_TIER_IP}, and DELETES, before and after each run:"
for s in "${SYSTEMS[@]}"; do use_system "$s"; echo "  ${CASS_DIR}/data and ${CASS_DIR}/logs"; done
echo "Result folders are never deleted."
echo "CPU settings (want ${CPU_MODE}, checked again before every run):"
cpu_check || die "the CPU settings are not '${CPU_MODE}' on every machine. Nothing was changed"
read -r -p "Continue? (yes/no): " ok
[ "$ok" = "yes" ] || { echo "Aborted. Nothing was changed."; exit 1; }

SYSTEM=""
if [ -n "$RESUME_DIR" ]; then
    BASE=$RESUME_DIR
    cp "$0" "$BASE/script_resumed_$(date +%Y%m%d_%H%M%S).sh"
    say "resumed"
else
    new="${RESULT_PREFIX}_$(date +%Y%m%d_%H%M%S)"
    mkdir "$new" || die "result folder ${new} already exists"
    print_settings > "$new/settings.txt"
    cp "$0" "$new/script_used.sh"
    SYSTEM=""
    BASE=$new
    say "started"
fi
echo "Results: ${BASE}/"
echo "between none" > "$BASE/.cpu_label"
echo $$ > "$BASE/.pid"              # for --status
# Started in a subshell, so it is not a child of this script: the plain "wait" in
# stop_nodes and snapshot must not wait for it. It stops by itself when this script ends.
( cpu_sampler $$ > /dev/null 2>&1 & echo $! > "$BASE/.cpu_sampler_pid" )
trap 'storage_timeline_stop; p=$(cat "$BASE/.cpu_sampler_pid" 2> /dev/null); [ -n "$p" ] && { pkill -P "$p" 2> /dev/null; kill "$p" 2> /dev/null; }; rm -f "$BASE/.cpu_sampler_pid" "$BASE/.pid"' EXIT

for size in "${SIZES[@]}"; do
    for s in "${SYSTEMS[@]}"; do run_one "$size" "$s"; analyze table "$BASE" > /dev/null 2>&1; done
    # A failed table must not stop the next size. It can be made again with --summarize.
    analyze table "$BASE" || say "WARNING: could not make the tables. Use --summarize ${BASE} later"
done
finish_cleanup
out=$(cpu_check) || say "WARNING: the CPU settings changed at the end (see ${BASE}/cpu.txt)"
printf '== after all runs %s (want %s)\n%s\n' "$(date '+%F %T')" "$CPU_MODE" "$out" >> "$BASE/cpu.txt"
say "ALL RUNS DONE. Tables: ${BASE}/summary.txt and ${BASE}/summary.csv"
