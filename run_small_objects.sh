#!/bin/bash
# =============================================================================
# run_small_objects.sh
#
# Small object experiment: regular Cassandra vs LEAST, 60 GB of values
# (one full copy, without keys or replicas), 32 GB memory limit, ONE round.
#
# Order: 512 B, 256 B, 128 B, 64 B. At each size: cassandra, then least.
#
# Each run (one system at one size):
#   1. stop Cassandra, delete this build's data/ and logs/
#   2. start the build, create the table, check the running commit and the RF
#   3. load (CL=ALL, no memory limit); failed inserts are retried
#   4. LEAST only: wait until encoding is done; wait for compaction; save storage
#   5. drain, stop, clear the page cache, start with the 32 GB limit
#   6. read-only warmup until disk reads per operation settle
#   7. B -> D (latest) -> E (scan) -> A -> F (RMW) -> C, one after another with
#      no reload, restart or compaction/encoding wait in between
#   8. profile runs (B, A, C with Java Flight Recorder; not in the main numbers)
#   9. save results and logs, stop, delete this build's data/ and logs/
#
# Extra data (EXTRA_DATA=yes, the same for both systems), to explain the results:
#   during each workload: 5 s samples of CPU, disk, network packets, cgroup memory/CPU, pressure
#     stall times and the Java process on every node and node0, and nodetool tpstats every 60 s
#   before/after each workload: nodetool info (cache hits), gcstats, tpstats, netstats (messages);
#     after: proxyhistograms, tablehistograms (SSTables per read), tablestats
#   after the load, the warmup, each workload and at the end: bytes on disk and in the page cache
#     for each SSTable component (Data, Partitions, Rows, Filter, ...)
#
# The script can pause after the first load and after the first size (both off now;
# set PAUSE_AFTER_* below to yes to turn one on). Each pause needs Enter TWICE.
#
# Run from the YCSB folder, inside tmux:
#   bash run_small_objects.sh                     real run
#   bash run_small_objects.sh --test              tiny run of every step (512 B and 64 B)
#   bash run_small_objects.sh --resume DIR        continue after a stop (add --test for a test folder)
#   bash run_small_objects.sh --load-test SYSTEM  compare load threads (cassandra or least)
#   bash run_small_objects.sh --summarize DIR     make the tables again
#   bash run_small_objects.sh --memory-gb N       memory limit per node instead of CACHE_GB (memory sweep)
#   bash run_small_objects.sh --sizes "64 128"    only these sizes; give the same options again with --resume
#   bash run_small_objects.sh --status [DIR]      progress of the latest (or given) run;
#                                                 only reads files, safe at any time
#     every minute: watch -n 60 bash run_small_objects.sh --status
#
# Failed operations (for example, scan timeouts) do NOT stop the script. They are
# counted, shown as warnings and listed in summary.txt. It does stop if every
# operation of one type fails, a node goes down, or too many inserts are missing.
# If the script stops, it keeps that run's data and logs.
# --resume skips finished runs and starts the failed one again from a new load.
# Result folders are never deleted.
# =============================================================================

# -- Systems ------------------------------------------------------------------
SYSTEMS=(cassandra least)           # order at every size

DIR_cassandra=/mydata/baseBranch
SHA_cassandra=7163009bdbd8b5a921443f32fa01ed0a26a05379   # per-read INFO log line commented out (LEAST has none)
TABLE_BIN_cassandra=create_table_rep_compr_on
RF_cassandra=3

DIR_least=/mydata/mycassandra       # branch mycassandra
SHA_least=dba94a77c1e2a1e395dbc0c0d4118b67a4ef4813
TABLE_BIN_least=create_table_ec_compr_on
RF_least=5

# -- Workload -----------------------------------------------------------------
SIZES=(512 256 128 64)              # object sizes in bytes
DB_BYTES=60000000000                # values in one full copy: records = DB_BYTES / size
FIXED_RECORDS=0                     # 0 = use DB_BYTES (--test sets this)
MEASURE_OPS=5000000                 # B, D, A, F and C
SCAN_OPS=500000                     # E
MAX_SCAN_LENGTH=50
RUN_THREADS=8                       # warmup, B, D, A, F and C
SCAN_THREADS=2                      # E only: each scan reads many rows, so use fewer threads
DEFAULT_LOAD_THREADS=32                # Dec 3 run used 32 (8 made the 64 B loads take ~25 h each)
WORKLOADS=(B D E A F C)

# -- Warmup (same rules for both systems) ---------------------------------------
WARMUP_FIRST=20000000               # first batch
WARMUP_STEP=5000000                 # then batches of this size
WARMUP_MAX=150000000                # stop the run if not settled by this many reads
WARMUP_TOLERANCE=10                 # average of last 4 batches within this % of the 4 before ...
WARMUP_NEAR_ZERO=200                # ... or all at or below this many disk bytes per read

# -- Extra data for explaining the results (same for both systems) --------------
EXTRA_DATA=yes                      # samplers, nodetool before/after, storage and page-cache breakdown, profiles
SAMPLE_SECS=5                       # /proc and cgroup sample on every node and node0 during each workload
TPSTATS_SECS=60                     # nodetool tpstats sample on every node during each workload
PROFILE_WORKLOADS=(B A C)           # after the measured workloads: short runs with Java Flight Recorder
PROFILE_OPS=1000000                 # operations per profile run (not used for the main numbers)
JFR_SETTINGS=profile                # Java Flight Recorder settings (JDK's "profile": 10 ms CPU samples)

# -- Checks and pauses --------------------------------------------------------
MAX_MISSING_INSERTS=0.1             # % of records that may be missing after the load
MIN_ENCODED=99                      # % of 5 encodings per record needed after the load
PAUSE_AFTER_FIRST_LOAD=no
PAUSE_AFTER_FIRST_SIZE=no

# -- Load test (--load-test) ----------------------------------------------------
LOAD_TEST_THREADS=(8 32 64)
LOAD_TEST_RECORDS=5000000
LOAD_TEST_SIZE=512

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
CONF_FILES="cassandra.yaml cassandra-env.sh jvm-server.options jvm11-server.options jvm17-server.options"
RESULT_PREFIX=result_small_objects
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

ORDER = ["B", "D", "E", "A", "F", "C"]
NAMES = {"B": "95% read, 5% update", "D": "95% read latest, 5% insert",
         "E": "95% scan, 5% insert", "A": "50% read, 50% update",
         "F": "50% read, 50% read-modify-write", "C": "100% read"}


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


def nt_sections(path):
    """nodetool_extra output -> {node: {section: text}}"""
    res, node, sec = {}, None, None
    if not os.path.exists(path):
        return res
    for line in open(path):
        m = re.match(r"-- (node\d+) ", line)
        if m:
            node, sec = m[1], None
            res[node] = {}
            continue
        m = re.match(r"### (\w+)", line)
        if m and node:
            sec = m[1]
            res[node][sec] = ""
            continue
        if node and sec:
            res[node][sec] += line
    return res


def nt_total(sections, sec, pattern, group):
    """sum over nodes of one number found in a nodetool section; None if a node misses it"""
    tot = 0
    if not sections:
        return None
    for node in sections.values():
        m = re.search(pattern, node.get(sec, ""), re.M)
        if not m:
            return None
        tot += float(m[group])
    return tot


def nt_mean(sections, sec, pattern, group):
    t = nt_total(sections, sec, pattern, group)
    return None if t is None else t / len(sections)


def storage(path):
    """storage_extra output -> ({component: disk bytes}, {component: cached bytes}), all nodes together"""
    disk, cached = {}, {}
    if not os.path.exists(path):
        return disk, cached
    for line in open(path):
        m = re.match(r"disk (\S+) (?:files=\d+ )?bytes=(\d+)", line)
        if m:
            disk[m[1]] = disk.get(m[1], 0) + int(m[2])
        m = re.match(r"cached (\S+) res_bytes=(\d+)", line)
        if m:
            cached[m[1]] = cached.get(m[1], 0) + int(m[2])
    return disk, cached


INDEX_PARTS = ("Partitions.db", "Rows.db", "Index.db", "Summary.db")


def ts_ends(path):
    """first and last sample line of a sampler file -> (dict, dict), or None"""
    if not os.path.exists(path):
        return None
    rows = [ln for ln in open(path) if ln.startswith("t=")]
    if len(rows) < 2:
        return None
    parse = lambda ln: {k: float(v) for k, v in (x.split("=", 1) for x in ln.split() if "=" in x)
                        if re.fullmatch(r"-?[\d.]+", v)}
    return parse(rows[0]), parse(rows[-1])


def ts_rows(m, tsdir, nodes):
    """rows from the 5 s samples: disk busy %, client CPU %, Java CPU of the client"""
    busy = []
    for i in range(1, nodes + 1):
        e = ts_ends(os.path.join(tsdir, f"node{i}.txt"))
        if e and "d_ioms" in e[0] and "d_ioms" in e[1] and e[1]["t"] > e[0]["t"]:
            busy.append(100.0 * (e[1]["d_ioms"] - e[0]["d_ioms"]) / (1000.0 * (e[1]["t"] - e[0]["t"])))
    if len(busy) == nodes:
        m["Disk busy % (mean of nodes)"] = sum(busy) / nodes
        m["Disk busy % (busiest node)"] = max(busy)
    e = ts_ends(os.path.join(tsdir, "client.txt"))
    if e:
        cols = ("cpu_user", "cpu_nice", "cpu_sys", "cpu_idle", "cpu_iowait", "cpu_irq", "cpu_softirq", "cpu_steal")
        if all(c in e[0] and c in e[1] for c in cols):
            d = {c: e[1][c] - e[0][c] for c in cols}
            tot = sum(d.values())
            if tot > 0:
                m["Client (node0) CPU %"] = 100.0 * (tot - d["cpu_idle"] - d["cpu_iowait"]) / tot


def cache_rows(m, path, label):
    disk, cached = storage(path)
    if disk.get("Data.db"):
        m[f"Page cache: Data.db cached % ({label})"] = 100.0 * cached.get("Data.db", 0) / disk["Data.db"]
    idx = sum(disk.get(c, 0) for c in INDEX_PARTS)
    if idx:
        m[f"Page cache: index files cached % ({label})"] = 100.0 * sum(cached.get(c, 0) for c in INDEX_PARTS) / idx
    if disk.get("total"):
        m[f"Page cache: all ycsb files cached GB ({label})"] = cached.get("total", 0) / 1e9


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
               "D": ("READ", "INSERT"), "E": ("SCAN", "INSERT"), "C": ("READ",),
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

    # Per operation (all nodes together), to explain the throughput difference
    for key, label, scale in (("disk_read_sectors", "Per op: disk read bytes", 512),
                              ("disk_write_sectors", "Per op: disk written bytes", 512),
                              ("net_tx", "Per op: network bytes sent", 1),
                              ("net_txp", "Per op: network packets sent", 1),
                              ("cpu_busy", "Per op: server CPU ms (all cores)", 10),
                              ("cg_cpu_usec", "Per op: Cassandra process CPU ms", 1 / 1000)):
        d = delta(a, b, key)
        if d is not None and ops:
            m[label] = d * scale / ops
    nb, na = nt_sections(f("nt_before")), nt_sections(f("nt_after"))
    if na and nb and set(na) == set(nb):
        def dlt(sec, pat, grp):
            x, y = nt_total(nb, sec, pat, grp), nt_total(na, sec, pat, grp)
            return None if x is None or y is None else y - x
        for pool, label in (("ReadStage", "Per op: replica reads (ReadStage tasks)"),
                            ("MutationStage", "Per op: replica writes (MutationStage tasks)"),
                            ("Native-Transport-Requests", "Per op: client requests (native transport)")):
            d = dlt("tpstats", rf"^{pool}\s+\d+\s+\d+\s+(\d+)", 1)
            if d is not None and ops:
                m[label] = d / ops
        msgs = [dlt("netstats", rf"^{k} messages\s+\S+\s+\d+\s+(\d+)", 1) for k in ("Small", "Large")]
        if None not in msgs and ops:
            m["Per op: internode messages (small + large)"] = sum(msgs) / ops
        for kind, hit_pat, label in (("Key", r"Key Cache\s*:.*?(\d+) hits, (\d+) requests", "Key cache hit %"),
                                     ("Chunk", r"Chunk Cache\s*:.*?(\d+) misses, (\d+) requests", "Chunk cache hit %")):
            x, r = dlt("info", hit_pat, 1), dlt("info", hit_pat, 2)
            if x is not None and r:
                m[label] = 100.0 * (x if kind == "Key" else r - x) / r
        d = dlt("tpstats", r"^READ_REQ\s+(\d+)", 1)
        if d is not None:
            m["READ_REQ dropped"] = d
    if na:
        for k, label in (("READ_REQ", "read"), ("MUTATION_REQ", "write")):
            # columns after "Dropped": 50% 95% 99% Max of the time waiting in the queue
            for grp, q in ((1, "p50"), (3, "p99")):
                v = nt_mean(na, "tpstats", rf"^{k}\s+\d+\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)", grp)
                if v is not None:
                    m[f"Replica {label} queue wait {q} us"] = v
        gc_pat = r"^\s*([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+([\d.NaN]+)\s+([\d.]+)\s+(\d+)"
        gc_ms, gc_n, iv = nt_total(na, "gcstats", gc_pat, 3), nt_total(na, "gcstats", gc_pat, 6), nt_total(na, "gcstats", gc_pat, 1)
        if gc_ms is not None:
            m["GC time ms (all nodes)"] = gc_ms
            m["GC collections (all nodes)"] = gc_n
            if iv:
                m["GC time % of wall time"] = 100.0 * gc_ms / iv
        for pct in ("50%", "99%"):
            v = nt_mean(na, "tablehistograms", rf"^{pct}\s+\S+\s+\S+\s+([\d.]+)", 1)
            if v is not None:
                m[f"SSTables per read {pct[:-1]}th pct"] = v
    cache_rows(m, f("storage"), "after")
    ts_rows(m, f("ts"), nodes)
    sz = re.search(r"size_(\d+)", outdir)
    if sz and m.get("Per op: disk read bytes") is not None:
        m["Per op: disk read bytes / object size"] = m["Per op: disk read bytes"] / int(sz[1])

    tm = timers(f("breakdown"))
    if not tm:
        errors.append("no ycsb timers in the breakdown output")
    for k in ("CoordinatorReadTotal", "CoordinatorWriteTotal", "ReadCommandReplica", "WriteCommandReplica",
              "SStableRead", "MemtableRead"):
        if k in tm:
            m[f"{k} us"] = tm[k][0]
    # Server time per client operation, all nodes together (average x count / operations): where it goes
    if ops:
        tot = {k: tm[k][0] * tm[k][1] / ops for k in ("ReadCommandReplica", "SStableRead", "MemtableRead",
                                                       "CoordinatorReadTotal", "WriteCommandReplica") if k in tm}
        for k, v in tot.items():
            m[f"Per op: {k} total us"] = v
        if all(k in tot for k in ("ReadCommandReplica", "SStableRead", "MemtableRead")):
            m["Per op: replica read time outside SSTable/memtable reads us"] = \
                tot["ReadCommandReplica"] - tot["SStableRead"] - tot["MemtableRead"]
        if "ReadCommandReplica" in tm and "CoordinatorReadTotal" in tm and tm["CoordinatorReadTotal"][1]:
            m["Replica reads per coordinator read"] = tm["ReadCommandReplica"][1] / tm["CoordinatorReadTotal"][1]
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


def finish(outdir, system, nodes, records=None):
    nodes = int(nodes)
    res = {w: json.load(open(os.path.join(outdir, f"{w}.json"))) for w in ORDER}
    out = {"system": system, "warnings": [], "metrics": {}}
    for tag, label in (("after_load", "after load"), ("end", "at the end")):
        v = live_bytes(os.path.join(outdir, f"tablestats_{tag}.txt"))
        if len(v) != nodes:
            sys.exit(f"storage numbers missing in tablestats_{tag}.txt")
        out["metrics"][f"Storage per node {label} GB"] = sum(v) / nodes / 1e9
        out["metrics"][f"Storage total {label} GB"] = sum(v) / 1e9
    out["metrics"]["Failed requests, all workloads"] = sum(r["metrics"]["Failed requests"] for r in res.values())
    if records:
        disk, _ = storage(os.path.join(outdir, "storage_after_load.txt"))
        for c in ("Data.db", "Partitions.db", "Rows.db", "Filter.db", "total"):
            if c in disk:
                out["metrics"][f"Disk bytes per object after load: {c} (all replicas)"] = disk[c] / int(records)
    cache_rows(out["metrics"], os.path.join(outdir, "warmup.storage"), "after warmup")
    load = open(os.path.join(outdir, "load.log")).read()
    out["metrics"]["Load inserts/s"] = float(re.findall(r"\[OVERALL\], Throughput\(ops/sec\), ([0-9.Ee+]+)", load)[-1])
    if system == "least":
        writes = sum(r["metrics"]["Writes"] for r in res.values())
        enc = sum(r["metrics"]["Encodings recorded"] for r in res.values())
        pct = 100.0 * enc / (5 * writes) if writes else 0.0
        out["metrics"]["Encodings recorded, % of 5 per write"] = pct
        if pct < 99:
            out["warnings"].append(f"only {pct:.2f}% of 5 encodings per write were recorded over all six workloads")
    json.dump(out, open(os.path.join(outdir, "run.json"), "w"), indent=1)
    for k, v in out["metrics"].items():
        print(f"  {k}: {v:,.2f}")
    for x in out["warnings"]:
        print(f"  WARNING: {x}")


def table(base):
    sizes = sorted((int(os.path.basename(d)[5:]) for d in glob.glob(os.path.join(base, "size_*"))), reverse=True)
    systems = ("cassandra", "least")
    data, notes, rows = {}, [], []
    for size in sizes:
        for s in systems:
            d = os.path.join(base, f"size_{size}", s)
            if not os.path.exists(os.path.join(d, "DONE")):
                notes.append(f"NOT FINISHED: {size} B {s}")
                continue
            r = json.load(open(os.path.join(d, "run.json")))
            data[size, s, "run"] = r["metrics"]
            notes += [f"WARNING ({size} B {s}): {x}" for x in r["warnings"]]
            for w in ORDER:
                j = json.load(open(os.path.join(d, f"{w}.json")))
                data[size, s, w] = j["metrics"]
                notes += [f"WARNING ({size} B {s} {w}): {x}" for x in j["warnings"]]
    fmt = lambda x: "-" if x is None else f"{x:,.3f}" if isinstance(x, float) else f"{x:,}"
    lines = ["=== Small objects: Cassandra vs LEAST (change = LEAST relative to Cassandra) ==="]
    for part in ORDER + ["run"]:
        lines += ["", "#### " + ("Load and storage" if part == "run" else f"Workload {part}: {NAMES[part]}")]
        for size in sizes:
            c, l = data.get((size, "cassandra", part)), data.get((size, "least", part))
            if not c and not l:
                continue
            c, l = c or {}, l or {}
            lines.append(f"{str(size) + ' B':42s}{'cassandra':>16s}{'least':>16s}{'change':>10s}")
            for k in list(c) + [k for k in l if k not in c]:
                x, y = c.get(k), l.get(k)
                ch = f"{(y - x) / x * 100:+.1f}%" if x and y is not None else "-"
                lines.append(f"  {k:40s}{fmt(x):>16s}{fmt(y):>16s}{ch:>10s}")
                for s, v in (("cassandra", x), ("least", y)):
                    if v is not None:
                        rows.append((size, s, part, k, v))
    lines += ["", "Throughput: higher is better. Latency: lower is better.",
              "One round: small differences may just be normal variation.",
              "Throughput includes failed operations; successful ops/s does not (not shown for F).",
              "Failed operations are left out of their own latency numbers, so check the failures too.",
              "READ-MODIFY-WRITE latency can include requests that failed.",
              "E uses its own thread count (scan_threads in settings.txt).",
              "F does 2 requests for each RMW, so do not compare its throughput with the other workloads.",
              "Workloads run one after another on the same data, so compare systems within a workload.",
              "Load uses CL=ALL: 3 acknowledgments for Cassandra, 5 for LEAST. It is not a fair insert test.",
              "Encoding runs in the background. Its count for one workload can include work from the one before.",
              "Per op rows: totals over all nodes divided by the workload's operations (E: scans).",
              "Per op <timer> total us: the timer's average x count over all nodes / operations (server time per op).",
              "Replica read time outside SSTable/memtable reads: replica time not spent reading data (queueing,",
              "  digest work, merging, serialization, logging). Disk busy %: share of time the data disk had I/O.",
              "Client (node0) CPU %: if near 100, the client limits the throughput, not the servers.",
              "Replica queue wait, SSTables per read and GC are from nodetool right after the workload.",
              "Raw data per workload: <w>.ts/ (5 s samples, tpstats every 60 s), <w>.nt_before/after, <w>.storage.",
              "profile/: extra B, A, C runs with Java Flight Recorder after the measured workloads (not in these tables)."]
    text = "\n".join(lines + notes) + "\n"
    open(os.path.join(base, "summary.txt"), "w").write(text)
    with open(os.path.join(base, "summary.csv"), "w", newline="") as fh:
        wr = csv.writer(fh)
        wr.writerow(("size_bytes", "system", "workload", "metric", "value"))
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
}
records_for() { if [ "$FIXED_RECORDS" -gt 0 ]; then echo "$FIXED_RECORDS"; else echo $((DB_BYTES / $1)); fi; }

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
    [ -x "$YCSB" ] && [ -f commonworkload ] || die "run this from the YCSB folder"
    [[ "$RUN_THREADS" =~ ^[1-9][0-9]*$ && "$SCAN_THREADS" =~ ^[1-9][0-9]*$ ]] || die "RUN_THREADS and SCAN_THREADS must be positive numbers"
    # YCSB reads recordcount (load), insertcount and operationcount as a 32-bit int.
    local size n max=2147483647
    for size in "${SIZES[@]}"; do
        n=$(( $(records_for "$size") + MEASURE_OPS ))
        [ "$n" -le "$max" ] || die "${size} B: $(records_for "$size") records + ${MEASURE_OPS} operations = ${n} is more than YCSB can count (${max}, a 32-bit int). Use a larger size or a smaller DB_BYTES"
    done
    [ "$LOAD_TEST_RECORDS" -le "$max" ] && [ "$WARMUP_MAX" -le "$max" ] || die "LOAD_TEST_RECORDS and WARMUP_MAX must be at most ${max} (YCSB counts with a 32-bit int)"
    grep -qE '^[[:space:]]*fieldcount=1[[:space:]]*$' commonworkload || die "commonworkload must have fieldcount=1"
    grep -qE '^[[:space:]]*valuepool\.file' commonworkload && die "commonworkload sets valuepool.file, so fieldlength would be ignored"
    command -v python3 > /dev/null || die "python3 missing on this node"
    return 0
}

preflight() {       # systems to check
    local node bad=0 args=() s
    for s in "$@"; do use_system "$s"; args+=("$s" "$CASS_DIR" "$EXPECTED_SHA"); done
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
    name=$1; dir=$2; sha=$3; shift 3
    dirs+=("$dir")
    [ -x "$dir/bin/cassandra" ] || { fail "$dir/bin/cassandra not found"; continue; }
    ls "$dir"/build/apache-cassandra*.jar > /dev/null 2>&1 || fail "$dir is not built (no jar in build/)"
    head=$(git -C "$dir" rev-parse HEAD 2>&1)
    [ "$head" = "$sha" ] || fail "$dir is at '$head', expected $sha"
    dirty=$(git -C "$dir" status --porcelain --untracked-files=no -- src 2>&1)
    [ -z "$dirty" ] || fail "$dir has local changes under src/ (or git failed): $dirty"
    [ -L "$dir/data" ] && fail "$dir/data is a symlink"
    [ -L "$dir/logs" ] && fail "$dir/logs is a symlink"
    grep -nE '^(data_file_directories|local_system_data_file_directory|commitlog_directory|saved_caches_directory|hints_directory|cdc_raw_directory):' "$dir/conf/cassandra.yaml" \
        && fail "$dir/conf/cassandra.yaml sets the paths above, so the builds could share data"
    norm "$dir/conf/cassandra.yaml" | grep -qE "^listen_address:[[:space:]]*[\"']?${myip}[\"']?([[:space:]]+#.*)?\$" \
        || fail "$dir/conf/cassandra.yaml does not have listen_address: $myip"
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
if [ "$count" = 2 ] && [ "$rc" = 0 ]; then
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

# Check the code that is actually running ("-dirty" from config edits is fine).
check_running_build() {
    local node sha
    for node in "${NODES[@]}"; do
        sha=$(remote "$node" "${CASS_DIR}/bin/nodetool version -v 2>/dev/null | awk '/GitSHA/{print \$NF}'")
        echo "node${node} GitSHA=${sha}" >> "${OUT}/running_build.txt"
        [ "${sha%-dirty}" = "$EXPECTED_SHA" ] || \
            die "node${node} runs '${sha}', expected ${EXPECTED_SHA}. Rebuild ${CASS_DIR} with: ant clean && ant"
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
    if remote 1 "${CASS_DIR}/bin/cqlsh $(node_ip 1) -e 'DESCRIBE KEYSPACE ycsb'" > "${OUT}/table.cql" 2>&1 && grep -q 'CREATE TABLE' "${OUT}/table.cql"; then
        grep -qE "'chunk_length_in_kb': *'16'" "${OUT}/table.cql" || say "WARNING: the table's block size is not 16 KB (see ${OUT}/table.cql). The warmup size was planned for 16 KB"
    else
        say "WARNING: cqlsh could not save the table settings (see ${OUT}/table.cql)"
    fi
    for node in "${NODES[@]}"; do
        mkdir -p "${OUT}/config/node${node}"
        for c in $CONF_FILES ECConfig.yaml; do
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
    for node in "${NODES[@]}"; do
        remote "$node" "cd ${CASS_DIR} && mkdir -p logs && bin/cassandra > /dev/null 2>&1"
        wait_un "$node"
    done
    wait_cluster_ready
    check_running_build
    "${BIN_DIR}/${TABLE_BIN}" > "${OUT}/create_table.log" 2>&1 < /dev/null || die "create table failed. See ${OUT}/create_table.log"
    check_rf
    save_table_and_configs
}

# One node at a time, page cache cleared, 32 GB limit.
restart_with_limit() {
    local node bytes=$((CACHE_GB * 1024 * 1024 * 1024))
    for node in "${NODES[@]}"; do
        stop_nodes "$node"
        remote "$node" "cd ${CASS_DIR} && mkdir -p logs && \
            echo ${bytes} | sudo tee ${CGROUP}/memory.max > /dev/null && \
            echo \$\$ | sudo tee ${CGROUP}/cgroup.procs > /dev/null && \
            vmtouch -e data/ > /dev/null 2>&1 && \
            bin/cassandra > /dev/null 2>&1" || die "could not restart node${node} with the ${CACHE_GB} GB limit"
        wait_un "$node"
        [ "$(remote "$node" "cat ${CGROUP}/memory.max")" = "$bytes" ] || die "node${node}: memory.max is not ${bytes}"
        remote "$node" "for p in \$(pgrep -f '[C]assandraDaemon'); do grep -qF '/${CGROUP##*/}' /proc/\$p/cgroup && exit 0; done; exit 1" \
            || die "node${node}: Cassandra is not inside the ${CGROUP##*/} cgroup"
    done
    wait_cluster_ready
}

wait_for_compaction() {
    local needed=3 node stable prev pending hist failures
    if [ "$TEST_MODE" = "yes" ]; then
        echo "--- TEST MODE: skipping the compaction wait, waiting ${TEST_WAIT_SECS}s ---"
        sleep "$TEST_WAIT_SECS"
        return 0
    fi
    for node in "${NODES[@]}"; do
        stable=0; prev=-1; failures=0
        while [ "$stable" -lt "$needed" ]; do
            pending=$(remote "$node" "${CASS_DIR}/bin/nodetool compactionstats 2>/dev/null | awk '/pending tasks/{print \$NF}'")
            hist=$(remote "$node" "${CASS_DIR}/bin/nodetool compactionhistory 2>/dev/null | awk '\$2==\"ycsb\"' | wc -l")
            if [[ "$pending" =~ ^[0-9]+$ ]]; then failures=0; else failures=$((failures + 1)); fi
            [ "$failures" -ge 10 ] && die "cannot read compactionstats on node${node}"
            if [ "$pending" = "0" ] && [ "$hist" = "$prev" ]; then stable=$((stable + 1)); else stable=0; fi
            prev="$hist"
            echo "  node${node}: pending=${pending:-?} ycsb_compactions=${hist} stable=${stable}/${needed}"
            [ "$stable" -lt "$needed" ] && sleep "$POLL_SECS"
        done
    done
    return 0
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
line="$line net_rxp=$(cat /sys/class/net/$nic/statistics/rx_packets) net_txp=$(cat /sys/class/net/$nic/statistics/tx_packets)"
line="$line $(sudo -n cat $cgroup/cpu.stat | awk '/^usage_usec /{printf "cg_cpu_usec=%s", $2}')"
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
    collect "$1.breakdown" "o=\$(${nt} breakdown) && echo \"\$o\" | awk '/keyspace|ycsb/' && ${nt} breakdown --reset > /dev/null" \
        || die "could not save and reset the timers. See $1.breakdown"
    if [ "$SYSTEM" = "least" ]; then
        collect "$1.ecreadstats" "o=\$(${nt} ecreadstats) && echo \"\$o\" && ${nt} ecreadstats --reset > /dev/null" \
            || die "could not save and reset ecreadstats. See $1.ecreadstats"
    fi
}

# =============================================================================
# Extra data (EXTRA_DATA=yes): same collection for both systems
# =============================================================================
# Sampler: one key=value line every SAMPLE_SECS (CPU, disk, network packets, cgroup memory and
# CPU, pressure stall times, Java process CPU/threads/RSS) and, on the servers, nodetool tpstats
# every TPSTATS_SECS. It only reads /proc and /sys files, so it costs almost nothing.
sampler_body() {
    cat << 'EOF'
#!/bin/bash
# so_sampler.sh interval outfile java_pattern cgroup_or_- disk_or_- ip tpstats_secs tpstats_out nodetool_or_-
iv=$1; out=$2; pat=$3; cg=$4; dev=$5; addr=$6; tps=$7; tpout=$8; nt=$9
nic=$(ip -o -4 addr show | awk -v a="$addr/" 'index($4, a) == 1 {print $2; exit}')
ns=/sys/class/net/$nic/statistics
rd() { cat "$1" 2> /dev/null || sudo -n cat "$1" 2> /dev/null; }
last_tp=0
while :; do
    now=$(date +%s.%N)
    l="t=$now"
    l="$l $(awk '/^cpu /{printf "cpu_user=%s cpu_nice=%s cpu_sys=%s cpu_idle=%s cpu_iowait=%s cpu_irq=%s cpu_softirq=%s cpu_steal=%s", $2, $3, $4, $5, $6, $7, $8, $9}
                 /^ctxt /{printf " ctxt=%s", $2} /^procs_running /{printf " procs_running=%s", $2}
                 /^procs_blocked /{printf " procs_blocked=%s", $2}' /proc/stat)"
    [ "$dev" != - ] && l="$l $(awk -v d="$dev" '$3 == d {printf "d_reads=%s d_rsect=%s d_rms=%s d_writes=%s d_wsect=%s d_wms=%s d_inflight=%s d_ioms=%s", $4, $6, $7, $8, $10, $11, $12, $13}' /proc/diskstats)"
    l="$l n_rxb=$(cat $ns/rx_bytes) n_rxp=$(cat $ns/rx_packets) n_txb=$(cat $ns/tx_bytes) n_txp=$(cat $ns/tx_packets)"
    if [ "$cg" != - ]; then
        l="$l $(rd $cg/memory.stat | awk '/^(file|anon|active_file|inactive_file|workingset_refault_file|workingset_activate_file|pgmajfault|pgfault) /{printf "cg_%s=%s ", $1, $2}')"
        l="$l cg_mem_current=$(rd $cg/memory.current) $(rd $cg/cpu.stat | awk '/^usage_usec /{printf "cg_cpu_usec=%s", $2}')"
        for r in cpu memory io; do
            l="$l $(rd $cg/$r.pressure | awk -v r=$r '{split($5, a, "="); printf "psi_%s_%s_us=%s ", r, $1, a[2]}')"
        done
    fi
    pid=$(pgrep -f "$pat" | head -1)
    if [ -n "$pid" ] && s=$(cat /proc/$pid/stat 2> /dev/null); then
        s=${s##*) }; set -- $s
        l="$l jvm_utime=${12} jvm_stime=${13} jvm_threads=${18} jvm_rss_kb=$(awk '/^VmRSS:/{print $2}' /proc/$pid/status)"
        l="$l $(awk '/^(voluntary|nonvoluntary)_ctxt_switches:/{sub(":", "", $1); printf "jvm_main_%s=%s ", $1, $2}' /proc/$pid/status)"
    fi
    echo "$l" >> "$out"
    t=${now%.*}
    if [ "$nt" != - ] && [ "$tps" -gt 0 ] && [ $((t - last_tp)) -ge "$tps" ]; then
        last_tp=$t
        ( o=$("$nt" tpstats 2>&1); printf '=== t=%s\n%s\n' "$t" "$o" >> "$tpout" ) &
    fi
    sleep "$iv"
done
EOF
}

# Storage and page-cache breakdown of the ycsb data by SSTable component (Data, Partitions, Rows,
# Filter, ...): files, bytes on disk, and bytes in the page cache (fincore). It shows how much of
# each object is value and how much is per-row overhead, and how much of each part is cached.
storage_body() {
    cat << 'EOF'
#!/bin/bash
# so_storage.sh cassandra_dir
cd "$1/data/data/ycsb" 2> /dev/null || { echo "no ycsb data in $1"; exit 0; }
find . -path '*/snapshots' -prune -o -path '*/backups' -prune -o -name '*.db' -printf '%s %f\n' \
    | awk '{n = split($2, a, "-"); c = a[n]; s[c] += $1; k[c]++; t += $1}
           END {for (c in s) printf "disk %s files=%d bytes=%d\n", c, k[c], s[c]; printf "disk total bytes=%d\n", t}' | sort
find . -path '*/snapshots' -prune -o -path '*/backups' -prune -o -name '*.db' -print0 \
    | xargs -0 -r fincore --bytes --noheadings --output RES,FILE 2> /dev/null \
    | awk '{n = split($2, a, "-"); c = a[n]; r[c] += $1; t += $1}
           END {for (c in r) printf "cached %s res_bytes=%d\n", c, r[c]; printf "cached total res_bytes=%d\n", t}' | sort
EOF
}

deploy_helpers() {   # copies the two helpers to every node and node0
    local node
    [ "$EXTRA_DATA" = "yes" ] || return 0
    sampler_body > "$BASE/.so_sampler.sh"
    for node in "${NODES[@]}"; do
        { sampler_body; } | ssh "${SSH_USER}@$(node_ip "$node")" "cat > /tmp/so_sampler.sh" \
            && storage_body | ssh "${SSH_USER}@$(node_ip "$node")" "cat > /tmp/so_storage.sh" \
            || say "WARNING: could not copy the data helpers to node${node}"
    done
}

samplers_start() {
    local node
    [ "$EXTRA_DATA" = "yes" ] || return 0
    samplers_kill
    for node in "${NODES[@]}"; do
        remote "$node" "rm -f /tmp/so_ts.txt /tmp/so_tp.txt; nohup bash /tmp/so_sampler.sh ${SAMPLE_SECS} /tmp/so_ts.txt '[C]assandraDaemon' ${CGROUP} ${DATA_DEV} $(node_ip "$node") ${TPSTATS_SECS} /tmp/so_tp.txt ${CASS_DIR}/bin/nodetool > /dev/null 2>&1 < /dev/null &" \
            || say "WARNING: could not start the sampler on node${node}"
    done
    rm -f "$BASE/.so_client_ts.txt"
    # node0 (the YCSB client): is the client the bottleneck?
    ( nohup bash "$BASE/.so_sampler.sh" "$SAMPLE_SECS" "$BASE/.so_client_ts.txt" '[s]ite.ycsb.Client' - - 10.10.1.1 0 - - > /dev/null 2>&1 < /dev/null & echo $! > "$BASE/.so_client_pid" )
}

samplers_kill() {   # the pattern has [s] so that pkill does not match its own command line
    local node p
    for node in "${NODES[@]}"; do timeout 20 ssh -n "${SSH_USER}@$(node_ip "$node")" "pkill -f '[s]o_sampler.sh'" > /dev/null 2>&1; done
    p=$(cat "$BASE/.so_client_pid" 2> /dev/null) && [ -n "$p" ] && kill "$p" 2> /dev/null
    rm -f "$BASE/.so_client_pid"
}

samplers_stop() {   # output prefix: writes <prefix>.ts/node<N>.txt, tpstats_node<N>.txt and client.txt
    local node
    [ "$EXTRA_DATA" = "yes" ] || return 0
    samplers_kill
    mkdir -p "$1.ts"
    for node in "${NODES[@]}"; do
        remote "$node" "cat /tmp/so_ts.txt" > "$1.ts/node${node}.txt" 2> /dev/null || say "WARNING: no samples from node${node}"
        remote "$node" "cat /tmp/so_tp.txt 2> /dev/null; rm -f /tmp/so_ts.txt /tmp/so_tp.txt" > "$1.ts/tpstats_node${node}.txt" 2> /dev/null
    done
    mv "$BASE/.so_client_ts.txt" "$1.ts/client.txt" 2> /dev/null
}

# nodetool before/after a workload. gcstats reports the time since its last call, so the "after"
# numbers cover exactly the workload. Cache and message counters are totals: use after - before.
nodetool_extra() {  # output prefix, before|after
    [ "$EXTRA_DATA" = "yes" ] || return 0
    local nt="${CASS_DIR}/bin/nodetool" cmds="info gcstats tpstats netstats"
    [ "$2" = "after" ] && cmds="$cmds proxyhistograms tablehistograms tablestats"
    collect "$1.nt_$2" "for c in ${cmds}; do echo \"### \$c\"; case \$c in
            tablehistograms) ${nt} tablehistograms ycsb usertable ;;
            tablestats) ${nt} tablestats ycsb.usertable ;;
            *) ${nt} \$c ;; esac; done" || say "WARNING: some nodetool output is missing in $1.nt_$2"
}

storage_extra() {   # output file
    [ "$EXTRA_DATA" = "yes" ] || return 0
    collect "$1" "bash /tmp/so_storage.sh ${CASS_DIR}" || say "WARNING: storage breakdown incomplete in $1"
}

# After the measured workloads: short runs with Java Flight Recorder on every node, for where the
# time goes (CPU samples, locks, thread parking, socket and file I/O, allocation). These runs are
# NOT used for the main numbers, so the recorder cannot change them.
profile_runs() {
    local w p node pid_cmd="pid=\$(pgrep -f '[C]assandraDaemon' | head -1) && [ -n \"\$pid\" ]"
    [ "$EXTRA_DATA" = "yes" ] && [ "${#PROFILE_WORKLOADS[@]}" -gt 0 ] || return 0
    mkdir -p "$OUT/profile"
    for w in "${PROFILE_WORKLOADS[@]}"; do
        phase "profile $w (Java Flight Recorder, not in the main numbers)"
        p="$OUT/profile/$w"
        collect "${p}.jfr_start" "${pid_cmd} && jcmd \$pid JFR.start name=so settings=${JFR_SETTINGS}" \
            || { say "WARNING: could not start Java Flight Recorder for profile $w (see ${p}.jfr_start)"; continue; }
        save_and_reset_timers "${p}.before" > /dev/null 2>&1
        workload_args "$w" "$PROFILE_OPS"
        samplers_start
        snapshot "${p}.before"
        ycsb run -threads "$WL_THREADS" "${WL_ARGS[@]}" > "${p}.log" 2>&1 || say "WARNING: profile run $w failed (see ${p}.log)"
        snapshot "${p}.after"
        samplers_stop "$p"
        save_and_reset_timers "$p"
        collect "${p}.jfr_stop" "${pid_cmd} && jcmd \$pid JFR.dump name=so filename=/tmp/so_${w}.jfr && jcmd \$pid JFR.stop name=so" \
            || say "WARNING: could not save the Java Flight Recorder file for profile $w"
        for node in "${NODES[@]}"; do
            remote "$node" "gzip -c /tmp/so_${w}.jfr && rm -f /tmp/so_${w}.jfr" > "${p}.node${node}.jfr.gz" 2> /dev/null \
                || { rm -f "${p}.node${node}.jfr.gz"; say "WARNING: no Java Flight Recorder file from node${node} for $w"; }
        done
    done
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
        -p recordcount="$RECORDS" -p fieldlength="$SIZE" -p cassandra.isEC=true \
        -p cassandra.writeconsistencylevel=ALL -p cassandra.readconsistencylevel=ALL \
        -p measurementtype=hdrhistogram > "${OUT}/load.log" 2>&1 || die "load failed. See ${OUT}/load.log"
    check_hdr "${OUT}/load.log" INSERT "$RECORDS" "$MAX_MISSING_INSERTS"
    say "load done: $(awk -F', ' '/^\[OVERALL\], Throughput/{printf "%.0f", $3}' "${OUT}/load.log") inserts/s"
}

warmup_batch() {    # batch number, reads -> sets DISK_PER_READ
    local p="${OUT}/warmup_$1"
    snapshot "${p}.before"
    ycsb run -threads "$RUN_THREADS" \
        -p operationcount="$2" -p recordcount="$RECORDS" -p fieldlength="$SIZE" -p cassandra.isEC=true \
        -p readproportion=1.0 -p updateproportion=0 -p insertproportion=0 -p scanproportion=0 -p readmodifywriteproportion=0 \
        -p requestdistribution=uniform \
        -p cassandra.writeconsistencylevel=QUORUM -p cassandra.readconsistencylevel=QUORUM \
        -p measurementtype=hdrhistogram > "${p}.log" 2>&1 || die "warmup failed. See ${p}.log"
    snapshot "${p}.after"
    check_hdr "${p}.log" READ "$2" 100
    check_nodes_up "warmup batch $1"
    DISK_PER_READ=$(analyze disk_per_op "${p}.before" "${p}.after" "$2") || die "could not read the disk counters for the warmup"
    echo "$1 $2 ${DISK_PER_READ}" >> "${OUT}/warmup.txt"
    say "  warmup batch $1: $2 reads, ${DISK_PER_READ} disk bytes per read"
}

warmup() {
    local total=$WARMUP_FIRST n=1 rates=()
    echo "# batch reads disk_bytes_per_read" > "${OUT}/warmup.txt"
    warmup_batch 1 "$WARMUP_FIRST"
    while true; do
        if [ $((total + WARMUP_STEP)) -gt "$WARMUP_MAX" ]; then
            [ "$TEST_MODE" = "yes" ] && { say "WARNING: disk reads did not settle (ignored in test mode)"; return 0; }
            die "disk reads did not settle after ${total} warmup reads (see ${OUT}/warmup.txt). No workloads were run"
        fi
        n=$((n + 1)); total=$((total + WARMUP_STEP))
        warmup_batch "$n" "$WARMUP_STEP"
        rates+=("$DISK_PER_READ")
        [ "${#rates[@]}" -lt 8 ] && continue
        if printf '%s\n' "${rates[@]: -8}" | awk -v tol="$WARMUP_TOLERANCE" -v zero="$WARMUP_NEAR_ZERO" '
                {v[NR] = $1; if ($1 > max) max = $1}
                END {for (i = 1; i <= 4; i++) {a += v[i]; b += v[i+4]}; a /= 4; b /= 4
                     hi = (a > b ? a : b)
                     exit !(max <= zero || (a > b ? a - b : b - a) * 100 <= tol * hi)}'; then
            say "warmup settled after ${total} reads"
            return 0
        fi
    done
}

workload_args() {   # workload [ops]: sets WL_THREADS, WL_OPS and WL_ARGS (the YCSB -p options)
    local w=$1 ops=${2:-$MEASURE_OPS} threads=$RUN_THREADS mix dist=uniform extra=()
    local rc_total=$RECORDS
    case "$w" in        # read update insert scan rmw
        B) mix=(0.95 0.05 0 0 0) ;;
        D) mix=(0.95 0 0.05 0 0); dist=latest ;;
        # E inserts after every key D could have used, and scans start at the loaded keys.
        E) mix=(0 0 0.05 0.95 0); ops=${2:-$SCAN_OPS}; threads=$SCAN_THREADS
           rc_total=$((RECORDS + MEASURE_OPS)); extra=(-p insertcount="$RECORDS") ;;
        A) mix=(0.5 0.5 0 0 0) ;;
        F) mix=(0.5 0 0 0 0.5) ;;
        C) mix=(1.0 0 0 0 0) ;;
        *) die "unknown workload $w" ;;
    esac
    WL_THREADS=$threads
    WL_OPS=$ops
    WL_ARGS=(-p operationcount="$ops" -p recordcount="$rc_total" "${extra[@]}" -p fieldlength="$SIZE" -p cassandra.isEC=true
        -p readproportion="${mix[0]}" -p updateproportion="${mix[1]}" -p insertproportion="${mix[2]}"
        -p scanproportion="${mix[3]}" -p readmodifywriteproportion="${mix[4]}"
        -p requestdistribution="$dist" -p maxscanlength="$MAX_SCAN_LENGTH" -p scanlengthdistribution=uniform
        -p cassandra.writeconsistencylevel=QUORUM -p cassandra.readconsistencylevel=QUORUM)
}

run_workload() {    # B D E A F or C
    local w=$1 p="${OUT}/$1"
    workload_args "$w"
    collect_compaction "${p}.compaction_before"
    nodetool_extra "$p" before
    snapshot "${p}.before"
    samplers_start
    ycsb run -threads "$WL_THREADS" "${WL_ARGS[@]}" \
        -p measurementtype=raw -p measurement.raw.output_file="${p}.scr" > "${p}.log" 2>&1 \
        || { samplers_kill; die "workload $w failed. See ${p}.log"; }
    snapshot "${p}.after"
    samplers_stop "$p"
    check_nodes_up "workload $w"
    save_and_reset_timers "$p"
    collect "${p}.tpstats" "${CASS_DIR}/bin/nodetool tpstats; ${CASS_DIR}/bin/nodetool compactionstats" || say "WARNING: could not save tpstats after $w"
    collect_compaction "${p}.compaction_after"
    nodetool_extra "$p" after
    storage_extra "${p}.storage"
    analyze workload "$OUT" "$SYSTEM" "$w" "$WL_OPS" "${#NODES[@]}" || die "workload $w cannot be used (see above)"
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


# =============================================================================
# One run: one system at one size
# =============================================================================
run_one() {
    local w ok
    SIZE=$1
    use_system "$2"
    OUT="$BASE/size_${SIZE}/${SYSTEM}"
    RECORDS=$(records_for "$SIZE")
    if [ -f "$OUT/DONE" ]; then say "skipping ${SIZE} B ${SYSTEM}: already done"; return 0; fi
    cpu_check_logged "before ${SIZE} B ${SYSTEM}"
    finish_cleanup
    if [ -d "$OUT" ]; then
        echo ""
        echo "${SIZE} B ${SYSTEM} did not finish last time. Saving its server logs first."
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
    say ">>> ${SIZE} B | ${SYSTEM} | ${RECORDS} records | ${CASS_DIR} | ${EXPECTED_SHA:0:10}"
    echo "################################################################"

    phase "start"
    fresh_start
    deploy_helpers
    phase "load"
    load_data "$LOAD_THREADS"
    if [ "$SYSTEM" = "least" ]; then
        phase "wait for encoding"
        wait_for_encoding "$RECORDS"
        say "encoded: ${ENCODED_PCT}% of 5 per record"
        if ! awk -v a="$ENCODED_PCT" -v b="$MIN_ENCODED" 'BEGIN{exit !(a >= b)}'; then
            [ "$TEST_MODE" = "yes" ] && [ "$ENCODED_PCT" != "0.00" ] || die "only ${ENCODED_PCT}% of the encodings finished, need ${MIN_ENCODED}%"
            say "WARNING: less than ${MIN_ENCODED}% encoded (ignored in test mode)"
        fi
    fi
    phase "flush and wait for compaction"
    collect "$OUT/flush.txt" "${CASS_DIR}/bin/nodetool flush" || die "flush failed. See $OUT/flush.txt"
    wait_for_compaction
    collect "$OUT/tablestats_after_load.txt" "${CASS_DIR}/bin/nodetool tablestats ycsb.usertable" || die "tablestats failed"
    collect "$OUT/load.breakdown" "${CASS_DIR}/bin/nodetool breakdown | awk '/keyspace|ycsb/'" || die "nodetool breakdown failed"
    storage_extra "$OUT/storage_after_load.txt"
    say "storage after load: $(awk '/Space used \(live\)/{s += $NF; n++} END{if (n) printf "%.2f GB per node", s / n / 1e9}' "$OUT/tablestats_after_load.txt")"
    [ "$PAUSE_AFTER_FIRST_LOAD" = "yes" ] && pause_once paused_after_first_load \
        "the first load (${SIZE} B ${SYSTEM}) is done. Check $OUT/load.log, table.cql and tablestats_after_load.txt. If you stop now, --resume will load this again."

    phase "restart with ${CACHE_GB} GB"
    collect "$OUT/drain.txt" "${CASS_DIR}/bin/nodetool drain" || die "drain failed. See $OUT/drain.txt"
    restart_with_limit
    check_running_build
    phase "warmup"
    warmup
    save_and_reset_timers "$OUT/warmup"
    storage_extra "$OUT/warmup.storage"
    for w in "${WORKLOADS[@]}"; do
        phase "workload $w"
        run_workload "$w"
    done
    phase "save results"
    collect "$OUT/tablestats_end.txt" "${CASS_DIR}/bin/nodetool tablestats ycsb.usertable" || die "tablestats failed"
    storage_extra "$OUT/storage_end.txt"
    analyze finish "$OUT" "$SYSTEM" "${#NODES[@]}" "$RECORDS" || die "could not finish the results in ${OUT}"
    profile_runs
    cpu_mhz_summary "${SIZE}B_${SYSTEM}" > "$OUT/cpu_mhz.txt"
    say "CPU during the workloads: $(cat "$OUT/cpu_mhz.txt")"
    stop_nodes "${NODES[@]}"
    save_logs "$OUT/logs"
    phase "done"
    echo "$SYSTEM" > "$BASE/cleanup_pending"
    touch "$OUT/DONE"
    echo "between none" > "$BASE/.cpu_label"
    finish_cleanup
}

# =============================================================================
# Load test: how fast can we load, and does encoding keep up?
# =============================================================================
load_test() {
    local t rate pct_end start waited ok
    check_settings "$1"
    preflight "$1"
    use_system "$1"
    SIZE=$LOAD_TEST_SIZE; RECORDS=$LOAD_TEST_RECORDS
    echo ""
    echo "Load test: ${SYSTEM}, ${RECORDS} records x ${SIZE} B, threads: ${LOAD_TEST_THREADS[*]}"
    echo "This STOPS all Cassandra processes on ${NODES[*]/#/node} and DELETES"
    echo "${CASS_DIR}/data and ${CASS_DIR}/logs before each load and at the end."
    echo "CPU settings (want ${CPU_MODE}):"
    cpu_check || die "the CPU settings are not '${CPU_MODE}' on every machine. Nothing was changed"
    read -r -p "Continue? (yes/no): " ok
    [ "$ok" = "yes" ] || { echo "Aborted. Nothing was changed."; exit 1; }
    local dir="${RESULT_PREFIX}_loadtest_$1_$(date +%Y%m%d_%H%M%S)"
    mkdir "$dir" || exit 1
    cpu_check > "$dir/cpu.txt" || die "the CPU settings changed; see ${dir}/cpu.txt"
    echo "threads inserts_per_s encoded_at_end_of_load encoded_final wait_s" > "$dir/loadtest.txt"
    for t in "${LOAD_TEST_THREADS[@]}"; do
        OUT="$dir/threads_$t"; mkdir "$OUT" || die "could not create ${OUT}"
        fresh_start
        load_data "$t"
        rate=$(awk -F', ' '/^\[OVERALL\], Throughput/{printf "%.0f", $3}' "$OUT/load.log")
        if [ "$SYSTEM" = "least" ]; then
            start=$(date +%s)
            pct_end=$(encodings_now | awk -v b=$((5 * RECORDS)) '{printf "%.2f%%", 100 * $1 / b}')
            wait_for_encoding "$RECORDS"
            waited=$(($(date +%s) - start - 3 * POLL_SECS))
            [ "$waited" -ge 0 ] || waited=0
            echo "$t $rate ${pct_end} ${ENCODED_PCT}% ${waited}" >> "$dir/loadtest.txt"
        else
            echo "$t $rate - - -" >> "$dir/loadtest.txt"
        fi
    done
    stop_nodes "${NODES[@]}"
    delete_build_data
    echo ""
    awk '{printf "%-8s %-14s %-24s %-14s %s\n", $1, $2, $3, $4, $5}' "$dir/loadtest.txt"
    echo "wait_s is approximate: how long after the load the encoding count kept changing."
    echo ">>> Saved in ${dir}/"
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
    local b=${1%/} now pid state last sizes systems ops scan_ops wfirst wstep size sys out recs
    local first lastts phase detail n total done_runs=0 all_runs=0 w wdone
    if [ -z "$b" ]; then
        b=$(ls -dt result_small_objects_2* result_TEST_small_objects_2* 2> /dev/null | head -1)
        [ -n "$b" ] || die "no result folder found here (run this from the YCSB folder)"
    fi
    [ -f "$b/settings.txt" ] || die "${b}/settings.txt not found"
    now=$(date +%s)
    sizes=$(sed -n 's/.* sizes=\([0-9 ]*\) systems=.*/\1/p' "$b/settings.txt")
    systems=$(sed -n 's/.* systems=\([a-z ]*\) workloads=.*/\1/p' "$b/settings.txt")
    ops=$(grep -oE '^ops=[0-9]+' "$b/settings.txt" | cut -d= -f2)
    scan_ops=$(grep -oE 'scan_ops=[0-9]+' "$b/settings.txt" | cut -d= -f2)
    wfirst=$(grep -oE '^warmup_first=[0-9]+' "$b/settings.txt" | cut -d= -f2)
    wstep=$(grep -oE ' step=[0-9]+' "$b/settings.txt" | cut -d= -f2)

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
            out="$b/size_${size}/${sys}"
            if [ -f "$out/DONE" ]; then
                done_runs=$((done_runs + 1))
                printf '  [done]  %4s B %-9s  took %s\n' "$size" "$sys" \
                    "$(fmt_secs $(( $(tail -1 "$out/timings.txt" | cut -d' ' -f1) - $(head -1 "$out/timings.txt" | cut -d' ' -f1) )))"
            elif [ -f "$out/timings.txt" ]; then
                lastts=$(tail -1 "$out/timings.txt" | cut -d' ' -f1)
                phase=$(tail -1 "$out/timings.txt" | cut -d' ' -f2-)
                detail=""
                case "$phase" in
                    load) detail=$(ycsb_progress "$out/load.log" "$recs") ;;
                    warmup)
                        n=$(ls "$out"/warmup_*.log 2> /dev/null | wc -l)
                        if [ "$n" -gt 0 ]; then
                            total=$wstep; [ "$n" = 1 ] && total=$wfirst
                            detail="batch ${n}: $(ycsb_progress "$out/warmup_${n}.log" "$total"); disk bytes/read so far: $(awk '!/^#/{printf "%s ", $3}' "$out/warmup.txt" 2> /dev/null)"
                        fi ;;
                    "workload "*)
                        w=${phase#workload }; total=$ops; [ "$w" = E ] && total=$scan_ops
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
    for s in "${SYSTEMS[@]}"; do use_system "$s"; echo "${s}: dir=${CASS_DIR} sha=${EXPECTED_SHA} table=${TABLE_BIN} rf=${RF}"; done
    echo "ops=${MEASURE_OPS} scan_ops=${SCAN_OPS} max_scan_length=${MAX_SCAN_LENGTH} d_distribution=latest others=uniform"
    echo "load_threads=${LOAD_THREADS} run_threads=${RUN_THREADS} scan_threads=${SCAN_THREADS} memory_gb=${CACHE_GB} load_cl=ALL run_cl=QUORUM marker_byte=on values=ycsb_random"
    echo "warmup_first=${WARMUP_FIRST} step=${WARMUP_STEP} max=${WARMUP_MAX} tolerance_pct=${WARMUP_TOLERANCE} near_zero=${WARMUP_NEAR_ZERO}"
    echo "max_missing_inserts_pct=${MAX_MISSING_INSERTS} min_encoded_pct=${MIN_ENCODED}"
    echo "cpu_mode=${CPU_MODE}"
    echo "extra_data=${EXTRA_DATA} sample_secs=${SAMPLE_SECS} tpstats_secs=${TPSTATS_SECS} profile_workloads=${PROFILE_WORKLOADS[*]} profile_ops=${PROFILE_OPS} jfr_settings=${JFR_SETTINGS}"
    echo "commonworkload=$(md5sum < commonworkload | cut -d' ' -f1)"
}

RESUME_DIR=""
LOAD_TEST_SYSTEM=""
MEMORY_OVERRIDE=""
SIZES_OVERRIDE=""
SYSTEM=""
while [ $# -gt 0 ]; do
    case "$1" in
        --test)      TEST_MODE=yes ;;
        --resume)    [ -n "${2:-}" ] || die "usage: $0 [--test] --resume DIR"; RESUME_DIR=${2%/}; shift ;;
        --load-test) [[ "${2:-}" =~ ^(cassandra|least)$ ]] || die "usage: $0 --load-test cassandra|least"; LOAD_TEST_SYSTEM=$2; shift ;;
        --summarize) [ -d "${2:-}" ] || die "usage: $0 --summarize DIR"; analyze table "${2%/}"; exit $? ;;
        --status)    status_main "${2:-}"; exit $? ;;
        --memory-gb) [[ "${2:-}" =~ ^[1-9][0-9]*$ ]] || die "usage: $0 --memory-gb N"; MEMORY_OVERRIDE=$2; shift ;;
        --sizes)     [[ "${2:-}" =~ ^[1-9][0-9]*( [1-9][0-9]*)*$ ]] || die "usage: $0 --sizes \"64 128\""; SIZES_OVERRIDE=$2; shift ;;
        *) die "unknown option '$1'" ;;
    esac
    shift
done
if [ "$TEST_MODE" = "yes" ]; then
    SIZES=(512 64); FIXED_RECORDS=10000; MEASURE_OPS=2000; SCAN_OPS=200
    WARMUP_FIRST=2000; WARMUP_STEP=1000; WARMUP_MAX=8000
    LOAD_TEST_RECORDS=10000
    POLL_SECS=5
    RESULT_PREFIX=result_TEST_small_objects
    PROFILE_OPS=2000
    echo ">>> TEST MODE: sizes ${SIZES[*]}, ${FIXED_RECORDS} records, ${MEASURE_OPS} ops (results are not meaningful)"
fi
[ -z "$MEMORY_OVERRIDE" ] || CACHE_GB=$MEMORY_OVERRIDE
[ -z "$SIZES_OVERRIDE" ] || read -r -a SIZES <<< "$SIZES_OVERRIDE"
[ "$CACHE_GB" -le 60 ] || die "--memory-gb ${CACHE_GB}: the nodes have 62 GB of RAM"
[ -z "$LOAD_TEST_SYSTEM" ] || { load_test "$LOAD_TEST_SYSTEM"; exit 0; }

check_settings "${SYSTEMS[@]}"
if [ -n "$RESUME_DIR" ]; then
    [ -f "$RESUME_DIR/settings.txt" ] || die "${RESUME_DIR}/settings.txt not found"
    LOAD_THREADS=$(grep -oE '^load_threads=[0-9]+' "$RESUME_DIR/settings.txt" | cut -d= -f2)
else
    read -r -p "Load threads [${DEFAULT_LOAD_THREADS}]: " LOAD_THREADS
    LOAD_THREADS=${LOAD_THREADS:-$DEFAULT_LOAD_THREADS}
fi
[[ "$LOAD_THREADS" =~ ^[1-9][0-9]*$ ]] || die "load threads must be a positive number"
if [ -n "$RESUME_DIR" ] && ! diff <(print_settings) "$RESUME_DIR/settings.txt"; then
    die "the settings changed since ${RESUME_DIR} was started (< now, > then). Mixing them would not be fair"
fi

preflight "${SYSTEMS[@]}"

echo ""
echo "Runs, in order:"
for size in "${SIZES[@]}"; do
    for s in "${SYSTEMS[@]}"; do
        note=""
        [ -n "$RESUME_DIR" ] && [ -f "$RESUME_DIR/size_${size}/${s}/DONE" ] && note="  (already done, will be skipped)"
        echo "  ${size} B  ${s}  $(records_for "$size") records${note}"
    done
done
echo "Workloads: ${WORKLOADS[*]}, ${MEASURE_OPS} operations each (E: ${SCAN_OPS})"
echo "Threads: ${LOAD_THREADS} for the load, ${RUN_THREADS} for the warmup and workloads, ${SCAN_THREADS} for E (scan)"
echo ""
echo "This STOPS all Cassandra processes on ${NODES[*]/#/node} and DELETES, before and after each run:"
for s in "${SYSTEMS[@]}"; do use_system "$s"; echo "  ${CASS_DIR}/data and ${CASS_DIR}/logs"; done
echo "Result folders are never deleted."
echo "CPU settings (want ${CPU_MODE}, checked again before every run):"
cpu_check || die "the CPU settings are not '${CPU_MODE}' on every machine. Nothing was changed"
read -r -p "Continue? (yes/no): " ok
[ "$ok" = "yes" ] || { echo "Aborted. Nothing was changed."; exit 1; }

SYSTEM=""
if [ -n "$RESUME_DIR" ]; then
    BASE=$RESUME_DIR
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
trap 'samplers_kill > /dev/null 2>&1; p=$(cat "$BASE/.cpu_sampler_pid" 2> /dev/null); [ -n "$p" ] && { pkill -P "$p" 2> /dev/null; kill "$p" 2> /dev/null; }; rm -f "$BASE/.cpu_sampler_pid" "$BASE/.pid"' EXIT

for size in "${SIZES[@]}"; do
    for s in "${SYSTEMS[@]}"; do run_one "$size" "$s"; done
    # A failed table must not stop the next size. It can be made again with --summarize.
    analyze table "$BASE" || say "WARNING: could not make the tables. Use --summarize ${BASE} later"
    if [ "$size" = "${SIZES[0]}" ] && [ "$PAUSE_AFTER_FIRST_SIZE" = "yes" ]; then
        pause_once paused_after_first_size \
            "both ${size} B runs are done. Check ${BASE}/summary.txt before the longer loads. Finished runs are saved."
    fi
done
finish_cleanup
out=$(cpu_check) || say "WARNING: the CPU settings changed at the end (see ${BASE}/cpu.txt)"
printf '== after all runs %s (want %s)\n%s\n' "$(date '+%F %T')" "$CPU_MODE" "$out" >> "$BASE/cpu.txt"
say "ALL RUNS DONE. Tables: ${BASE}/summary.txt and ${BASE}/summary.csv"
