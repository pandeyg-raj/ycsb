#!/usr/bin/env python3
# Writes ELECT's conf/elect.yaml and conf/jvm11-server.options for the ELECT comparison,
# always starting from ELECT's original files (elect.yaml.orig, jvm11-server.options.orig).
#   A. settings ELECT shares with Cassandra: set to the values LEAST uses (mycassandra conf)
#   B. ELECT-only settings: what ELECT needs on this cluster; the rest stay at ELECT's defaults
# Usage: patch_elect_conf.py <conf dir> <this node's IP> <this node's initial_token>
import re
import sys

conf, ip, token = sys.argv[1], sys.argv[2], sys.argv[3]

SEEDS = "10.10.1.2,10.10.1.3,10.10.1.4,10.10.1.5,10.10.1.6"   # ascending, as ELECT requires
# ELECT's scripts/genToken.py for 5 nodes (1 token each)
TOKEN_RANGES = "-9223372036854775808,-5534023222112865280,-1844674407370954752,1844674407370956800,5534023222112866304"

SET = {
    # B. ELECT-only
    "ec_data_nodes": "3",                       # 3+2, as LEAST (ELECT's default is 4+2)
    "parity_nodes": "2",
    "initial_token": token,
    "token_ranges": TOKEN_RANGES,
    "listen_address": ip,
    "rpc_address": ip,
    "cold_tier_ip": "10.10.1.7",
    "cold_tier_port": "8000",
    "user_name": "rzp5412",                     # used by ELECT's recovery to rsync between nodes
    # Keep parity on the data nodes. With migration on and target_storage_saving > 0.45, ELECT
    # uploads all parity to the cold tier (ECMessageVerbHandler), but its parity request handler
    # only looks for parity locally (the cold-tier download is commented out in
    # ECRequestParityVerbHandler), so every recovery fails, e.g. for scans.
    "enable_migration": "false",
    # A. shared settings, LEAST's values
    "memtable_allocation_type": "offheap_objects",
    "concurrent_reads": "32",
    "concurrent_writes": "32",
    "concurrent_counter_writes": "32",
    "concurrent_materialized_view_writes": "32",
    "column_index_size": "4KiB",
    "key_cache_size": "0MiB",
    "row_cache_size": "20480MiB",
    "hinted_handoff_enabled": "false",
    "auto_hints_cleanup_enabled": "true",
    "trickle_fsync": "true",
    "read_request_timeout": "10000ms",
    "range_request_timeout": "10000ms",
    "write_request_timeout": "10000ms",
    "request_timeout": "50000ms",
    "auto_snapshot": "false",
    "uuid_sstable_identifiers_enabled": "true",
}
ADD = {   # not set in ELECT's file (only in comments): appended at the end
    "disk_access_mode": "mmap_index_only",
    "concurrent_compactors": "8",
}
REMOVE = ["memtable_heap_space"]   # LEAST leaves it unset: 1/4 of the heap

y = open(conf + "/elect.yaml.orig").read()
assert "\r" not in y


def one(pattern):
    found = re.findall(pattern, y, flags=re.M)
    if len(found) != 1:
        sys.exit("elect.yaml: expected 1 match for %r, found %d" % (pattern, len(found)))


for k, v in SET.items():
    one(r"^%s:.*$" % k)
    y = re.sub(r"^%s:.*$" % k, "%s: %s" % (k, v), y, flags=re.M)
for k in REMOVE:
    one(r"^%s:.*$" % k)
    y = re.sub(r"^(%s:.*)$" % k, r"# \1    # removed: default (1/4 of the heap), as LEAST", y, flags=re.M)
one(r'^      - seeds: ".*"$')
y = re.sub(r'^      - seeds: ".*"$', '      - seeds: "%s"' % SEEDS, y, flags=re.M)
for k, v in ADD.items():
    if re.search(r"^%s:" % k, y, flags=re.M):
        sys.exit("elect.yaml: %s is already set" % k)
y = y.rstrip("\n") + "\n\n# Added for the ELECT comparison (LEAST's values)\n" + \
    "".join("%s: %s\n" % (k, v) for k, v in ADD.items())
open(conf + "/elect.yaml", "w").write(y)

# GC: replace ELECT's CMS settings with LEAST's G1 settings
CMS = ["-XX:+UseConcMarkSweepGC", "-XX:+CMSParallelRemarkEnabled", "-XX:SurvivorRatio=8",
       "-XX:MaxTenuringThreshold=1", "-XX:CMSInitiatingOccupancyFraction=75",
       "-XX:+UseCMSInitiatingOccupancyOnly", "-XX:CMSWaitDuration=10000",
       "-XX:+CMSParallelInitialMarkEnabled", "-XX:+CMSEdenChunksRecordAlways",
       "-XX:+CMSClassUnloadingEnabled"]
G1 = ["-XX:+UseG1GC", "-XX:+ParallelRefProcEnabled", "-XX:MaxTenuringThreshold=1",
      "-XX:G1HeapRegionSize=16m", "-XX:G1RSetUpdatingPauseTimePercent=5",
      "-XX:MaxGCPauseMillis=300", "-XX:InitiatingHeapOccupancyPercent=70"]
lines = open(conf + "/jvm11-server.options.orig").read().split("\n")
for opt in CMS:
    if lines.count(opt) != 1:
        sys.exit("jvm11-server.options: expected 1 line %r, found %d" % (opt, lines.count(opt)))
first = lines.index(CMS[0])
out = []
for i, line in enumerate(lines):
    if i == first:
        out.append("# G1 settings as in LEAST (replaces ELECT's CMS settings)")
        out.extend(G1)
    out.append("#" + line if line in CMS else line)
open(conf + "/jvm11-server.options", "w").write("\n".join(out))
print("patched %s/elect.yaml and jvm11-server.options for %s (initial_token %s)" % (conf, ip, token))
