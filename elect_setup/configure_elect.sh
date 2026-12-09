#!/bin/bash
# Configures ELECT on node1-node5 for the ELECT comparison (run on node0 from /mydata/ycsb).
# 1. Backs up, once, on every node (never overwrites an existing backup):
#      LEAST and Cassandra: conf/cassandra.yaml -> conf/cassandra.yaml.backup (not changed otherwise)
#      ELECT: conf/elect.yaml -> elect.yaml.orig, conf/jvm11-server.options -> jvm11-server.options.orig
# 2. Writes ELECT's elect.yaml and jvm11-server.options from the .orig files with patch_elect_conf.py
#    (LEAST's values for shared settings, ELECT's required settings), and shows the changes on node1.
cd "$(dirname "$0")" || exit 1
SSH_USER=rzp5412
NODES=(2 3 4 5 6)
# ELECT's scripts/genToken.py for 5 nodes, in node order
TOKENS=(-9223372036854775808 -5534023222112865280 -1844674407370954752 1844674407370956800 5534023222112866304)
ELECT_CONF=/mydata/elect/src/elect/conf

for idx in "${!NODES[@]}"; do
    ip=10.10.1.${NODES[$idx]}
    echo "=== ${ip}"
    ssh ${SSH_USER}@${ip} "
        for d in /mydata/mycassandra/conf /mydata/baseBranch/conf; do
            [ -f \$d/cassandra.yaml.backup ] && echo \"  \$d/cassandra.yaml.backup already exists, kept\" || { cp -p \$d/cassandra.yaml \$d/cassandra.yaml.backup && echo \"  backed up \$d/cassandra.yaml\"; }
        done
        cd ${ELECT_CONF} || exit 1
        for f in elect.yaml jvm11-server.options; do
            [ -f \$f.orig ] && echo \"  \$f.orig already exists, kept\" || { cp -p \$f \$f.orig && echo \"  backed up ELECT \$f -> \$f.orig\"; }
        done" || { echo "ERROR: backup failed on ${ip}"; exit 1; }
    ssh ${SSH_USER}@${ip} "python3 - ${ELECT_CONF} ${ip} ${TOKENS[$idx]}" < patch_elect_conf.py \
        || { echo "ERROR: patch failed on ${ip}"; exit 1; }
done

echo ""
echo "=== Changes on 10.10.1.2 (the other nodes differ only in listen/rpc address and initial_token)"
ssh ${SSH_USER}@10.10.1.2 "cd ${ELECT_CONF} && diff elect.yaml.orig elect.yaml; diff jvm11-server.options.orig jvm11-server.options"
echo ""
echo "=== Per node: address and token"
for ip in "${NODES[@]}"; do
    ssh ${SSH_USER}@10.10.1.${ip} "echo 10.10.1.${ip}: \$(grep -E '^(listen_address|rpc_address|initial_token):' ${ELECT_CONF}/elect.yaml | tr '\n' ' ')"
done
