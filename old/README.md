# Old experiment scripts

Scripts, workload files, configs and helpers from earlier experiments, kept for
reference. They are not used by the current experiments and were written to be
run from the YCSB top folder (paths like `bin/ycsb.sh` and `commonworkload` are
relative to it), so copy one back to the top folder before running it.

Current scripts (top folder):
- `run_small_objects.sh`          small object experiment (Cassandra vs LEAST)
- `run_breakdown_compare_base.sh` 10 KB comparison (Cassandra vs LEAST)
- `run_least_ab.sh`               A/B test of two LEAST commits (+ optional Cassandra run)
- `cpu_fixed.sh`                  fixed CPU speed on/off for latency runs
