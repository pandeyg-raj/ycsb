#!/bin/bash
# =============================================================================
# cpu_fixed.sh  -  fixed CPU speed for latency runs (lasts until reboot)
#   on   = performance governor, C1E and C6 idle states disabled
#   off  = back to schedutil with C1E and C6 enabled (C3 is left as it is)
#   show = only print the current settings
#
# Run from node0 on all machines (node0 = client, node1-node5 = servers):
#   for n in 1 2 3 4 5 6; do ssh 10.10.1.$n 'sudo bash -s on' < cpu_fixed.sh; done
# =============================================================================
mode=$1
case $mode in on|off|show) ;; *) echo "usage: cpu_fixed.sh on|off|show"; exit 1 ;; esac
c=/sys/devices/system/cpu
for cpu in $c/cpu[0-9]*; do
    case $mode in on) g=performance; v=1 ;; off) g=schedutil; v=0 ;; *) continue ;; esac
    echo $g > $cpu/cpufreq/scaling_governor || exit 1
    for s in $cpu/cpuidle/state*; do
        case $(cat $s/name) in C1E|C6) echo $v > $s/disable || exit 1 ;; esac
    done
done
echo "$(hostname -s) gov: $(cat $c/cpu[0-9]*/cpufreq/scaling_governor | sort | uniq -c | xargs) | disabled: $(for s in $c/cpu[0-9]*/cpuidle/state*; do [ "$(cat $s/disable)" = 1 ] && cat $s/name; done | sort | uniq -c | xargs) | max=$(( $(cat $c/cpu0/cpufreq/cpuinfo_max_freq) / 1000 ))MHz now=$(awk '/MHz/{s+=$4; n++} END{printf "%.0f", s/n}' /proc/cpuinfo)MHz"
