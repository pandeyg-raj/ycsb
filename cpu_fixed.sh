#!/bin/bash
# =============================================================================
# cpu_fixed.sh  -  fixed CPU speed for latency runs (lasts until reboot)
#   on   = performance governor, C1E and C6 idle states disabled.
#          The first "on" saves the original settings in /tmp/cpu_fixed.orig.
#   off  = restore the saved original settings (if there is no saved file:
#          schedutil with C1E and C6 enabled). C3 is never changed.
#   show = only print the current settings
# A reboot also restores the original settings (and clears the saved file).
#
# Run from node0 on all machines (node0 = client, node1-node5 = servers):
#   for n in 1 2 3 4 5 6; do ssh 10.10.1.$n 'sudo bash -s on' < cpu_fixed.sh; done
#   for n in 1 2 3 4 5 6; do ssh 10.10.1.$n 'sudo bash -s off' < cpu_fixed.sh; done
# =============================================================================
mode=$1
case $mode in on|off|show) ;; *) echo "usage: cpu_fixed.sh on|off|show"; exit 1 ;; esac
c=/sys/devices/system/cpu
ORIG=/tmp/cpu_fixed.orig

# one "file value" line for every setting this script changes
settings() {
    local cpu s
    for cpu in $c/cpu[0-9]*; do
        echo "$cpu/cpufreq/scaling_governor $(cat $cpu/cpufreq/scaling_governor)"
        for s in $cpu/cpuidle/state*; do
            case $(cat $s/name) in C1E|C6) echo "$s/disable $(cat $s/disable)" ;; esac
        done
    done
}

if [ "$mode" = on ]; then
    if [ ! -f $ORIG ]; then settings > $ORIG.tmp && mv $ORIG.tmp $ORIG || exit 1; fi
    settings | while read -r f v; do
        case $f in *scaling_governor) echo performance > $f ;; *) echo 1 > $f ;; esac || exit 1
    done || exit 1
elif [ "$mode" = off ]; then
    if [ -f $ORIG ]; then
        while read -r f v; do echo $v > $f || exit 1; done < $ORIG || exit 1
        rm -f $ORIG
        echo "$(hostname -s): original settings restored"
    else
        settings | while read -r f v; do
            case $f in *scaling_governor) echo schedutil > $f ;; *) echo 0 > $f ;; esac || exit 1
        done || exit 1
        echo "$(hostname -s): no saved settings; set schedutil with C1E and C6 enabled"
    fi
fi
echo "$(hostname -s) gov: $(cat $c/cpu[0-9]*/cpufreq/scaling_governor | sort | uniq -c | xargs) | disabled: $(for s in $c/cpu[0-9]*/cpuidle/state*; do [ "$(cat $s/disable)" = 1 ] && cat $s/name; done | sort | uniq -c | xargs) | max=$(( $(cat $c/cpu0/cpufreq/cpuinfo_max_freq) / 1000 ))MHz now=$(awk '/MHz/{s+=$4; n++} END{printf "%.0f", s/n}' /proc/cpuinfo)MHz | saved original: $([ -f $ORIG ] && echo yes || echo no)"
