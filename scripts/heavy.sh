#!/bin/bash
# Runs a heavy command (blood check, test, build, benchmarks) politely on a shared machine:
#   scripts/heavy.sh blood test pkg/exec
# At most BLOOD_SQL_SLOTS (default 7) of these run at once across all clones, at low priority, and a new one
# waits until BLOOD_SQL_MIN_MB (default 5000) of memory is available. After 10 minutes of waiting for memory
# it gives up with exit status 75, so that a caller never hangs without knowing why.
set -u
slots=${BLOOD_SQL_SLOTS:-7}
min_mb=${BLOOD_SQL_MIN_MB:-5000}
dir=${XDG_RUNTIME_DIR:-/tmp}/blood_sql_slots_$(id -u)
mkdir -p "$dir" || exit 1
waited=0
while :; do
    if [ "$(awk '/^MemAvailable/ {print int($2 / 1024)}' /proc/meminfo)" -ge "$min_mb" ]; then
        for i in $(seq 1 "$slots"); do
            exec 9>"$dir/$i"
            if flock -n 9; then
                nice -n 10 "$@" 9>&-
                exit $?
            fi
        done
    elif [ "$waited" -ge 600 ]; then
        echo "heavy.sh: less than ${min_mb} MB of memory available for 10 minutes; not started: $*" >&2
        exit 75
    fi
    [ "$waited" = 0 ] && echo "heavy.sh: waiting for memory or a free slot" >&2
    sleep 3
    waited=$((waited + 3))
done
