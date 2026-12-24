#!/bin/bash
# Runs a heavy command (blood check, test, build, benchmarks) politely on a shared machine:
#   scripts/heavy.sh blood test pkg/exec
# At most BLOOD_SQL_SLOTS (default 9) of these run at once across all clones, at low priority, in the order in
# which they came. A new one waits until BLOOD_SQL_MIN_MB (default 8000) of memory is available. After 10 minutes
# of waiting for memory it gives up with exit status 75, so that a caller never hangs without knowing why.
# With BLOOD_SQL_URGENT=1 a command goes to the head of the queue.
set -u
slots=${BLOOD_SQL_SLOTS:-9}
min_mb=${BLOOD_SQL_MIN_MB:-8000}
dir=${XDG_RUNTIME_DIR:-/tmp}/blood_sql_slots_$(id -u)
queue=$dir/queue
# Blood trims ~/.cache/blood to 10 GB by itself, and then throws away compiled code and even pinned packages that
# many clones still need ("cannot read safe package tree"; `blood pkg fetch` brings them back).
export BLOOD_CACHE_MAX_GB=${BLOOD_CACHE_MAX_GB:-40}
mkdir -p "$queue" || exit 1

# A ticket's name sorts by priority and time, and ends in the process id of its owner.
prio=5
[ "${BLOOD_SQL_URGENT:-0}" = 1 ] && prio=1
ticket=$prio-$(date +%s%N)-$$
: > "$queue/$ticket"
trap 'rm -f "$queue/$ticket"' EXIT
trap 'exit 143' TERM INT HUP

# Whether no living process is ahead in the queue. Tickets of dead ones are removed.
my_turn() {
    local t
    for t in $(ls "$queue"); do
        [ "$t" = "$ticket" ] && return 0
        kill -0 "${t##*-}" 2>/dev/null && return 1
        rm -f "$queue/$t"
    done
    return 0
}

short=0
told=0
while :; do
    if [ "$(awk '/^MemAvailable/ {print int($2 / 1024)}' /proc/meminfo)" -lt "$min_mb" ]; then
        short=$((short + 1))
        if [ "$short" -ge 600 ]; then
            echo "heavy.sh: less than ${min_mb} MB of memory available for 10 minutes; not started: $*" >&2
            exit 75
        fi
    else
        short=0
        if my_turn; then
            for i in $(seq 1 "$slots"); do
                exec 9>"$dir/$i"
                if flock -n 9; then
                    rm -f "$queue/$ticket"
                    nice -n 10 "$@" 9>&-
                    exit $?
                fi
            done
        fi
    fi
    [ "$told" = 0 ] && echo "heavy.sh: waiting for memory or a free slot" >&2
    told=1
    sleep 1
done
