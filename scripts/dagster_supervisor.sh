#!/bin/sh
# Runs Dagster in the dagster container, and stops it when its code location stays
# unreachable, so Docker's restart policy starts a fresh container.
#
#   sh scripts/dagster_supervisor.sh dagster dev -h 0.0.0.0 -p 3000 -m orchestration.definitions
#
# Why: after the Mac sleeps, dagster dev's code server can die while dagster dev itself
# keeps running. The container then looks healthy and Docker never restarts it
# (docs/decisions.md, entry 8).
#
# Every WATCHDOG_INTERVAL_SECONDS it runs WATCHDOG_HEALTH_CMD. Checks start after
# WATCHDOG_STARTUP_GRACE_SECONDS. After WATCHDOG_MAX_FAILURES failures in a row it sends
# Dagster SIGTERM, then SIGKILL if it's still running after WATCHDOG_STOP_TIMEOUT_SECONDS
# (dagster dev can hang waiting on a frozen code server), and exits 1. SIGTERM from
# docker compose stop is passed on to Dagster. If Dagster exits by itself, this script
# exits with its exit code.
set -u

INTERVAL="${WATCHDOG_INTERVAL_SECONDS:-60}"
STARTUP_GRACE="${WATCHDOG_STARTUP_GRACE_SECONDS:-180}"
MAX_FAILURES="${WATCHDOG_MAX_FAILURES:-5}"
HEALTH_CMD="${WATCHDOG_HEALTH_CMD:-python -m orchestration.healthcheck}"
STOP_TIMEOUT="${WATCHDOG_STOP_TIMEOUT_SECONDS:-30}"
GAVE_UP="${TMPDIR:-/tmp}/dagster_watchdog_gave_up.$$"  # created when the watcher stops Dagster
rm -f "$GAVE_UP"

log() {
    echo "$(date -u '+%Y-%m-%d %H:%M:%S') watchdog: $1" >&2
}

"$@" &
dagster=$!

# The watcher runs beside Dagster. Each health request has its own 10-second timeout
# (orchestration/healthcheck.py), so one check can never hang the loop.
(
    trap - TERM INT
    sleep "$STARTUP_GRACE"
    failures=0
    while :; do
        if $HEALTH_CMD; then
            failures=0
        else
            failures=$((failures + 1))
            log "code location unreachable ($failures/$MAX_FAILURES)"
            if [ "$failures" -ge "$MAX_FAILURES" ]; then
                log "stopping Dagster so Docker restarts the container"
                : > "$GAVE_UP"
                kill -TERM "$dagster" 2>/dev/null
                sleep "$STOP_TIMEOUT"
                if kill -0 "$dagster" 2>/dev/null; then
                    log "Dagster did not stop within ${STOP_TIMEOUT}s; killing it"
                    kill -KILL "$dagster" 2>/dev/null
                fi
                exit 0
            fi
        fi
        sleep "$INTERVAL"
    done
) &
watcher=$!

trap 'kill -TERM "$dagster" 2>/dev/null' TERM INT

# A signal makes wait return early, so wait again until Dagster has really exited
while :; do
    wait "$dagster"
    status=$?
    kill -0 "$dagster" 2>/dev/null || break
done

kill "$watcher" 2>/dev/null
if [ -e "$GAVE_UP" ]; then
    rm -f "$GAVE_UP"
    exit 1
fi
exit "$status"
