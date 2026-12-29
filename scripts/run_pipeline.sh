#!/bin/bash
# Runs the CoinGecko history load (src/jobs/load_history.py) by hand.
#
# Dagster owns this job: the history_backfill schedule runs it daily at 04:05 UTC.
# Use this script only when Dagster is down. It runs the load at most once per day
# (step 3); use --force to run anyway.
#
# It used to run from cron every hour. If `crontab -l` still lists it, remove that
# line, or the history loads twice a day (twice the CoinGecko calls).
set -euo pipefail

# The project folder is the folder above this script, so no path needs editing
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON="$PROJECT_DIR/venv/bin/python"
DB_PORT=5433  # same as POSTGRESQL_PORT in .env

LOG_DIR="$PROJECT_DIR/logs"
LOCK_DIR="/tmp/riskcoin_pipeline.lock"

mkdir -p "$LOG_DIR"
LOG_FILE="$LOG_DIR/pipeline_$(date +%Y-%m-%d).log"

log() {
    echo "$(date '+%Y-%m-%d %H:%M:%S') $1" >> "$LOG_FILE"
}

# 1. Never let two runs overlap.
#    mkdir is atomic: it either creates the lock folder or fails because it exists.
if ! mkdir "$LOCK_DIR" 2>/dev/null; then
    # The lock holds the PID of the run that took it. If that process is gone
    # (killed, crashed), the lock is stale and it is safe to take it over.
    if kill -0 "$(cat "$LOCK_DIR/pid" 2>/dev/null)" 2>/dev/null; then
        log "Previous run still in progress, skipping."
        exit 0
    fi
    log "Removing stale lock left by a run that never finished."
    rm -f "$LOCK_DIR/pid"
    rmdir "$LOCK_DIR"
    mkdir "$LOCK_DIR"
fi
echo $$ > "$LOCK_DIR/pid"
trap 'rm -f "$LOCK_DIR/pid"; rmdir "$LOCK_DIR"' EXIT

# 2. Make sure PostgreSQL (Docker) is reachable before doing any work
if ! nc -z localhost "$DB_PORT" 2>/dev/null; then
    log "PostgreSQL is not reachable on localhost:$DB_PORT. Is Docker running?"
    exit 1
fi

# 3. At most one batch run per calendar day. The batch makes one CoinGecko call
#    per coin (about 100), so running it hourly would blow through the free plan.
LAST_RUN_FILE="$LOG_DIR/.last_run_date"
TODAY="$(date +%Y-%m-%d)"
if [ "${1:-}" != "--force" ] && [ "$(cat "$LAST_RUN_FILE" 2>/dev/null)" = "$TODAY" ]; then
    log "Batch already ran today, skipping."
    exit 0
fi

# 4. Run the pipeline from the project folder
cd "$PROJECT_DIR"
log "===== run started ====="

batch_exit=0
if "$PYTHON" -u -m src.jobs.load_history >> "$LOG_FILE" 2>&1; then
    log "===== run finished OK ====="
else
    batch_exit=$?
    log "===== run FAILED (exit code $batch_exit) ====="
fi
# Count failed runs too, so a coin that keeps failing can't trigger 100+ API
# calls every hour. Failed coins are retried tomorrow; their watermarks make
# sure no data is skipped.
echo "$TODAY" > "$LAST_RUN_FILE"

exit "$batch_exit"
