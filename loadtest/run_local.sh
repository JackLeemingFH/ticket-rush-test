#!/usr/bin/env bash
# Runs the whole stack as plain processes (no Docker) from a clean slate,
# then runs the load test. This is how the results in loadtest/results/ were made.
#
#   loadtest/run_local.sh <scenario-name> [extra rush.py args...]
#
# Env knobs: DROP_RATE, LOST_REPLY_RATE, SLOW_RATE, SLOW_MS (vendor chaos),
#            WORKER_START_DELAY (seconds; isolates checkout latency from the
#            barcode worker + vendor fighting for the same CPUs on one box),
#            WEB_CONCURRENCY (app processes), LIMIT_CONCURRENCY (per-process cap on
#            open connections+requests; above it uvicorn answers 503 instantly), KILL_WORKER_AFTER (seconds; kill -9
#            the barcode worker mid-drain and restart it, to prove crash recovery).
#
# Needs: redis-server on PATH, and `pip install -r app/requirements.txt aiohttp`.
set -euo pipefail
cd "$(dirname "$0")/.."
NAME="${1:-latest}"; shift || true
OUT="loadtest/results/$NAME"; mkdir -p "$OUT"
TMP="$(mktemp -d)"
PIDS=()
cleanup() {
  for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null || true; done
  # belt and braces: the restarted worker and uvicorn children aren't in PIDS
  pkill -f "python worker.py" 2>/dev/null || true
  pkill -f "uvicorn (app|main):app" 2>/dev/null || true
  wait 2>/dev/null || true; rm -rf "$TMP"
}
trap cleanup EXIT

if pgrep -f "uvicorn (app|main):app|redis-server .*6379|python worker.py" >/dev/null; then
  echo "something from a previous run is still running; stop it first" >&2; exit 1
fi
redis-server --port 6379 --dir "$TMP" --appendonly yes --appendfsync everysec --save "" --daemonize no >"$OUT/redis.log" 2>&1 & PIDS+=($!)
sleep 0.5

(cd barcode-service && SEED=7 exec uvicorn app:app --port 9090 --log-level warning >"../$OUT/barcode.log" 2>&1) & PIDS+=($!)

(cd app && REDIS_URL=redis://localhost:6379/0 exec uvicorn main:app --port 8080 --workers "${WEB_CONCURRENCY:-2}" ${LIMIT_CONCURRENCY:+--limit-concurrency $LIMIT_CONCURRENCY} \
   --loop uvloop --http httptools --backlog 8192 --log-level warning --no-access-log >"../$OUT/app.log" 2>&1) & PIDS+=($!)

start_worker() {
  (sleep "${WORKER_START_DELAY:-0}"; cd app && REDIS_URL=redis://localhost:6379/0 BARCODE_URL=http://localhost:9090 exec python worker.py >>"../$OUT/worker.log" 2>&1) &
  WORKER_PID=$!
}
start_worker; PIDS+=($WORKER_PID)

if [[ -n "${KILL_WORKER_AFTER:-}" ]]; then
  (
    # wait until the rush has sold out, then pull the plug on the worker
    sleep "$KILL_WORKER_AFTER"
    echo "$(date +%T) chaos: kill -9 worker $WORKER_PID" | tee -a "$OUT/worker.log"
    kill -9 "$WORKER_PID" 2>/dev/null || true
    sleep 2
    (cd app && REDIS_URL=redis://localhost:6379/0 BARCODE_URL=http://localhost:9090 exec python worker.py >>"../$OUT/worker.log" 2>&1) &
    echo "$(date +%T) chaos: worker restarted as $!" | tee -a "$OUT/worker.log"
    wait
  ) & PIDS+=($!)
fi

python loadtest/rush.py --out "$OUT" "$@" | tee "$OUT/stdout.txt"
