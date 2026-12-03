#!/bin/sh
# POSIX supervisor: keeps the orchestrator service running; restarts it when it exits.
#
# Contract (identical to deploy/orchestrator.service):
#   ORCH_CONFIG      path to the service config JSON            (required)
#   ORCH_PYTHON      python interpreter            (default: python3)
#   ORCH_APP_DIR     directory containing orchestrator/ and taskcore/  (default: dir above this script)
#   ORCH_ENV_FILE    optional file of KEY=VALUE lines exported before start (e.g. GEMINI_API_KEY)
#   ORCH_RESTART_DELAY  seconds before a restart, doubled while crashes are quick (default 2)
#   ORCH_MAX_DELAY      cap for that delay (default 60)
#   ORCH_CMD         full command override (testing only)
# SIGTERM/SIGINT to the supervisor stops the child gracefully (SIGTERM, then
# SIGKILL after ORCH_STOP_TIMEOUT, default 30s) and exits 0.
set -u
: "${ORCH_CONFIG:?ORCH_CONFIG is required}"
ORCH_PYTHON=${ORCH_PYTHON:-python3}
HERE=$(cd "$(dirname "$0")" && pwd)
ORCH_APP_DIR=${ORCH_APP_DIR:-$(dirname "$HERE")}
ORCH_RESTART_DELAY=${ORCH_RESTART_DELAY:-2}
ORCH_MAX_DELAY=${ORCH_MAX_DELAY:-60}
ORCH_STOP_TIMEOUT=${ORCH_STOP_TIMEOUT:-30}

if [ -n "${ORCH_ENV_FILE:-}" ]; then
    if [ -r "$ORCH_ENV_FILE" ]; then
        set -a
        # shellcheck disable=SC1090
        . "$ORCH_ENV_FILE"
        set +a
    else
        echo "supervisor: cannot read ORCH_ENV_FILE $ORCH_ENV_FILE" >&2
        exit 2
    fi
fi
PYTHONPATH="$ORCH_APP_DIR${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONPATH

child=""
stopping=0
on_term() {
    stopping=1
    if [ -n "$child" ]; then kill -TERM "$child" 2>/dev/null; fi
}
trap on_term TERM INT

log() { echo "supervisor $(date '+%Y-%m-%d %H:%M:%S') $*"; }

delay=$ORCH_RESTART_DELAY
while [ "$stopping" -eq 0 ]; do
    started=$(date +%s)
    if [ -n "${ORCH_CMD:-}" ]; then
        # shellcheck disable=SC2086
        $ORCH_CMD &
    else
        "$ORCH_PYTHON" -m orchestrator.service "$ORCH_CONFIG" &
    fi
    child=$!
    log "started service pid $child"
    rc=0
    wait "$child" || rc=$?
    # a trapped signal interrupts wait: keep waiting for the child to finish
    while kill -0 "$child" 2>/dev/null; do
        waited=0
        if [ "$stopping" -eq 1 ]; then
            while kill -0 "$child" 2>/dev/null && [ "$waited" -lt "$ORCH_STOP_TIMEOUT" ]; do
                sleep 1; waited=$((waited + 1))
            done
            if kill -0 "$child" 2>/dev/null; then
                log "child ignored SIGTERM for ${ORCH_STOP_TIMEOUT}s, sending SIGKILL"
                kill -KILL "$child" 2>/dev/null
            fi
        fi
        wait "$child" 2>/dev/null; rc=$?
        sleep 1
    done
    child=""
    [ "$stopping" -eq 1 ] && break
    ran=$(( $(date +%s) - started ))
    log "service exited rc=$rc after ${ran}s"
    if [ "$ran" -lt 10 ]; then
        delay=$((delay * 2)); [ "$delay" -gt "$ORCH_MAX_DELAY" ] && delay=$ORCH_MAX_DELAY
    else
        delay=$ORCH_RESTART_DELAY
    fi
    log "restarting in ${delay}s"
    i=0
    while [ "$i" -lt "$delay" ] && [ "$stopping" -eq 0 ]; do sleep 1; i=$((i + 1)); done
done
log "supervisor stopped"
exit 0
