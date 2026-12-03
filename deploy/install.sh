#!/bin/sh
# Install and start the orchestrator service.
#   sh deploy/install.sh [--prefix DIR] [--mode auto|systemd|shell] [--python PY] [--no-start]
# Creates PREFIX/{app,data,config.json,orchestrator.env,stop.sh}, installs a systemd
# unit (root: system unit, otherwise user unit) or starts the shell supervisor, then
# verifies the service is alive. Existing config.json and orchestrator.env are kept.
# Needs only: POSIX sh, python3 (3.8+). No network access.
set -eu
SRC=$(cd "$(dirname "$0")/.." && pwd)
PREFIX="${HOME:-/tmp}/orchestrator"
MODE=auto
PY=python3
START=1
while [ $# -gt 0 ]; do
    case "$1" in
        --prefix) PREFIX=$2; shift 2;;
        --mode) MODE=$2; shift 2;;
        --python) PY=$2; shift 2;;
        --no-start) START=0; shift;;
        -h|--help) sed -n '2,7p' "$0"; exit 0;;
        *) echo "unknown option: $1" >&2; exit 2;;
    esac
done
case "$MODE" in auto|systemd|shell) ;; *) echo "bad --mode: $MODE" >&2; exit 2;; esac
mkdir -p "$PREFIX"
PREFIX=$(cd "$PREFIX" && pwd)
command -v "$PY" >/dev/null 2>&1 || { echo "python not found: $PY" >&2; exit 1; }
"$PY" -c 'import sys; sys.exit(0 if sys.version_info >= (3, 8) else 1)' \
    || { echo "python 3.8+ required" >&2; exit 1; }
PY=$(command -v "$PY")

APP="$PREFIX/app"; DATA="$PREFIX/data"; CONFIG="$PREFIX/config.json"; ENVF="$PREFIX/orchestrator.env"
mkdir -p "$APP" "$DATA"
rm -rf "$APP/orchestrator" "$APP/taskcore" "$APP/deploy"
cp -R "$SRC/orchestrator" "$SRC/taskcore" "$SRC/deploy" "$APP/"
find "$APP" -name __pycache__ -type d -exec rm -rf {} + 2>/dev/null || true
echo "installed code to $APP"

if [ ! -f "$CONFIG" ]; then
    cat > "$CONFIG" <<CFG
{
  "base_dir": "$DATA",
  "model": "auto",
  "workers": 2,
  "max_queue": 50,
  "max_tasks_per_run": 100000,
  "attempt_timeout": 60,
  "max_attempts": 3,
  "lease_seconds": 30,
  "shutdown_grace": 10
}
CFG
    echo "wrote sample config $CONFIG"
else
    echo "kept existing config $CONFIG"
fi
if [ ! -f "$ENVF" ]; then
    umask 077
    cat > "$ENVF" <<'ENVV'
# Environment for the service. Leave GEMINI_API_KEY unset to run on the mock model.
# GEMINI_API_KEY=
ENVV
    echo "wrote $ENVF (mode 600)"
fi

if [ "$MODE" = auto ]; then
    if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then MODE=systemd; else MODE=shell; fi
fi
echo "mode: $MODE"
check() {
    i=0
    while [ "$i" -lt 30 ]; do
        if PYTHONPATH="$APP" "$PY" -m orchestrator.status --config "$CONFIG" --check >/dev/null 2>&1; then
            PYTHONPATH="$APP" "$PY" -m orchestrator.status --config "$CONFIG"
            echo "VERIFIED: service is alive"
            return 0
        fi
        sleep 1; i=$((i + 1))
    done
    echo "FAILED: service did not report a heartbeat within 30s." >&2
    echo "see $DATA/service.log (shell mode) or 'journalctl -u orchestrator' (systemd)" >&2
    return 1
}

if [ "$MODE" = systemd ]; then
    if [ "$(id -u)" -eq 0 ]; then
        UNIT_DIR=/etc/systemd/system; WANTED=multi-user.target; SCTL="systemctl"
    else
        UNIT_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"; WANTED=default.target; SCTL="systemctl --user"
        mkdir -p "$UNIT_DIR"
    fi
    sed -e "s|@APP_DIR@|$APP|g" -e "s|@ENV_FILE@|$ENVF|g" -e "s|@WORKDIR@|$DATA|g" \
        -e "s|@PYTHON@|$PY|g" -e "s|@CONFIG@|$CONFIG|g" -e "s|@WANTED_BY@|$WANTED|g" \
        "$SRC/deploy/orchestrator.service" > "$UNIT_DIR/orchestrator.service"
    echo "installed unit $UNIT_DIR/orchestrator.service"
    printf '#!/bin/sh\n%s stop orchestrator\n' "$SCTL" > "$PREFIX/stop.sh"
    chmod +x "$PREFIX/stop.sh"
    if [ "$START" -eq 1 ]; then
        $SCTL daemon-reload
        $SCTL enable orchestrator.service
        $SCTL restart orchestrator.service
        check
    fi
else
    PIDF="$PREFIX/supervisor.pid"
    cat > "$PREFIX/stop.sh" <<STOP
#!/bin/sh
# Graceful stop: the supervisor forwards SIGTERM and waits for in-flight work.
[ -f "$PIDF" ] || { echo "not running (no pid file)"; exit 0; }
pid=\$(cat "$PIDF")
alive() { kill -0 "\$1" 2>/dev/null && ! ps -o stat= -p "\$1" 2>/dev/null | grep -q Z; }
alive "\$pid" || { echo "not running"; rm -f "$PIDF"; exit 0; }
kill -TERM "\$pid" 2>/dev/null
i=0; while alive "\$pid" && [ \$i -lt 60 ]; do sleep 1; i=\$((i+1)); done
alive "\$pid" && { echo "still running after 60s" >&2; exit 1; }
rm -f "$PIDF"; echo stopped
STOP
    chmod +x "$PREFIX/stop.sh"
    if [ "$START" -eq 1 ]; then
        if [ -f "$PIDF" ] && kill -0 "$(cat "$PIDF")" 2>/dev/null; then
            echo "stopping previous supervisor"; sh "$PREFIX/stop.sh"
        fi
        ORCH_CONFIG="$CONFIG" ORCH_PYTHON="$PY" ORCH_APP_DIR="$APP" ORCH_ENV_FILE="$ENVF" \
            nohup sh "$APP/deploy/supervisor.sh" >> "$DATA/service.log" 2>&1 < /dev/null &
        echo $! > "$PIDF"
        echo "started supervisor pid $(cat "$PIDF"), log $DATA/service.log"
        check
    fi
fi
