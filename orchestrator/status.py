"""Health and queue view for the service.

    python -m orchestrator.status --base-dir DIR | --config FILE [--json] [--check]

Prints queue depth, completed and failed counts with failure kinds, worker count,
service liveness and the last error. Reads the database read-only; it never
modifies state and works while the service is running or stopped.

--check prints one line and exits 0 only if the service heartbeat is fresh and its
process exists, 1 otherwise. --json prints one machine-readable object.
"""
import argparse
import json
import os
import sqlite3
import sys
import time

from .submit import resolve_base_dir, SubmitError

STALE_AFTER = 15.0


def _read_json(path):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def _pid_alive(pid):
    if not isinstance(pid, int) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def collect(base_dir, now=None):
    now = time.time() if now is None else now
    inbox = os.path.join(base_dir, "inbox")
    out = {"base_dir": base_dir, "time": now}
    try:
        out["inbox_waiting"] = len([x for x in os.listdir(inbox)
                                    if x.endswith(".json") and os.path.isfile(os.path.join(inbox, x))])
    except OSError:
        out["inbox_waiting"] = 0
    try:
        out["inbox_rejected"] = len([x for x in os.listdir(os.path.join(inbox, "rejected"))
                                     if not x.endswith(".reason")])
    except OSError:
        out["inbox_rejected"] = 0
    counts, db_error = {}, None
    db = os.path.join(base_dir, "db", "state.db")
    if os.path.exists(db):
        try:
            c = sqlite3.connect("file:%s?mode=ro" % db, uri=True, timeout=3)
            try:
                counts = dict(c.execute("SELECT status, count(*) FROM tasks GROUP BY status").fetchall())
            finally:
                c.close()
        except sqlite3.Error as e:
            db_error = str(e)
    out["tasks"] = counts
    out["queue_depth"] = int(counts.get("queued", 0)) + int(counts.get("running", 0))
    out["completed"] = int(counts.get("completed", 0))
    out["failed"] = int(counts.get("failed", 0))
    kinds, last_fail = {}, None
    rdir = os.path.join(base_dir, "results")
    try:
        names = os.listdir(rdir)
    except OSError:
        names = []
    for n in names:
        if not n.endswith(".json"):
            continue
        r = _read_json(os.path.join(rdir, n))
        if isinstance(r, dict) and r.get("status") == "failed":
            k = r.get("failure_kind") or "unknown"
            kinds[k] = kinds.get(k, 0) + 1
            last_fail = {"id": r.get("id"), "kind": k, "error": r.get("error")}
    out["failure_kinds"] = kinds
    out["last_failure"] = last_fail
    if db_error:
        out["db_error"] = db_error
    st = _read_json(os.path.join(base_dir, "status.json"))
    service = {"alive": False, "state": "not started"}
    if isinstance(st, dict):
        age = now - float(st.get("updated_at") or 0)
        alive = st.get("state") in ("running", "draining") and age <= STALE_AFTER \
            and _pid_alive(st.get("pid"))
        service = {"alive": bool(alive), "state": st.get("state"), "pid": st.get("pid"),
                   "heartbeat_age_seconds": round(age, 1), "model": st.get("model"),
                   "workers": st.get("workers"), "started_at": st.get("started_at"),
                   "accepted_this_run": st.get("accepted_this_run"),
                   "error_count": st.get("error_count")}
        if not alive and st.get("state") in ("running", "draining"):
            service["state"] = "dead (stale heartbeat or missing process)"
        out["last_error"] = st.get("last_error")
    else:
        out["last_error"] = None
    out["service"] = service
    out["workers"] = service.get("workers") if service["alive"] else 0
    return out


def render(info):
    s = info["service"]
    lines = ["service:   %s%s" % ("RUNNING" if s["alive"] else "NOT RUNNING",
                                   "" if s["alive"] else " (%s)" % s["state"])]
    if s["alive"]:
        lines.append("           pid %s, model %s, heartbeat %.1fs ago"
                     % (s["pid"], s["model"], s["heartbeat_age_seconds"]))
    lines.append("workers:   %s" % info["workers"])
    lines.append("queue:     %d (inbox waiting %d, rejected %d) tasks %s"
                 % (info["queue_depth"], info["inbox_waiting"], info["inbox_rejected"],
                    info["tasks"] or "{}"))
    lines.append("completed: %d" % info["completed"])
    fk = ", ".join("%s=%d" % kv for kv in sorted(info["failure_kinds"].items()))
    lines.append("failed:    %d%s" % (info["failed"], " (%s)" % fk if fk else ""))
    le = info.get("last_error")
    lines.append("last error: %s" % ("none" if not le else "%s: %s (%s)" % (
        le.get("type"), le.get("message"),
        time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(le.get("at", 0))))))
    lf = info.get("last_failure")
    if lf:
        lines.append("last failed task: %s [%s] %s" % (lf["id"], lf["kind"], lf["error"]))
    if info.get("db_error"):
        lines.append("DATABASE ERROR: %s" % info["db_error"])
    return "\n".join(lines)


def main(argv=None):
    ap = argparse.ArgumentParser(prog="python -m orchestrator.status")
    ap.add_argument("--base-dir")
    ap.add_argument("--config")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--check", action="store_true")
    try:
        a = ap.parse_args(sys.argv[1:] if argv is None else argv)
    except SystemExit as e:
        return 2 if e.code else 0
    try:
        base = resolve_base_dir(a.base_dir, a.config)
    except SubmitError as e:
        print("error: %s" % e, file=sys.stderr)
        return 2
    info = collect(base)
    if a.check:
        s = info["service"]
        print("OK pid %s" % s["pid"] if s["alive"] else "DOWN: %s" % s["state"])
        return 0 if s["alive"] else 1
    print(json.dumps(info, sort_keys=True, indent=2) if a.json else render(info))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
