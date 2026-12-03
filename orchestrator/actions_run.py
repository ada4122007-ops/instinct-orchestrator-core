"""One-shot run helpers for the scheduled GitHub Actions deployment.

    python -m orchestrator.actions_run prepare --state DIR --queue DIR --config-out FILE
    python -m orchestrator.actions_run report  --state DIR [--since EPOCH] [--summary FILE]

A scheduled run is one drain, not a daemon: the service is started with
``exit_when_idle`` so it answers everything waiting and exits. ``prepare`` writes that
config and copies the declarative queue (``queue/*.json`` in the repository) into the
run's inbox; ``report`` reads the state the run left behind, prints a markdown summary
for the run page, and exits non-zero when the run itself is broken.

State lives outside the checkout (a branch of its own, restored and saved by the
workflow), so a run never has to trust that the runner kept anything.
"""
import argparse
import json
import os
import shutil
import sys

from . import status as status_mod

REDACT_ENV = ["GEMINI_API_KEY", "GROQ_API_KEY", "OPENROUTER_API_KEY"]


def data_dir(state_dir):
    return os.path.join(state_dir, "data")


def build_config(state_dir, max_run_seconds=900, workers=1, attempt_timeout=120.0):
    # "gate" is on for every scheduled run: nothing completes without code checks and an
    # independent reviewer (orchestrator/gate.py).
    """The service config for one scheduled drain run."""
    return {
        "base_dir": data_dir(state_dir),
        "model": "auto",
        "workers": workers,
        "max_queue": 50,
        "max_tasks_per_run": 20,
        "attempt_timeout": attempt_timeout,
        "max_attempts": 3,
        "lease_seconds": 60,
        "shutdown_grace": 20,
        "poll_interval": 0.2,
        "exit_when_idle": True,
        "max_run_seconds": max_run_seconds,
        "redact": {"env": list(REDACT_ENV)},
        "gate": {"enabled": True, "reviewer_timeout": 25.0, "max_reviewer_calls": 40,
                 "max_reviewer_chars": 400000},
    }


def _queue_docs(queue_dir):
    """(name, doc, error) for every *.json in the queue directory, in name order."""
    out = []
    try:
        names = sorted(n for n in os.listdir(queue_dir) if n.endswith(".json"))
    except OSError as e:
        raise SystemExit("cannot read queue directory %s: %s" % (queue_dir, e))
    for name in names:
        path = os.path.join(queue_dir, name)
        if not os.path.isfile(path):
            continue
        try:
            with open(path) as f:
                doc = json.load(f)
        except ValueError as e:
            out.append((name, None, "not valid JSON: %s" % e))
            continue
        if not isinstance(doc, dict):
            out.append((name, None, "not a JSON object"))
            continue
        prompt = doc.get("prompt")
        if not isinstance(prompt, str) or not prompt.strip():
            out.append((name, None, "no prompt"))
            continue
        out.append((name, doc, None))
    return out


def seed(state_dir, queue_dir):
    """Copy the declarative queue into the run's inbox, once per task file.

    Submission is idempotent by task id, so a file that already ran is harmless; it is
    skipped anyway so a run does not churn the inbox and re-report old work as new.
    """
    inbox = os.path.join(data_dir(state_dir), "inbox")
    accepted = os.path.join(inbox, "accepted")
    rejected = os.path.join(inbox, "rejected")
    for d in (inbox, accepted, rejected):
        os.makedirs(d, exist_ok=True)
    seeded, skipped, invalid = [], [], []
    for name, doc, error in _queue_docs(queue_dir):
        if error:
            invalid.append({"file": name, "reason": error})
            continue
        if os.path.exists(os.path.join(accepted, name)):
            skipped.append({"file": name, "reason": "already submitted by an earlier run"})
            continue
        if os.path.exists(os.path.join(rejected, name)):
            skipped.append({"file": name, "reason": "refused by an earlier run"})
            continue
        if os.path.exists(os.path.join(inbox, name)):
            skipped.append({"file": name, "reason": "already waiting in the inbox"})
            continue
        shutil.copyfile(os.path.join(queue_dir, name), os.path.join(inbox, name))
        seeded.append({"file": name, "id": doc.get("id") or name[:-5]})
    return {"seeded": seeded, "skipped": skipped, "invalid": invalid}


def prepare(state_dir, queue_dir, config_out, max_run_seconds=900, workers=1):
    os.makedirs(data_dir(state_dir), exist_ok=True)
    cfg = build_config(state_dir, max_run_seconds=max_run_seconds, workers=workers)
    parent = os.path.dirname(os.path.abspath(config_out))
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(config_out, "w") as f:
        json.dump(cfg, f, indent=2, sort_keys=True)
        f.write("\n")
    out = seed(state_dir, queue_dir)
    out["config"] = config_out
    out["base_dir"] = cfg["base_dir"]
    return out


def checkpoint(state_dir):
    """Make the database safe to commit: fold the write-ahead log in and prove it is sound.

    A run that is killed mid-write can leave a journal that a later process cannot open. The
    state branch is the only copy, so a corrupt database is not committed: the check fails
    and the previous snapshot stays. Returns (ok, message).
    """
    db = os.path.join(data_dir(state_dir), "db", "state.db")
    if not os.path.exists(db):
        return True, "no database yet"
    import sqlite3
    try:
        conn = sqlite3.connect(db, timeout=10)
        try:
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            row = conn.execute("PRAGMA quick_check").fetchone()
        finally:
            conn.close()
    except sqlite3.Error as e:
        return False, "database unreadable: %s" % e
    if not row or row[0] != "ok":
        return False, "database failed its integrity check: %s" % (row[0] if row else "no result")
    return True, "database ok"


def _read_json(path):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def read_results(state_dir):
    rdir = os.path.join(data_dir(state_dir), "results")
    out = []
    try:
        names = sorted(os.listdir(rdir))
    except OSError:
        return out
    for name in names:
        if not name.endswith(".json"):
            continue
        doc = _read_json(os.path.join(rdir, name))
        if isinstance(doc, dict):
            doc["_path"] = os.path.join(rdir, name)
            doc["_mtime"] = os.path.getmtime(doc["_path"])
            out.append(doc)
    return out


def _short(value, limit=160):
    if value is None:
        return ""
    text = value if isinstance(value, str) else json.dumps(value, sort_keys=True)
    text = " ".join(str(text).split())
    return text if len(text) <= limit else text[:limit - 3] + "..."


def report(state_dir, since=None, summary_path=None):
    """Summarise one run. Returns (exit_code, text, markdown)."""
    base = data_dir(state_dir)
    info = status_mod.collect(base)
    st = _read_json(os.path.join(base, "status.json"))
    results = read_results(state_dir)
    problems = []

    if not isinstance(st, dict):
        problems.append("the service never wrote a heartbeat (no status.json)")
        st = {}
    if info.get("db_error"):
        problems.append("the state database could not be read: %s" % info["db_error"])
    if info.get("inbox_rejected"):
        reasons = []
        rdir = os.path.join(base, "inbox", "rejected")
        for name in sorted(os.listdir(rdir)):
            if name.endswith(".reason"):
                r = _read_json(os.path.join(rdir, name)) or {}
                reasons.append("%s: %s" % (name[:-7], r.get("reason")))
        problems.append("%d queued task file(s) were refused: %s"
                        % (info["inbox_rejected"], "; ".join(reasons) or "no reason recorded"))
    completed = len([d for d in results if d.get("status") == "completed"])
    if completed < int(info.get("completed") or 0):
        problems.append("%d completed task(s) in the database have no result file"
                        % (int(info.get("completed") or 0) - completed))
    new_failures = [d for d in results if d.get("status") == "failed"
                    and (since is None or d.get("_mtime", 0) >= since)]
    if new_failures:
        problems.append("%d task(s) failed in this run: %s" % (
            len(new_failures), "; ".join("%s [%s] %s" % (d.get("id"),
                                                        d.get("failure_kind") or "unknown",
                                                        _short(d.get("error"), 120))
                                         for d in new_failures)))
    if isinstance(st, dict) and st.get("state") not in ("stopped", "draining"):
        problems.append("the service did not stop cleanly (last state %r)" % (st.get("state"),))

    state_name = st.get("state") or "not started"
    lines = []
    lines.append("service:   %s (model %s, workers %s)" % (
        state_name, st.get("model") or "?", st.get("workers") or "?"))
    if st.get("started_at") and st.get("updated_at"):
        lines.append("ran:       %.1fs" % max(0.0, float(st["updated_at"]) - float(st["started_at"])))
    lines.append("queue:     %d waiting, %d refused; tasks %s" % (
        info["inbox_waiting"], info["inbox_rejected"], info["tasks"] or "{}"))
    lines.append("results:   %d completed, %d failed" % (
        completed, len([d for d in results if d.get("status") == "failed"])))
    if info.get("last_error"):
        e = info["last_error"]
        lines.append("last error: %s: %s" % (e.get("type"), e.get("message")))
    for p in problems:
        lines.append("PROBLEM:   %s" % p)
    if not problems:
        lines.append("health:    OK")

    md = ["## orchestrator scheduled run", "", "```"]
    md.extend(lines)
    md.append("```")
    if results:
        md.append("")
        md.append("| task | status | verification | answer |")
        md.append("| --- | --- | --- | --- |")
        for doc in results[-20:]:
            ver = "verified (%s)" % doc.get("verifier") if doc.get("verified") else \
                "NOT verified (%s)" % _short(doc.get("reason"), 80)
            md.append("| %s | %s | %s | %s |" % (
                doc.get("id"), doc.get("status"), ver,
                _short(doc.get("output") if doc.get("status") == "completed" else doc.get("error"))))
    text = "\n".join(lines)
    markdown = "\n".join(md) + "\n"
    if summary_path:
        with open(summary_path, "a") as f:
            f.write(markdown)
    return (1 if problems else 0), text, markdown


def main(argv=None):
    ap = argparse.ArgumentParser(prog="python -m orchestrator.actions_run")
    sub = ap.add_subparsers(dest="cmd")
    p = sub.add_parser("prepare", help="write the run config and seed the inbox from queue/")
    p.add_argument("--state", required=True)
    p.add_argument("--queue", required=True)
    p.add_argument("--config-out", required=True)
    p.add_argument("--max-run-seconds", type=int, default=900)
    p.add_argument("--workers", type=int, default=1)
    p.add_argument("--json", action="store_true")
    r = sub.add_parser("report", help="summarise the run and exit non-zero when it is broken")
    r.add_argument("--state", required=True)
    r.add_argument("--since", type=float, default=None,
                   help="epoch seconds the run started; a failure at or after it is new")
    r.add_argument("--summary", default=None, help="append markdown to this file ($GITHUB_STEP_SUMMARY)")
    r.add_argument("--json", action="store_true")
    c = sub.add_parser("checkpoint", help="fold the WAL in and verify the state database before saving it")
    c.add_argument("--state", required=True)
    args = ap.parse_args(argv)
    if args.cmd == "prepare":
        out = prepare(args.state, args.queue, args.config_out,
                      max_run_seconds=args.max_run_seconds, workers=args.workers)
        if args.json:
            print(json.dumps(out, indent=2, sort_keys=True))
        else:
            print("config: %s" % out["config"])
            print("base_dir: %s" % out["base_dir"])
            for item in out["seeded"]:
                print("seeded: %s (id %s)" % (item["file"], item["id"]))
            for item in out["skipped"]:
                print("skipped: %s (%s)" % (item["file"], item["reason"]))
            for item in out["invalid"]:
                print("INVALID: %s (%s)" % (item["file"], item["reason"]))
        return 0 if not out["invalid"] else 2
    if args.cmd == "checkpoint":
        ok, message = checkpoint(args.state)
        print(("ok: " if ok else "FAILED: ") + message)
        return 0 if ok else 1
    if args.cmd == "report":
        code, text, _md = report(args.state, since=args.since, summary_path=args.summary)
        if args.json:
            print(json.dumps({"ok": code == 0, "text": text}, indent=2, sort_keys=True))
        else:
            print(text)
        return code
    ap.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
