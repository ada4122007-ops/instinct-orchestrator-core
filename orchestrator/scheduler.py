"""Scheduling engine: eligibility, ordering, worker matching, bounded dispatch.

The scheduler is a pure planner. It reads durable state (TaskCore rows + orchestration
metadata) and returns an ordered plan of (task, worker) pairs; it never claims,
starts or mutates anything. The orchestrator executes the plan, so every decision
is made in one place and can be recorded in one place.

Ordering: effective priority (base priority + aging bonus), then enqueue time, then
task id. Aging is what prevents starvation: a priority-0 task that has waited long
enough eventually outranks a fresh priority-10 task, and the bonus is capped so a
high-priority task can never be starved by the cap itself.

Eligibility is evaluated per task, not just at the head of the queue, so one
dependency-blocked task cannot stall everything behind it.
"""
import json

from . import models


class Eligibility:
    __slots__ = ("ok", "code", "reasons", "blocked_by", "failed_deps", "missing_deps")

    def __init__(self, ok, code, reasons=(), blocked_by=(), failed_deps=(), missing_deps=()):
        self.ok = ok
        self.code = code
        self.reasons = list(reasons)
        self.blocked_by = list(blocked_by)
        self.failed_deps = list(failed_deps)
        self.missing_deps = list(missing_deps)

    def __repr__(self):
        return "Eligibility(%s, %r)" % (self.code, self.reasons)


class Scheduler:
    def __init__(self, core, store, registry, clock, *, aging_interval=60.0, aging_step=1,
                 max_aging=50):
        self.core = core
        self.store = store
        self.registry = registry
        self.clock = clock
        self.aging_interval = float(aging_interval or 0.0)
        self.aging_step = int(aging_step)
        self.max_aging = int(max_aging)

    # -- reads ----------------------------------------------------------
    def rows(self):
        out = {}
        for r in self.core.db.execute("SELECT rowid AS _seq, * FROM tasks"):
            out[r["id"]] = dict(r)
        return out

    def row(self, task_id):
        try:
            return self.core.get(task_id)
        except Exception:
            return None

    def spec(self, meta, row=None):
        s = models.TaskSpec.from_row(meta)
        if row is not None:
            s.max_attempts = int(row["max_attempts"])
            try:
                s.payload = json.loads(row["payload"])
            except (TypeError, ValueError):
                s.payload = None
        return s

    def dependency_state(self, spec, rows):
        blocked, failed, missing = [], [], []
        for dep in spec.depends_on:
            r = rows.get(dep)
            if r is None:
                missing.append(dep)
            elif r["status"] == "completed":
                continue
            elif r["status"] in ("failed", "cancelled"):
                failed.append((dep, r["status"]))
            else:
                blocked.append((dep, r["status"]))
        return blocked, failed, missing

    def effective_priority(self, spec, now):
        return spec.effective_priority(now, self.aging_interval, self.aging_step, self.max_aging)

    # -- eligibility ----------------------------------------------------
    def eligibility(self, spec, row, rows, now, loads=None):
        loads = loads if loads is not None else self.store.live_loads()
        if row is None:
            return Eligibility(False, "missing", ["task row not found"])
        if row["status"] != "queued":
            return Eligibility(False, "not_queued", ["task is %s" % row["status"]])
        blocked, failed, missing = self.dependency_state(spec, rows)
        if failed:
            return Eligibility(False, "dependency_failed",
                               ["dependency %s is %s" % (d, s) for d, s in failed],
                               blocked, failed, missing)
        if missing:
            return Eligibility(False, "blocked_dependency",
                               ["dependency %s does not exist" % d for d in missing],
                               blocked, failed, missing)
        if blocked:
            return Eligibility(False, "blocked_dependency",
                               ["waiting for %s (%s)" % (d, s) for d, s in blocked],
                               blocked, failed, missing)
        meta = self.store.get_task(spec.task_id) or {}
        backoff_until = meta.get("backoff_until")
        if backoff_until and backoff_until > now:
            return Eligibility(False, "backoff",
                               ["retry backoff until %.3f (%.1fs left)"
                                % (backoff_until, backoff_until - now)])
        if spec.deadline is not None and now >= spec.deadline:
            return Eligibility(False, "deadline_passed",
                               ["deadline %.3f passed at %.3f" % (spec.deadline, now)])
        banned = set(json.loads(meta.get("banned_workers") or "[]"))
        if not self.registry.eligible(spec.requires, loads, banned=banned, require_runner=True):
            return Eligibility(False, "no_worker",
                               self.registry.why_no_worker(spec.requires, loads, banned=banned))
        return Eligibility(True, "ready", ["eligible"])

    # -- planning -------------------------------------------------------
    def ready(self, now=None, loads=None):
        now = self.clock() if now is None else now
        loads = loads if loads is not None else self.store.live_loads()
        rows = self.rows()
        out = []
        for meta in self.store.all_tasks():
            row = rows.get(meta["task_id"])
            if row is None or row["status"] != "queued":
                continue
            spec = self.spec(meta, row)
            el = self.eligibility(spec, row, rows, now, loads)
            out.append((spec, row, el))
        out.sort(key=lambda t: (-self.effective_priority(t[0], now),
                                t[1]["created_at"], t[1]["_seq"], t[0].task_id))
        return out

    def plan(self, capacity, now=None, loads=None):
        """Return [(spec, worker_row)] to dispatch right now. Respects capacity,
        capabilities, per-worker concurrency, dependency state and backoff."""
        now = self.clock() if now is None else now
        loads = dict(loads if loads is not None else self.store.live_loads())
        plan = []
        if capacity <= 0:
            return plan
        for spec, row, el in self.ready(now, loads):
            if capacity <= 0:
                break
            if not el.ok:
                continue
            meta = self.store.get_task(spec.task_id) or {}
            banned = set(json.loads(meta.get("banned_workers") or "[]"))
            worker = self.registry.choose(spec.requires, loads, banned=banned)
            if worker is None:
                continue
            plan.append((spec, worker))
            loads[worker["worker_id"]] = loads.get(worker["worker_id"], 0) + 1
            capacity -= 1
        return plan

    # -- diagnostics ----------------------------------------------------
    def explain(self, task_id, now=None):
        now = self.clock() if now is None else now
        loads = self.store.live_loads()
        rows = self.rows()
        row = rows.get(task_id)
        meta = self.store.get_task(task_id)
        if row is None and meta is None:
            return {"task_id": task_id, "error": "unknown task"}
        if meta is None:
            return {"task_id": task_id, "status": row["status"] if row else None,
                    "error": "no orchestration metadata (adopt on next recovery)"}
        spec = self.spec(meta, row)
        out = {
            "task_id": task_id,
            "status": row["status"] if row else "missing",
            "priority": spec.priority,
            "effective_priority": self.effective_priority(spec, now),
            "requires": list(spec.requires),
            "depends_on": list(spec.depends_on),
            "attempts": row["attempts"] if row else None,
            "max_attempts": row["max_attempts"] if row else None,
            "deadline": spec.deadline,
            "backoff_until": meta.get("backoff_until"),
            "last_failure_kind": meta.get("last_failure_kind"),
            "verification_status": meta.get("verification_status"),
            "verification_failures": meta.get("verification_failures"),
            "banned_workers": json.loads(meta.get("banned_workers") or "[]"),
            "dispatched_count": meta.get("dispatched_count"),
        }
        if row is not None and row["status"] == "queued":
            el = self.eligibility(spec, row, rows, now, loads)
            out["state"] = "ready" if el.ok else el.code
            out["reasons"] = el.reasons
            out["blocked_by"] = el.blocked_by
            out["failed_deps"] = el.failed_deps
            out["missing_deps"] = el.missing_deps
            ahead = [s.task_id for s, r, e in self.ready(now, loads)
                     if e.ok and s.task_id != task_id
                     and (-self.effective_priority(s, now), r["created_at"], r["_seq"], s.task_id)
                     < (-self.effective_priority(spec, now), row["created_at"], row["_seq"], task_id)]
            out["ahead_in_queue"] = len(ahead)
            if spec.requires:
                out["capable_workers"] = [w["worker_id"] for w in
                                          self.registry.eligible(spec.requires, {})]
        elif row is not None and row["status"] == "running":
            a = self.store.last_assignment(task_id)
            out["state"] = "verifying" if a and a["state"] == "verifying" else "running"
            out["assignment"] = None if a is None else {
                "assignment_id": a["assignment_id"], "worker_id": a["worker_id"],
                "state": a["state"], "attempt": a["attempt"], "fence": a["fence"],
                "started_at": a["started_at"], "heartbeat_at": a["heartbeat_at"],
                "deadline": a["deadline"]}
        else:
            out["state"] = row["status"] if row else "missing"
            out["error"] = row["error"] if row else None
        return out
