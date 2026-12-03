"""Worker registry: identity, capabilities, availability, load, health and selection.

The registry owns *who can do what*. It never executes anything; the runner bound
to a worker id is what actually runs a task (see workers.py). Durable worker
records live in orch_workers so the audit trail survives a restart; the runner
bindings are process-local by nature (a restarted orchestrator cannot inherit
another process's threads or children) and are re-established when a worker
registers again.
"""
import json

from . import models


class RegistryError(Exception):
    pass


class WorkerRegistry:
    def __init__(self, store, clock, *, worker_ttl=60.0, quarantine_threshold=3, instance_id=None):
        if worker_ttl <= 0:
            raise RegistryError("worker_ttl must be > 0")
        if quarantine_threshold < 1:
            raise RegistryError("quarantine_threshold must be >= 1")
        self.store = store
        self.clock = clock
        self.worker_ttl = float(worker_ttl)
        self.quarantine_threshold = int(quarantine_threshold)
        self.instance_id = instance_id
        self._runners = {}

    # -- registration ---------------------------------------------------
    def register(self, worker_id, *, capabilities=(), max_concurrency=1, runner=None,
                 status=models.WORKER_ONLINE, metadata=None, note=None, now=None):
        now = self.clock() if now is None else now
        spec = models.WorkerSpec(worker_id, capabilities=capabilities,
                                 max_concurrency=max_concurrency, status=status,
                                 metadata=metadata, instance_id=self.instance_id, note=note)
        row = self.store.put_worker(spec, now=now)
        if runner is not None:
            self._runners[worker_id] = runner
        self.store.update_worker(worker_id, last_heartbeat_at=now, status=status,
                                 consecutive_failures=0)
        self.store.event("worker_registered", worker_id=worker_id,
                         detail={"capabilities": sorted(spec.capabilities),
                                 "max_concurrency": spec.max_concurrency,
                                 "runner": type(runner).__name__ if runner else None,
                                 "instance_id": self.instance_id})
        return self.store.get_worker(worker_id)

    def unregister(self, worker_id, *, drain=False, reason="", now=None):
        now = self.clock() if now is None else now
        row = self.store.get_worker(worker_id)
        if row is None or row["status"] == models.WORKER_REMOVED:
            raise RegistryError("unknown or already removed worker %r" % (worker_id,))
        if drain:
            self.store.update_worker(worker_id, status=models.WORKER_DRAINING,
                                     note=reason or row["note"])
            self.store.event("worker_draining", worker_id=worker_id, detail={"reason": reason})
            return self.store.get_worker(worker_id)
        self._runners.pop(worker_id, None)
        self.store.update_worker(worker_id, status=models.WORKER_REMOVED, note=reason or row["note"])
        self.store.event("worker_unregistered", worker_id=worker_id, detail={"reason": reason})
        return self.store.get_worker(worker_id)

    def get(self, worker_id):
        return self.store.get_worker(worker_id)

    def runner(self, worker_id):
        return self._runners.get(worker_id)

    def bind(self, worker_id, runner):
        self._runners[worker_id] = runner

    def workers(self, include_removed=False):
        return self.store.list_workers(include_removed=include_removed)

    # -- liveness / health ---------------------------------------------
    def heartbeat(self, worker_id, now=None, note=None):
        now = self.clock() if now is None else now
        row = self.store.get_worker(worker_id)
        if row is None or row["status"] == models.WORKER_REMOVED:
            return False
        fields = {"last_heartbeat_at": now}
        if note is not None:
            fields["note"] = note
        self.store.update_worker(worker_id, **fields)
        return True

    def set_status(self, worker_id, status, reason="", now=None):
        if status not in models.WORKER_STATUSES:
            raise RegistryError("bad worker status %r" % (status,))
        row = self.store.get_worker(worker_id)
        if row is None:
            raise RegistryError("unknown worker %r" % (worker_id,))
        if row["status"] == status:
            return row
        self.store.update_worker(worker_id, status=status)
        self.store.event("worker_status", worker_id=worker_id,
                         detail={"from": row["status"], "to": status, "reason": reason})
        return self.store.get_worker(worker_id)

    def expire_unresponsive(self, now=None):
        """Workers that stopped reporting are taken out of rotation (no new work).

        Their in-flight tasks are NOT failed here: an assignment's own heartbeat and
        lease decide that, so a busy worker is never punished for a quiet registry.
        """
        now = self.clock() if now is None else now
        out = []
        for row in self.store.list_workers():
            if row["status"] != models.WORKER_ONLINE:
                continue
            last = row["last_heartbeat_at"]
            if last is None or now - last > self.worker_ttl:
                self.store.update_worker(row["worker_id"], status=models.WORKER_OFFLINE)
                self.store.event("worker_expired", worker_id=row["worker_id"],
                                 detail={"last_heartbeat_at": last, "ttl": self.worker_ttl})
                out.append(row["worker_id"])
        return out

    def record_result(self, worker_id, ok, now=None):
        now = self.clock() if now is None else now
        row = self.store.get_worker(worker_id)
        if row is None:
            return None
        if ok:
            self.store.update_worker(worker_id, consecutive_failures=0,
                                     total_successes=int(row["total_successes"]) + 1,
                                     last_heartbeat_at=now)
            if row["status"] == models.WORKER_QUARANTINED:
                # a success is evidence the worker recovered
                self.store.update_worker(worker_id, status=models.WORKER_ONLINE)
                self.store.event("worker_recovered", worker_id=worker_id,
                                 detail={"after_success": True})
            return self.store.get_worker(worker_id)
        n = int(row["consecutive_failures"]) + 1
        fields = {"consecutive_failures": n,
                  "total_failures": int(row["total_failures"]) + 1}
        if n >= self.quarantine_threshold and row["status"] == models.WORKER_ONLINE:
            fields["status"] = models.WORKER_QUARANTINED
        self.store.update_worker(worker_id, **fields)
        if fields.get("status") == models.WORKER_QUARANTINED:
            self.store.event("worker_quarantined", worker_id=worker_id,
                             detail={"consecutive_failures": n,
                                     "threshold": self.quarantine_threshold})
        return self.store.get_worker(worker_id)

    def reset_quarantine(self, worker_id, now=None):
        self.store.update_worker(worker_id, status=models.WORKER_ONLINE, consecutive_failures=0,
                                 last_heartbeat_at=self.clock() if now is None else now)
        self.store.event("worker_reset", worker_id=worker_id)

    # -- selection ------------------------------------------------------
    def eligible(self, requires, loads, banned=(), require_runner=False):
        """Workers that may take a task with `requires`, best first.

        Order: lowest load ratio, then least recently assigned (round-robin
        fairness), then worker_id for determinism.
        """
        rows = []
        for row in self.store.list_workers():
            if row["status"] != models.WORKER_ONLINE:
                continue
            if row["worker_id"] in banned:
                continue
            if require_runner and row["worker_id"] not in self._runners:
                continue
            caps = set(json.loads(row["capabilities"]))
            if not set(requires) <= caps:
                continue
            load = loads.get(row["worker_id"], 0)
            if load >= int(row["max_concurrency"]):
                continue
            ratio = load / float(row["max_concurrency"])
            rows.append((ratio, row["last_assigned_at"] or 0.0, row["worker_id"], row))
        rows.sort(key=lambda x: (x[0], x[1], x[2]))
        return [r[3] for r in rows]

    def choose(self, requires, loads, banned=()):
        cands = self.eligible(requires, loads, banned=banned, require_runner=True)
        return (cands[0] if cands else None)

    def why_no_worker(self, requires, loads, banned=()):
        """Human-readable diagnosis of why nothing can take this task."""
        reasons = []
        workers = self.store.list_workers()
        if not workers:
            return ["no workers registered"]
        caps = set(requires)
        by_status = {}
        for row in workers:
            by_status.setdefault(row["status"], []).append(row["worker_id"])
        capable = [r for r in workers if caps <= set(json.loads(r["capabilities"]))]
        if not capable:
            have = sorted({c for r in workers for c in json.loads(r["capabilities"])})
            reasons.append("no worker has capabilities %s (available: %s)"
                           % (sorted(caps), have))
            return reasons
        if banned:
            blocked = [r["worker_id"] for r in capable if r["worker_id"] in banned]
            if blocked:
                reasons.append("capable workers banned for this task: %s" % sorted(blocked))
        for status in (models.WORKER_ONLINE, models.WORKER_DRAINING,
                       models.WORKER_QUARANTINED, models.WORKER_OFFLINE):
            ids = [r["worker_id"] for r in capable if r["status"] == status]
            if not ids:
                continue
            if status == models.WORKER_ONLINE:
                full = [i for i in ids if loads.get(i, 0) >=
                        int(next(r for r in capable if r["worker_id"] == i)["max_concurrency"])]
                free_unbound = [i for i in ids if i not in full and i not in self._runners]
                if full:
                    reasons.append("capable workers at capacity: %s" % sorted(full))
                if free_unbound:
                    reasons.append("capable workers have no runner bound: %s" % sorted(free_unbound))
            else:
                reasons.append("capable workers are %s: %s" % (status, sorted(ids)))
        if not reasons:
            reasons.append("capable workers exist but none is selectable")
        return reasons

    def snapshot(self, loads=None):
        loads = loads if loads is not None else self.store.live_loads()
        out = []
        for row in self.store.list_workers(include_removed=True):
            out.append({
                "worker_id": row["worker_id"],
                "capabilities": json.loads(row["capabilities"]),
                "max_concurrency": int(row["max_concurrency"]),
                "status": row["status"],
                "load": loads.get(row["worker_id"], 0),
                "consecutive_failures": int(row["consecutive_failures"]),
                "total_successes": int(row["total_successes"]),
                "total_failures": int(row["total_failures"]),
                "last_heartbeat_at": row["last_heartbeat_at"],
                "runner": type(self._runners.get(row["worker_id"])).__name__
                if row["worker_id"] in self._runners else None,
            })
        return out
