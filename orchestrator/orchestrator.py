"""P2 orchestrator: autonomous task execution above the P1 TaskCore.

Responsibilities
----------------
* submit  - validate, persist and enqueue a task (TaskCore is the durable queue)
* dispatch- pick eligible tasks and suitable workers, claim, start an attempt
* watch   - heartbeats, leases, deadlines, stalls, crashes
* verify  - independent verification before anything is called complete
* recover - retries with backoff, reassignment, lease expiry, restart reconciliation
* explain - status, per-task diagnosis, and a replayable audit history

Boundaries
----------
TaskCore owns task state, attempts, fences, leases and its audit log. This module
never writes TaskCore's tables; it calls TaskCore's public API. Orchestration
metadata (priority, dependencies, acceptance, assignment/verification history)
lives in orch_* tables in the same database file (see store.py).

Single-orchestrator ownership: one instance at a time owns the database via an
ownership lease (orch_owner) acquired atomically on start/tick and renewed each
tick - and continuously in the background while a long operation (a blocking
verification, a long tick, recovery, shutdown handling) runs, so a live owner
never looks dead mid-operation. A second active instance cannot acquire the
lease or mutate orchestration state; reads stay open to anyone. See
_ensure_owner. Ownership identity is the lease token, never the instance_id.

Write fencing: holding the lease once is not enough. Every mutating
transaction - orchestration metadata via OrchestrationStore.tx and task state
via TaskCore's write_fence hook - re-validates the orch_owner row inside the
write transaction itself, so an orchestrator that lost ownership cannot write,
even in the race window between an ownership check and a write. close()
releases the lease only after all shutdown writes are done.

Worker isolation: workers only ever see a payload plus paths inside their own
scratch directory. They never receive the database path, the TaskCore handle, or
any credential, and they cannot complete a task themselves - only the orchestrator
holds the attempt id + fence and calls TaskCore.
"""
import json
import math
import os
import signal
import tempfile
import threading
import time
import uuid

from taskcore import (TaskCore, TaskError, StaleAttempt, IllegalTransition, NotFound,
                      ValidationError)
from taskcore import FencingError as CoreFencingError

from . import models, policy, workers
from .registry import WorkerRegistry, RegistryError
from .scheduler import Scheduler
from .store import (OrchestrationStore, StoreError, DuplicateActiveAssignment,
                    OwnershipConflict, FencingError)
from .verification import VerificationEngine, VerificationContext


class OrchestratorError(Exception):
    pass


class OwnershipError(OrchestratorError):
    """This instance does not own the database: a different, still-live
    orchestrator holds the ownership lease, so this instance must not mutate
    orchestration state. Reads (status/explain/history/report) stay open.
    """

    def __init__(self, instance_id, holder, expires_at):
        self.instance_id = instance_id
        self.holder = holder
        self.expires_at = expires_at
        super().__init__("orchestrator %r does not own this database; it is owned by "
                         "live orchestrator %r (ownership lease expires at %.3f)"
                         % (instance_id, holder, expires_at))


def _json_safe(value):
    """A JSON-only projection of `value` that TaskCore can store verbatim.

    Used only for the completion record: a worker result and a verifier's evidence
    are untrusted/operator-supplied data, and an acceptance policy may pass a value
    the store cannot hold (a datetime, an object, NaN). Coercing it is the same
    treatment the verification record already gets, and it keeps a *verified*
    success from being lost to a storage-format detail.
    """
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else repr(value)
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    return repr(value)


class _LeaseKeeper:
    """Renew one attempt's lease while a blocking step runs inside a tick.

    Verification happens inside a tick, so the per-tick heartbeat cannot run: a
    verifier that takes longer than lease_seconds would let the lease expire and
    the completion would then be rejected as stale, discarding work that had
    already been verified. This renews in the background for the duration of the
    block. It decides nothing and never raises: the completion itself still goes
    through TaskCore's attempt/fence/lease check, which stays authoritative.
    """

    def __init__(self, core, task_id, attempt_id, fence, worker_id, lease_seconds, on_tick=None):
        self.core = core
        self.on_tick = on_tick
        self.task_id = task_id
        self.attempt_id = attempt_id
        self.fence = fence
        self.worker_id = worker_id
        self.interval = max(0.05, float(lease_seconds) / 3.0)
        self.lost = None
        self._stop = threading.Event()
        self._thread = None

    def _loop(self):
        while not self._stop.wait(self.interval):
            try:
                self.core.heartbeat(self.task_id, self.attempt_id, self.fence,
                                    worker=self.worker_id)
            except StaleAttempt as e:
                self.lost = e
                return
            except Exception:  # noqa: BLE001 - a failed renewal is retried next interval
                continue
            if self.on_tick is not None:
                try:
                    self.on_tick()
                except Exception:  # noqa: BLE001 - the other renewals retry next interval
                    continue

    def __enter__(self):
        self._thread = threading.Thread(target=self._loop, daemon=True,
                                        name="lease-%s" % self.task_id)
        self._thread.start()
        return self

    def __exit__(self, *a):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=max(1.0, self.interval))
        return False


class _OwnershipKeeper:
    """Renew the orchestrator's own ownership lease while a long operation runs.

    A tick can block far longer than ownership_ttl - most visibly while an
    external verifier runs inside it, but also during recovery or shutdown
    handling. Without renewal the lease would lapse mid-operation and a second
    orchestrator could take over while this one is still legitimately working.
    This renews in the background for the duration of the block (wall clock,
    matching the lease). It decides nothing and never raises: `lost` records
    that the lease is no longer ours, and the transactional write fence on the
    store stays the authoritative stop for any write after losing ownership.
    """

    def __init__(self, orch):
        self.orch = orch
        self.interval = max(0.05, float(orch.ownership_ttl) / 3.0)
        self.lost = None
        self._stop = threading.Event()
        self._thread = None

    def _loop(self):
        while not self._stop.wait(self.interval):
            o = self.orch
            token = o._owner_token
            if token is None:
                return
            try:
                ok = o.store.owner_heartbeat(o.instance_id, token, o.ownership_ttl)
            except Exception:  # noqa: BLE001 - a failed renewal is retried next interval
                continue
            if not ok:
                self.lost = OwnershipError(o.instance_id, "<another orchestrator>", 0.0)
                return

    def __enter__(self):
        if self.orch._owner_token is not None:
            self._thread = threading.Thread(target=self._loop, daemon=True,
                                            name="ownership-%s" % self.orch.instance_id)
            self._thread.start()
        return self

    def __exit__(self, *a):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=max(1.0, self.interval))
        return False


class SubmitResult:
    __slots__ = ("task_id", "created", "spec", "row")

    def __init__(self, task_id, created, spec=None, row=None):
        self.task_id = task_id
        self.created = created
        self.spec = spec
        self.row = row

    def __repr__(self):
        return "SubmitResult(%r, created=%s)" % (self.task_id, self.created)


class TickReport:
    __slots__ = ("dispatched", "finished", "failed", "retried", "recovered", "abandoned",
                 "cancelled", "notes")

    def __init__(self):
        self.dispatched = 0
        self.finished = 0
        self.failed = 0
        self.retried = 0
        self.recovered = 0
        self.abandoned = 0
        self.cancelled = 0
        self.notes = []

    def __repr__(self):
        return ("TickReport(dispatched=%d, finished=%d, failed=%d, retried=%d, recovered=%d, "
                "abandoned=%d, cancelled=%d)" % (self.dispatched, self.finished, self.failed,
                                                 self.retried, self.recovered, self.abandoned,
                                                 self.cancelled))


class Orchestrator:
    SYSTEM_WORKER = "orch:system"

    def __init__(self, db_path, *, clock=time.time, lease_seconds=30.0, max_inflight=8,
                 aging_interval=60.0, aging_step=1, max_aging=50, worker_ttl=60.0,
                 stall_timeout=None, default_attempt_timeout=None,
                 default_heartbeat_timeout=None, default_progress_timeout=None,
                 retry_policy=None, verification=None, quarantine_threshold=3,
                 instance_id=None, workdir=None, poll_interval=0.02,
                 on_progress_stall="record", env_allow=None, keep_artifacts=False,
                 ownership_ttl=None, allow_spec_command_verifier=False):
        if isinstance(max_inflight, bool) or not isinstance(max_inflight, int) or max_inflight < 1:
            raise OrchestratorError("max_inflight must be an int >= 1")
        if on_progress_stall not in ("record", "fail"):
            raise OrchestratorError("on_progress_stall must be 'record' or 'fail'")
        if stall_timeout is not None and default_progress_timeout is None:
            # `stall_timeout` is the operator-facing name for the same limit; it used to
            # be stored and never used, so --stall-timeout silently did nothing.
            default_progress_timeout = stall_timeout
        self.db_path = os.fspath(db_path)
        self.clock = clock
        self.lease_seconds = float(lease_seconds)
        self.max_inflight = max_inflight
        self.stall_timeout = stall_timeout
        self.default_attempt_timeout = default_attempt_timeout
        self.default_heartbeat_timeout = default_heartbeat_timeout
        self.default_progress_timeout = default_progress_timeout
        self.poll_interval = float(poll_interval)
        self.on_progress_stall = on_progress_stall
        self.keep_artifacts = keep_artifacts
        self.instance_id = instance_id or ("orch-" + uuid.uuid4().hex[:12])
        # Single-orchestrator ownership lease: how long ownership survives without
        # a renewal. Long enough that normal ticking never lapses, short enough
        # that a crashed owner is taken over without operator intervention.
        self.ownership_ttl = (float(ownership_ttl) if ownership_ttl is not None
                              else max(30.0, 3.0 * self.lease_seconds))
        self._owner_token = None
        self.retry_policy = retry_policy or policy.RetryPolicy()
        self.verifier = verification or VerificationEngine()
        self.allow_spec_command_verifier = bool(allow_spec_command_verifier)
        if allow_spec_command_verifier:
            self.verifier.allow_spec_command = True
        self.workdir = workdir or tempfile.mkdtemp(prefix="orch-work-")
        os.makedirs(self.workdir, exist_ok=True)

        self.core = TaskCore(self.db_path, clock=clock, lease_seconds=lease_seconds,
                             write_fence=self._write_fence_hook)
        self.store = OrchestrationStore(self.db_path, clock)
        self.registry = WorkerRegistry(self.store, clock, worker_ttl=worker_ttl,
                                       quarantine_threshold=quarantine_threshold,
                                       instance_id=self.instance_id)
        self.scheduler = Scheduler(self.core, self.store, self.registry, clock,
                                   aging_interval=aging_interval, aging_step=aging_step,
                                   max_aging=max_aging)
        self._lock = threading.RLock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._contexts = {}
        self._stall_noted = {}
        self._closed = False
        self._started = False
        self._recovered = False
        self.tick_count = 0
        self.errors = 0
        self._default_env_allow = env_allow

    # ------------------------------------------------------------------ #
    # lifecycle
    # ------------------------------------------------------------------ #
    def __enter__(self):
        self.start()
        return self

    def __exit__(self, *a):
        self.close()

    def start(self, *, recover=True):
        """Open the database, reconcile with TaskCore and take over running work.

        Starting with recovery acquires the single-orchestrator ownership lease:
        if a *different* orchestrator instance still holds a live lease on this
        database, start raises OwnershipError and this instance stays passive.

        With recover=False this is a read-only open for status/diagnosis: no
        ownership acquisition, no reconciliation, no lease recovery, no worker
        state changes and no 'orchestrator_started' audit event. Read-only does
        NOT mean able-to-write: every mutating call still requires ownership,
        so a second instance opened this way cannot change orchestration state.
        A later tick() acquires ownership (if free) and performs the deferred
        recovery once, becoming the operator of record only when no live owner
        stands in the way.
        """
        with self._lock:
            if self._started:
                return self
            if not recover:
                self._started = True
                self._recovered = False
                return self
            self._ensure_owner()
            self._started = True
            self._recovered = False
            # Recovery can run long (adoption, reconciliation, lease recovery):
            # keep renewing the ownership lease for its whole duration so a
            # slow start cannot look like a crashed one.
            keeper = _OwnershipKeeper(self)
            try:
                with keeper:
                    self.store.meta_set("schema_version", 1)
                    self.store.meta_set("instance_id", self.instance_id)
                    self.store.event("orchestrator_started", detail={
                        "instance_id": self.instance_id, "max_inflight": self.max_inflight,
                        "lease_seconds": self.lease_seconds})
                    self._recover()
                    self._recovered = True
            except FencingError as e:
                self._started = False
                self._ownership_lost(e)
            if keeper.lost is not None:
                self._started = False
                self._ownership_lost(keeper.lost)
        return self

    # ------------------------------------------------------------------ #
    # single-orchestrator ownership
    # ------------------------------------------------------------------ #
    def _write_fence_hook(self, conn):
        """TaskCore write fence: refuse core writes when we no longer hold the
        live ownership lease.

        TaskCore invokes this with its own connection INSIDE its write
        transaction (BEGIN IMMEDIATE already held), so the ownership check and
        the task write are one atomic unit: an orchestrator that lost ownership
        cannot slip a task write between a passed check and the commit.
        """
        fence = self.store._fence
        if fence is None:
            return  # before the first acquisition; _ensure_owner gates entry points
        instance_id, token = fence
        row = conn.execute(
            "SELECT instance_id, token, expires_at FROM orch_owner WHERE id=1").fetchone()
        if (row is None or row["instance_id"] != instance_id
                or row["token"] != token or row["expires_at"] <= time.time()):
            raise CoreFencingError("write refused: instance %r does not hold the live "
                                   "ownership lease (fenced out)" % (instance_id,))

    def _ownership_lost(self, exc=None):
        """OwnershipError describing the current holder, for fencing failures."""
        row = None
        try:
            row = self.store.owner_get()
        except Exception:
            pass
        holder = row["instance_id"] if row else "<another orchestrator>"
        expires_at = row["expires_at"] if row else 0.0
        err = OwnershipError(self.instance_id, holder, expires_at)
        if exc is not None:
            raise err from exc
        raise err

    def _ensure_owner(self):
        """Require this instance to hold the database ownership lease.

        Renews the lease when we hold it; acquires it when it is free (no row,
        or the previous owner's lease expired); raises OwnershipError when a
        different live instance owns the database. Every mutating entry point
        (submit, cancel, worker registry writes, tick/run and start with
        recovery) goes through here, so a second active orchestrator cannot
        acquire ownership or mutate orchestration state before ownership is
        established. On top of that, every write transaction re-validates the
        lease against the owner row (see store._check_fence and
        _write_fence_hook), so even a write that races a takeover is refused.
        """
        if self._closed:
            raise OrchestratorError("orchestrator is closed")
        if self._owner_token is not None:
            if self.store.owner_heartbeat(self.instance_id, self._owner_token,
                                          self.ownership_ttl):
                return
            self._owner_token = None  # fenced out: someone else took the lease
            # the store fence deliberately keeps the stale credentials: any
            # stray write from now on is refused transactionally until (and
            # unless) we legitimately re-acquire below
        token = "own_" + uuid.uuid4().hex
        try:
            self.store.owner_acquire(self.instance_id, token, self.ownership_ttl)
        except OwnershipConflict as e:
            raise OwnershipError(self.instance_id, e.holder, e.expires_at) from None
        self._owner_token = token
        self.store.enable_fence(self.instance_id, token)

    def owns(self):
        """True while this instance holds a live ownership lease (diagnostic)."""
        row = self.store.owner_get()
        return bool(row and row["instance_id"] == self.instance_id
                    and row["token"] == self._owner_token
                    and row["expires_at"] > time.time())

    # Shutdown policy for in-flight attempts:
    #   "fail"  - kill the worker and fail the attempt as retryable
    #             ('worker_unavailable'): the work is immediately runnable by
    #             the next orchestrator. The classic graceful shutdown.
    #   "kill"  - kill the worker but leave the task running; its lease expires
    #             and recovery requeues it. No failure is recorded.
    #   "leave" - detach: do not kill, do not fail. The worker keeps running
    #             with its scratch files; the lease expires and recovery
    #             requeues the task. For bounded inspection runs (--once,
    #             --max-ticks, --duration) that must not disturb in-flight work.
    INFLIGHT_POLICIES = ("fail", "kill", "leave")

    def close(self, *, graceful=True, inflight=None):
        """Stop the loop, handle in-flight attempts per the shutdown policy,
        release the DB.

        `graceful` is the pre-existing switch (True -> "fail", False -> "kill");
        `inflight` overrides it with an explicit policy from INFLIGHT_POLICIES.
        """
        if inflight is None:
            inflight = "fail" if graceful else "kill"
        if inflight not in self.INFLIGHT_POLICIES:
            raise OrchestratorError("inflight must be one of %s" % (self.INFLIGHT_POLICIES,))
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._stop.set()
            # Ownership is held - and renewed - for the WHOLE shutdown: the
            # in-flight handling below writes task/assignment state, and those
            # writes are only legitimate while we still own the database. The
            # lease is released LAST, so a successor cannot take over (and
            # start recovering) before our shutdown writes are committed.
            # Releasing is best-effort and token-checked: a fenced-out instance
            # cannot release somebody else's lease.
            keeper = _OwnershipKeeper(self)
            try:
                with keeper:
                    if inflight == "leave":
                        # Detach without touching workers, tasks or scratch files.
                        for aid, ctx in list(self._contexts.items()):
                            a = self.store.get_assignment(aid)
                            if a is not None and a["state"] in models.ASSIGNMENT_ACTIVE_STATES:
                                try:
                                    self.store.event("attempt_detached", task_id=a["task_id"],
                                                     worker_id=a["worker_id"], assignment_id=aid,
                                                     detail={"reason": "orchestrator shutdown",
                                                             "policy": "leave", "pid": ctx.pid})
                                except StoreError:
                                    pass  # fenced out: the new owner recovers
                            if ctx.runner is not None:
                                try:
                                    ctx.runner.detach(ctx)
                                except Exception:
                                    pass
                        self._contexts.clear()
                        self._stall_noted.clear()
                    else:
                        if inflight == "fail":
                            for aid, ctx in list(self._contexts.items()):
                                a = self.store.get_assignment(aid)
                                self._kill(ctx)
                                if a is not None and a["state"] in models.ASSIGNMENT_ACTIVE_STATES:
                                    try:
                                        # retry=None: TaskCore decides from the attempt budget, so a
                                        # shutdown on the last attempt is a terminal failure instead
                                        # of an attempt that overruns max_attempts.
                                        self.core.fail(a["task_id"], a["attempt_id"], a["fence"],
                                                       "orchestrator shutdown", worker=a["worker_id"])
                                    except TaskError:
                                        pass
                                    try:
                                        self._set_state(a, models.FAILED, "orchestrator shutdown",
                                                        outcome="failed", failure_kind="worker_unavailable")
                                    except StoreError:
                                        pass
                                    try:
                                        self.store.event("attempt_interrupted", task_id=a["task_id"],
                                                         worker_id=a["worker_id"], assignment_id=aid,
                                                         detail={"reason": "orchestrator shutdown"})
                                    except StoreError:
                                        pass
                                self._drop_ctx(aid)
                        for ctx in list(self._contexts.values()):
                            self._kill(ctx)
                            self._drop_ctx(ctx.assignment_id)
            finally:
                # The last safe step: only now that every shutdown write is
                # done (or was refused by the fence) may the lease go away.
                # A clean release lets a successor take over immediately,
                # without waiting out the TTL.
                if self._owner_token is not None:
                    try:
                        self.store.owner_release(self.instance_id, self._owner_token)
                    except Exception:
                        pass
                    self._owner_token = None
                self.store.disable_fence()
                self._wake.set()
        try:
            self.core.close()
        finally:
            self.store.close()

    # ------------------------------------------------------------------ #
    # submission
    # ------------------------------------------------------------------ #
    def submit(self, payload, *, priority=0, requires=(), depends_on=(), acceptance=None,
               deadline=None, attempt_timeout=None, heartbeat_timeout=None,
               progress_timeout=None, max_attempts=3, on_verification_failure="retry",
               max_verification_failures=None, idem_key=None, task_id=None, meta=None):
        now = self.clock()
        spec = models.TaskSpec(payload, task_id=task_id, priority=priority, requires=requires,
                               depends_on=depends_on, acceptance=acceptance, deadline=deadline,
                               attempt_timeout=attempt_timeout,
                               heartbeat_timeout=heartbeat_timeout,
                               progress_timeout=progress_timeout, max_attempts=max_attempts,
                               on_verification_failure=on_verification_failure,
                               max_verification_failures=max_verification_failures,
                               idem_key=idem_key, created_at=now, meta=meta)
        with self._lock:
            # Validate BEFORE any write: a rejected submission must create no
            # task, no assignment, no lease, no metadata, no audit record and
            # must not even acquire the ownership lease.
            self._check_dependencies(spec)
            self._ensure_owner()
            tid, created = self.core.enqueue(spec.payload, idem_key=idem_key,
                                             max_attempts=max_attempts, task_id=task_id)
            row = self.core.get(tid)
            spec.task_id = tid
            spec.created_at = row["created_at"]
            if created:
                self.store.put_task(spec, now=now)
                self.store.event("submitted", task_id=tid, detail={
                    "priority": spec.priority, "requires": list(spec.requires),
                    "depends_on": list(spec.depends_on),
                    "acceptance": spec.acceptance,
                    "attempt_timeout": spec.attempt_timeout,
                    "deadline": spec.deadline,
                    "max_attempts": max_attempts})
            elif self.store.get_task(tid) is None:
                # enqueue was replayed from a previous run whose metadata write was lost
                self.store.put_task(spec, now=now)
                self.store.event("task_adopted", task_id=tid,
                                 detail={"reason": "metadata missing on idempotent replay"})
            self._wake.set()
        return SubmitResult(tid, created, spec, row)

    def _check_dependencies(self, spec):
        """Reject submissions whose dependencies cannot ever be satisfied.

        Every id in depends_on must name an existing task (one the orchestrator
        has metadata for). Before this check, the cycle walk below silently
        skipped ids absent from its graph, so a typo parked the task forever at
        'blocked_dependency: dependency does not exist'. Runs before
        TaskCore.enqueue, so rejection is atomic: nothing is created.
        """
        if not spec.depends_on:
            return
        known = {m["task_id"] for m in self.store.all_tasks()}
        # the task being submitted counts as known, so a self-dependency falls
        # through to the cycle check and is reported as a cycle, not as missing
        known.add(spec.task_id or "<new>")
        missing = [d for d in spec.depends_on if d not in known]
        if missing:
            raise models.MissingDependency(missing)
        self._check_acyclic(spec)

    def _check_acyclic(self, spec):
        if not spec.depends_on:
            return
        graph = {}
        for m in self.store.all_tasks():
            graph[m["task_id"]] = tuple(json.loads(m["depends_on"]))
        graph[spec.task_id or "<new>"] = tuple(spec.depends_on)
        seen, stack = set(), []

        def walk(node):
            if node in stack:
                raise models.DependencyCycle("dependency cycle: %s"
                                             % " -> ".join(stack[stack.index(node):] + [node]))
            if node in seen or node not in graph:
                return
            stack.append(node)
            for dep in graph[node]:
                walk(dep)
            stack.pop()
            seen.add(node)

        for node in list(graph):
            walk(node)

    # ------------------------------------------------------------------ #
    # workers
    # ------------------------------------------------------------------ #
    def register_worker(self, worker_id, *, capabilities=(), max_concurrency=1, runner=None,
                        status=models.WORKER_ONLINE, metadata=None, note=None):
        if runner is not None and not isinstance(runner, workers.Runner):
            raise OrchestratorError("runner must implement the Runner interface")
        with self._lock:
            self._ensure_owner()
            row = self.registry.register(worker_id, capabilities=capabilities,
                                         max_concurrency=max_concurrency, runner=runner,
                                         status=status, metadata=metadata, note=note)
            self._wake.set()
        return row

    def unregister_worker(self, worker_id, *, drain=False, force=False, reason=""):
        with self._lock:
            self._ensure_owner()
            live = [a for a in self.store.assignments_for_worker(worker_id, live_only=True)]
            if live and not force and not drain:
                raise RegistryError("worker %r still has %d live assignment(s); drain or force"
                                    % (worker_id, len(live)))
            if force:
                for a in live:
                    self._fail_assignment_by_id(a, "worker_unavailable",
                                                "worker %s unregistered" % worker_id)
            return self.registry.unregister(worker_id, drain=drain, reason=reason)

    def worker_heartbeat(self, worker_id, note=None):
        self._ensure_owner()
        return self.registry.heartbeat(worker_id, note=note)

    # ------------------------------------------------------------------ #
    # cancel
    # ------------------------------------------------------------------ #
    def cancel(self, task_id, reason="cancelled by operator"):
        with self._lock:
            self._ensure_owner()
            try:
                row = self.core.get(task_id)
            except NotFound:
                return False
            if row["status"] in ("completed", "failed", "cancelled"):
                return False
            a = self.store.last_assignment(task_id)
            if a is not None and a["state"] in models.ASSIGNMENT_ACTIVE_STATES:
                ctx = self._contexts.get(a["assignment_id"])
                if ctx:
                    self._kill(ctx)
                try:
                    self._set_state(a, models.ABANDONED, "task cancelled")
                except StoreError:
                    pass
                self._drop_ctx(a["assignment_id"])
            try:
                self.core.cancel(task_id, reason=reason, actor="orchestrator")
            except TaskError:
                pass
            self.store.event("cancelled", task_id=task_id, detail={"reason": reason})
            self._cascade(reason="dependency %s was cancelled" % task_id)
            return True

    # ------------------------------------------------------------------ #
    # main loop
    # ------------------------------------------------------------------ #
    def tick(self, *, dispatch=True):
        """One orchestration pass: recover, poll, resolve dependencies, dispatch."""
        report = TickReport()
        with self._lock:
            if self._closed:
                raise OrchestratorError("orchestrator is closed")
            if not self._started:
                self.start()
            self._ensure_owner()
            self.tick_count += 1
            # A tick can block far longer than ownership_ttl: verification of one
            # attempt happens inside it, external verifiers have no bound we
            # control, and recovery (adoption, reconciliation, lease recovery) is
            # just as unbounded. Renew the ownership lease in the background for
            # the whole pass, INCLUDING the deferred recovery of an instance
            # opened with start(recover=False) - that recovery used to run before
            # the keeper was entered, so a slow one could let the lease expire and
            # a second orchestrator take over mid-recovery. The write fence stays
            # the authoritative stop if the lease is lost anyway.
            keeper = _OwnershipKeeper(self)
            try:
                with keeper:
                    if not self._recovered:
                        # opened read-only (status/diagnosis): the first tick
                        # acquires ownership and turns this instance into the
                        # operator of record
                        self._recover()
                        self._recovered = True
                    now = self.clock()
                    self._maybe_adopt(now)
                    self._recover_expired_leases(now, report)
                    self._refresh_worker_heartbeats(now)
                    self.registry.expire_unresponsive(now)
                    self._poll(now, report)
                    self._expire_deadlines(now, report)
                    self._cascade(report=report)
                    if dispatch:
                        self._dispatch(now, report)
                    self._note_blocked(now)
            except FencingError as e:
                self._ownership_lost(e)
            finally:
                self._wake.clear()
            if keeper.lost is not None:
                self._ownership_lost(keeper.lost)
        return report

    def run(self, *, duration=None, stop_event=None, interval=None):
        interval = self.poll_interval if interval is None else interval
        end = None if duration is None else time.monotonic() + duration
        while not self._stop.is_set():
            if stop_event is not None and stop_event.is_set():
                break
            if end is not None and time.monotonic() >= end:
                break
            self.tick()
            self._wake.wait(interval)

    def run_until_idle(self, timeout=60.0, poll=None):
        """Tick until no work can make progress (or `timeout` elapses)."""
        poll = self.poll_interval if poll is None else poll
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            self.tick()
            if not self.pending() or not self.progress_possible():
                return True
            self._wake.wait(poll)
        return False

    def pending(self):
        c = self.core.counts()
        return bool(c.get("queued") or c.get("running"))

    def progress_possible(self, now=None):
        now = self.clock() if now is None else now
        if self.store.live_assignments():
            return True
        loads = self.store.live_loads()
        rows = self.scheduler.rows()
        for meta in self.store.all_tasks():
            row = rows.get(meta["task_id"])
            if row is None or row["status"] != "queued":
                continue
            spec = self.scheduler.spec(meta, row)
            el = self.scheduler.eligibility(spec, row, rows, now, loads)
            if el.ok or el.code == "backoff":
                return True
        return False

    # ------------------------------------------------------------------ #
    # recovery
    # ------------------------------------------------------------------ #
    def _recover(self):
        now = self.clock()
        for wid in self.store.mark_instance_workers_offline(self.instance_id):
            self.store.event("worker_offline_on_restart", worker_id=wid,
                             detail={"reason": "registered by another orchestrator process"})
        for a in self.store.live_assignments():
            if a["state"] == models.RESERVED:
                try:
                    self._set_state(a, models.LOST_RACE, "reservation from a previous run")
                except StoreError:
                    pass
        self._adopt_orphan_tasks(now)
        self._repair_verification_metadata()
        self._reconcile(now)
        self._recover_expired_leases(now)

    def _maybe_adopt(self, now):
        """Pick up tasks that appeared in TaskCore without orchestration metadata
        (another producer, or a crash between enqueue and metadata write)."""
        total = sum(self.core.counts().values())
        if total != len(self.store.task_ids()):
            self._adopt_orphan_tasks(now)

    def _adopt_orphan_tasks(self, now):
        known = set(self.store.task_ids())
        for r in self.core.db.execute("SELECT id, created_at, payload, max_attempts FROM tasks"):
            if r["id"] in known:
                continue
            try:
                payload = json.loads(r["payload"])
            except (TypeError, ValueError):
                payload = r["payload"]
            spec = models.TaskSpec(payload, task_id=r["id"], max_attempts=int(r["max_attempts"]),
                                   created_at=r["created_at"])
            self.store.put_task(spec, now=now)
            self.store.event("task_adopted", task_id=r["id"],
                             detail={"reason": "task existed without orchestration metadata"})

    def _repair_verification_metadata(self):
        """A completion committed before its metadata write is repaired from the
        verification records, which are append-only and therefore trustworthy."""
        passed = {v["task_id"] for v in self.store.all_verifications() if v["passed"]}
        metas = {m["task_id"]: m for m in self.store.all_tasks()}
        rows = {r["id"]: dict(r) for r in self.core.db.execute("SELECT id, status FROM tasks")}
        for tid in passed:
            m = metas.get(tid)
            row = rows.get(tid)
            if m is None or row is None or row["status"] != "completed":
                continue
            if m["verification_status"] != "passed":
                self.store.update_task(tid, verification_status="passed")
                self.store.event("metadata_repaired", task_id=tid,
                                 detail={"field": "verification_status", "value": "passed"})

    def _reconcile(self, now):
        rows = {r["id"]: dict(r) for r in self.core.db.execute("SELECT * FROM tasks")}
        metas = {m["task_id"]: m for m in self.store.all_tasks()}
        for a in self.store.live_assignments():
            row = rows.get(a["task_id"])
            if row is None:
                self._safe_state(a, models.ABANDONED, "task row missing")
                continue
            if row["status"] != "running":
                m = metas.get(a["task_id"]) or {}
                if row["status"] == "completed" and m.get("verification_status") == "passed":
                    # the task committed completion but the assignment row did not: the
                    # attempt really did pass verification, so reconstruct that path
                    self._reconstruct(a, models.VERIFIED, "task completed before bookkeeping")
                elif row["status"] == "failed":
                    self._safe_state(a, models.FAILED, "task is failed")
                else:
                    self._safe_state(a, models.ABANDONED, "task is %s" % row["status"])
                self._drop_ctx(a["assignment_id"])
                continue
            if a["attempt_id"] != row["attempt_id"] or a["fence"] != row["fence"]:
                self._kill_orphan(a)
                self._safe_state(a, models.ABANDONED, "superseded attempt")
                self._drop_ctx(a["assignment_id"])
                continue
            if a["assignment_id"] not in self._contexts:
                # A running task from a previous process: no local context can ever
                # receive its result. Kill the orphan and let the lease expire so the
                # task is requeued by TaskCore - never completed on trust.
                killed = self._kill_orphan(a)
                self.store.update_assignment(a["assignment_id"], adopted=1)
                self.store.event("assignment_adopted", task_id=a["task_id"],
                                 worker_id=a["worker_id"], assignment_id=a["assignment_id"],
                                 detail={"attempt": a["attempt"], "fence": a["fence"],
                                         "orphan_process_killed": killed,
                                         "reason": "running when this orchestrator started"})

    def _recover_expired_leases(self, now, report=None):
        expired = self.core.recover_expired()
        for tid in expired:
            row = self.core.get(tid)
            a = self.store.last_assignment(tid)
            if a is not None and a["state"] in models.ASSIGNMENT_ACTIVE_STATES:
                self._kill_ctx_for(a["assignment_id"])
                self._safe_state(a, models.ABANDONED if row["status"] == "queued" else models.FAILED,
                                 "lease expired")
                self._drop_ctx(a["assignment_id"])
            if row["status"] == "queued":
                delay = self.retry_policy.delay(row["attempts"])
                self.store.update_task(tid, backoff_until=now + delay, retry_delay=delay,
                                       last_failure_kind="lease_expired", last_failure_at=now)
                self.store.event("lease_expired", task_id=tid,
                                 detail={"attempts": row["attempts"], "backoff": delay,
                                         "requeued": True})
                self.store.event("retry_scheduled", task_id=tid,
                                 detail={"kind": "lease_expired", "delay": delay,
                                         "attempts": row["attempts"],
                                         "max_attempts": row["max_attempts"],
                                         "reason": "lease expired, task requeued"})
            else:
                self.store.update_task(tid, last_failure_kind="lease_expired", last_failure_at=now)
                self.store.event("failed_terminal", task_id=tid,
                                 detail={"kind": "lease_expired",
                                         "reason": "attempts exhausted after lease expiry"})
            if report is not None:
                report.recovered += 1
        return expired

    # ------------------------------------------------------------------ #
    # polling / completion
    # ------------------------------------------------------------------ #
    def _poll(self, now, report):
        live_ids = set()
        for a in self.store.live_assignments():
            live_ids.add(a["assignment_id"])
            if a["state"] in (models.RESERVED, models.EXECUTION_DONE, models.VERIFYING):
                continue
            ctx = self._contexts.get(a["assignment_id"])
            if ctx is None:
                continue  # adopted / foreign attempt: the lease decides, not us
            try:
                out = ctx.runner.poll(ctx) if ctx.runner is not None else None
                if out is None:
                    self._heartbeat_attempt(a, ctx, now)
                    self._check_limits(a, ctx, now, report)
                else:
                    self._finish_attempt(a, ctx, out, now, report)
            except Exception as e:  # noqa: BLE001 - one broken attempt must not stop the rest
                self.errors += 1
                self.store.event("internal_error", task_id=a["task_id"],
                                 worker_id=a["worker_id"], assignment_id=a["assignment_id"],
                                 detail={"phase": "poll", "error": repr(e)})
                self._isolate_failure(a, ctx, e, now, report)
        self._release_dead_contexts(live_ids)

    def _release_dead_contexts(self, live_ids):
        """Release attempts whose assignment is no longer live.

        Another operator (e.g. `cli cancel` in a second process) can terminate an
        assignment this process is running. Without this the worker would keep running
        unsupervised and the context would be tracked forever.
        """
        for aid in [aid for aid in self._contexts if aid not in live_ids]:
            ctx = self._contexts.get(aid)
            if ctx is not None:
                self._kill(ctx)
            self._drop_ctx(aid)

    def _isolate_failure(self, a, ctx, exc, now, report):
        """Turn an unexpected orchestrator error on one attempt into a retryable failure."""
        try:
            self._fail_attempt(a, ctx, "internal_error",
                               "orchestrator error: %r" % (exc,), now, report)
        except Exception:
            try:
                self._safe_state(a, models.ABANDONED, "orchestrator error")
            except Exception:
                pass
            self._drop_ctx(a["assignment_id"])

    def _heartbeat_attempt(self, a, ctx, now):
        if ctx.last_heartbeat_at and ctx.last_heartbeat_at > (a["heartbeat_at"] or 0):
            self.store.update_assignment(a["assignment_id"], heartbeat_at=ctx.last_heartbeat_at)
        meta = self.store.get_task(a["task_id"])
        if meta and ctx.last_progress_at and ctx.last_progress_at > (meta["last_progress_at"] or 0):
            self.store.update_task(a["task_id"], last_progress_at=ctx.last_progress_at)
        self._renew_lease(a, ctx, now)

    def _renew_other_leases(self, exclude_assignment_id, now):
        """Renew the leases of the live attempts this tick could not renew while blocked.

        Same argument as _refresh_worker_heartbeats: an attempt whose runner this
        process holds is alive by definition, so a blocked tick must not let its
        lease lapse. Attempts with no local context (adopted or foreign) are left to
        the lease, which stays authoritative.
        """
        for other in self.store.live_assignments():
            if other["assignment_id"] == exclude_assignment_id:
                continue
            ctx = self._contexts.get(other["assignment_id"])
            if ctx is None:
                continue
            try:
                self._heartbeat_attempt(other, ctx, now)
            except Exception:  # noqa: BLE001 - a failed renewal must not fail a completion
                continue

    def _refresh_worker_heartbeats(self, now):
        """A worker whose runner this process holds is alive by definition; keep its
        registry timestamp fresh so TTL expiry only catches workers that really went
        quiet (external/unknown workers)."""
        for w in self.registry.workers():
            if w["status"] == models.WORKER_ONLINE and self.registry.runner(w["worker_id"]) is not None:
                self.registry.heartbeat(w["worker_id"], now)

    def _renew_lease(self, a, ctx, now, force=False):
        try:
            row = self.core.get(a["task_id"])
        except NotFound:
            return False
        if row["status"] != "running" or row["attempt_id"] != ctx.attempt_id:
            # Another attempt owns the task now (lease recovery or takeover): this
            # execution is stale and must never touch the task again.
            self.store.event("stale_execution", task_id=a["task_id"], worker_id=a["worker_id"],
                             assignment_id=a["assignment_id"],
                             detail={"task_status": row["status"],
                                     "attempt_id": row["attempt_id"], "fence": row["fence"]})
            self._kill(ctx)
            self._safe_state(a, models.ABANDONED, "attempt superseded")
            self._drop_ctx(a["assignment_id"])
            return False
        remaining = (row["lease_expires"] or 0) - now
        if not force and remaining > self.lease_seconds / 2.0:
            return True
        try:
            self.core.heartbeat(a["task_id"], ctx.attempt_id, ctx.fence, worker=ctx.worker_id)
            return True
        except StaleAttempt as e:
            self.store.event("lease_lost", task_id=a["task_id"], worker_id=a["worker_id"],
                             assignment_id=a["assignment_id"], detail={"error": str(e)})
            self._kill(ctx)
            self._safe_state(a, models.ABANDONED, "lease lost: %s" % e)
            self._drop_ctx(a["assignment_id"])
            return False

    def _check_limits(self, a, ctx, now, report):
        spec = self._spec_for(a["task_id"])
        if spec.deadline is not None and now >= spec.deadline:
            self._kill(ctx)
            self._fail_attempt(a, ctx, "deadline_exceeded",
                               "task deadline %.3f passed while running" % spec.deadline,
                               now, report)
            return
        if a["deadline"] is not None and now >= a["deadline"]:
            self._kill(ctx)
            self._fail_attempt(a, ctx, "timeout",
                               "attempt exceeded %.3fs" % (a["deadline"] - a["started_at"]), now,
                               report)
            return
        hb_timeout = (spec.heartbeat_timeout if spec else None) or self.default_heartbeat_timeout
        if hb_timeout and ctx.last_heartbeat_at and now - ctx.last_heartbeat_at > hb_timeout:
            self._kill(ctx)
            self._fail_attempt(a, ctx, "heartbeat_lost",
                               "no worker heartbeat for %.3fs" % (now - ctx.last_heartbeat_at),
                               now, report)
            return
        p_timeout = (spec.progress_timeout if spec else None) or self.default_progress_timeout
        if p_timeout and ctx.last_progress_at and now - ctx.last_progress_at > p_timeout:
            if not self._stall_noted.get(a["assignment_id"]):
                self._stall_noted[a["assignment_id"]] = now
                self.store.event("no_progress", task_id=a["task_id"], worker_id=a["worker_id"],
                                 assignment_id=a["assignment_id"],
                                 detail={"stalled_for": now - ctx.last_progress_at,
                                         "limit": p_timeout})
            if self.on_progress_stall == "fail":
                self._kill(ctx)
                self._fail_attempt(a, ctx, "heartbeat_lost",
                                   "no progress for %.3fs" % (now - ctx.last_progress_at), now,
                                   report)

    def _finish_attempt(self, a, ctx, out, now, report):
        if ctx.killed:
            return  # a killed attempt's late result never counts
        self._safe_state(a, models.EXECUTION_DONE, "execution finished",
                         outcome=out.status,
                         evidence=json.dumps(out.evidence, sort_keys=True, default=str))
        digest = models.result_digest(out.result)
        self.store.event("execution_finished", task_id=a["task_id"], worker_id=a["worker_id"],
                         assignment_id=a["assignment_id"],
                         detail={"outcome": out.status, "kind": out.kind, "error": out.error,
                                 "duration": now - a["started_at"], "exit_code": out.exit_code,
                                 "result_digest": digest,
                                 "evidence": out.evidence})
        if out.status == "failed":
            self._fail_attempt(a, ctx, models.normalize_kind(out.kind), out.error, now, report,
                               evidence=out.evidence)
            return
        self._verify_and_complete(a, ctx, out, now, report, digest)

    def _verify_and_complete(self, a, ctx, out, now, report, digest):
        spec = self._spec_for(a["task_id"])
        self._safe_state(a, models.VERIFYING, "independent verification")
        self.store.event("verification_started", task_id=a["task_id"], worker_id=a["worker_id"],
                         assignment_id=a["assignment_id"],
                         detail={"verifier": self._verifier_name(spec), "attempt": a["attempt"]})
        self._renew_lease(a, ctx, now, force=True)
        vctx = VerificationContext(spec=spec, payload=spec.payload, result=out.result,
                                   evidence=out.evidence, workdir=ctx.workdir,
                                   attempt=ctx.attempt, worker_id=ctx.worker_id,
                                   task_id=a["task_id"], assignment_id=a["assignment_id"],
                                   clock=self.clock, digest=digest)
        started = self.clock()
        # Verification runs inside the tick, so for its whole duration `_poll` cannot
        # renew anybody else's lease. A verifier that outlasts lease_seconds therefore
        # made the next recovery pass abandon attempts whose worker never stopped, and
        # a late renewal is refused (the lease has already lapsed). So the keeper that
        # holds this attempt's lease renews the others too, while the block runs.
        keeper = _LeaseKeeper(self.core, a["task_id"], ctx.attempt_id, ctx.fence,
                              ctx.worker_id, self.lease_seconds,
                              on_tick=lambda: self._renew_other_leases(a["assignment_id"],
                                                                       self.clock()))
        with keeper:                       # the tick cannot heartbeat while a verifier runs
            vr = self.verifier.verify(vctx)
        finished = self.clock()
        self.store.record_verification(a["task_id"], a["assignment_id"], ctx.attempt,
                                       vr.verifier, vr.passed, vr.reasons, vr.evidence, digest,
                                       started, finished)
        if keeper.lost is not None:
            # The lease was lost while verifying (another attempt owns the task now):
            # this execution is stale and its result must never be recorded as done.
            self.store.event("lease_lost", task_id=a["task_id"], worker_id=a["worker_id"],
                             assignment_id=a["assignment_id"],
                             detail={"phase": "verification", "error": str(keeper.lost)})
            self._safe_state(a, models.ABANDONED, "lease lost during verification")
            self._drop_ctx(a["assignment_id"])
            return
        if vr.passed:
            payload = {"output": out.result, "verification": vr.to_json(),
                       "worker_evidence": out.evidence}
            try:
                json.dumps(payload, sort_keys=True, allow_nan=False)
            except (TypeError, ValueError):
                # The acceptance policy passed a result/evidence the store cannot hold
                # verbatim. Record the coercion instead of letting a storage-format
                # detail turn a verified success into an internal_error retry.
                self.store.event("result_coerced", task_id=a["task_id"],
                                 worker_id=a["worker_id"],
                                 assignment_id=a["assignment_id"],
                                 detail={"reason": "result/evidence is not JSON-storable",
                                         "result_digest": digest})
                payload = _json_safe(payload)
            try:
                self.core.complete(a["task_id"], ctx.attempt_id, ctx.fence,
                                   result=payload, worker=ctx.worker_id)
            except (StaleAttempt, IllegalTransition, NotFound) as e:
                self.store.event("stale_completion_rejected", task_id=a["task_id"],
                                 worker_id=a["worker_id"], assignment_id=a["assignment_id"],
                                 detail={"error": str(e)})
                self._safe_state(a, models.ABANDONED, "completion rejected: %s" % e)
                self._drop_ctx(a["assignment_id"])
                return
            self._safe_state(a, models.VERIFIED, "verified",
                             outcome="succeeded", finished_at=self.clock())
            self.store.update_task(a["task_id"], verification_status="passed",
                                   last_progress_at=self.clock())
            self.registry.record_result(ctx.worker_id, True)
            self.store.event("verification_passed", task_id=a["task_id"],
                             worker_id=a["worker_id"], assignment_id=a["assignment_id"],
                             detail={"verifier": vr.verifier, "reasons": vr.reasons,
                                     "evidence": vr.evidence, "result_digest": digest})
            row = self.core.get(a["task_id"])
            self.store.event("completed", task_id=a["task_id"], worker_id=a["worker_id"],
                             assignment_id=a["assignment_id"],
                             detail={"attempts": row["attempts"], "verified": True,
                                     "verifier": vr.verifier})
            report.finished += 1
            self._drop_ctx(a["assignment_id"])
            return
        meta = self.store.get_task(a["task_id"]) or {}
        vf = int(meta.get("verification_failures") or 0) + 1
        self.store.update_task(a["task_id"], verification_failures=vf,
                               verification_status="failed")
        self.store.event("verification_failed", task_id=a["task_id"], worker_id=a["worker_id"],
                         assignment_id=a["assignment_id"],
                         detail={"verifier": vr.verifier, "reasons": vr.reasons,
                                 "evidence": vr.evidence, "failures": vf,
                                 "policy": spec.on_verification_failure})
        if spec.on_verification_failure == "reassign":
            self.store.ban_worker(a["task_id"], ctx.worker_id)
            self.store.event("worker_banned", task_id=a["task_id"], worker_id=a["worker_id"],
                             detail={"reason": "failed verification"})
        self._fail_attempt(a, ctx, "verification_failed",
                           "; ".join(vr.reasons) or "verification failed", now, report,
                           evidence=vr.evidence)

    def _verifier_name(self, spec):
        try:
            return self.verifier.verifier_for(spec).name
        except Exception:
            return "unknown"

    def _fail_attempt(self, a, ctx, kind, error, now, report, evidence=None):
        self._kill(ctx)
        if not ctx.attempt_id or not ctx.fence:
            # nothing was ever claimed for this assignment (interrupted reservation)
            self._safe_state(a, models.LOST_RACE, "no attempt to fail")
            self._drop_ctx(a["assignment_id"])
            return
        try:
            row = self.core.get(a["task_id"])
        except NotFound:
            self._safe_state(a, models.ABANDONED, "task vanished")
            self._drop_ctx(a["assignment_id"])
            return
        spec = self._spec_for(a["task_id"])
        meta = self.store.get_task(a["task_id"]) or {}
        dec = policy.decide(spec, row, kind, verification_failures=int(meta.get("verification_failures") or 0),
                            policy=self.retry_policy)
        try:
            self.core.fail(a["task_id"], ctx.attempt_id, ctx.fence,
                           error="%s: %s" % (kind, error or ""), worker=ctx.worker_id,
                           retry=dec.retry)
        except (StaleAttempt, IllegalTransition, NotFound, ValidationError, TaskError) as e:
            self.store.event("stale_failure_rejected", task_id=a["task_id"],
                             worker_id=a["worker_id"], assignment_id=a["assignment_id"],
                             detail={"error": str(e), "kind": kind})
            self._safe_state(a, models.ABANDONED, "failure report rejected: %s" % e)
            self._drop_ctx(a["assignment_id"])
            return
        fields = dict(outcome="failed", failure_kind=kind, error=str(error),
                      evidence=json.dumps(evidence or {}, sort_keys=True, default=str))
        if dec.retry:
            self.store.update_task(a["task_id"], backoff_until=now + dec.delay,
                                   retry_delay=dec.delay, last_failure_kind=kind,
                                   last_failure_at=now)
            self.store.event("retry_scheduled", task_id=a["task_id"], worker_id=a["worker_id"],
                             assignment_id=a["assignment_id"],
                             detail={"kind": kind, "reason": dec.reason, "delay": dec.delay,
                                     "attempts": row["attempts"],
                                     "max_attempts": row["max_attempts"]})
            report.retried += 1
        else:
            self.store.update_task(a["task_id"], last_failure_kind=kind, last_failure_at=now)
            self.store.event("failed_terminal", task_id=a["task_id"], worker_id=a["worker_id"],
                             assignment_id=a["assignment_id"],
                             detail={"kind": kind, "reason": dec.reason,
                                     "attempts": row["attempts"],
                                     "max_attempts": row["max_attempts"]})
            report.failed += 1
        self._safe_state(a, models.FAILED, dec.reason, **fields)
        self.registry.record_result(ctx.worker_id, False)
        self._drop_ctx(a["assignment_id"])

    def _fail_assignment_by_id(self, a, kind, error):
        ctx = self._contexts.get(a["assignment_id"])
        if ctx is None:
            ctx = workers.AttemptContext(
                task_id=a["task_id"], assignment_id=a["assignment_id"],
                worker_id=a["worker_id"], attempt=a["attempt"] or 0,
                attempt_id=a["attempt_id"], fence=a["fence"], spec=self._spec_for(a["task_id"]),
                payload=None, workdir=None, started_at=a["started_at"], clock=self.clock)
        self._fail_attempt(a, ctx, kind, error, self.clock(), TickReport())

    # ------------------------------------------------------------------ #
    # dependency handling / deadlines
    # ------------------------------------------------------------------ #
    def _cascade(self, reason=None, report=None):
        changed = True
        while changed:
            changed = False
            rows = self.scheduler.rows()
            for meta in self.store.all_tasks():
                row = rows.get(meta["task_id"])
                if row is None or row["status"] != "queued":
                    continue
                spec = self.scheduler.spec(meta, row)
                blocked, failed, missing = self.scheduler.dependency_state(spec, rows)
                if not failed:
                    continue
                dep, dep_status = failed[0]
                try:
                    self.core.cancel(meta["task_id"],
                                     reason="dependency %s is %s" % (dep, dep_status),
                                     actor="orchestrator")
                except TaskError:
                    continue
                self.store.update_task(meta["task_id"], last_failure_kind="dependency_failed",
                                       last_failure_at=self.clock())
                self.store.event("dependency_failed", task_id=meta["task_id"],
                                 detail={"dependency": dep, "dependency_status": dep_status})
                self.store.event("cancelled", task_id=meta["task_id"],
                                 detail={"reason": "dependency %s %s" % (dep, dep_status)})
                if report is not None:
                    report.cancelled += 1
                changed = True

    def _expire_deadlines(self, now, report):
        rows = self.scheduler.rows()
        for meta in self.store.all_tasks():
            row = rows.get(meta["task_id"])
            if row is None or row["status"] != "queued" or meta["deadline"] is None:
                continue
            if now < meta["deadline"]:
                continue
            spec = self.scheduler.spec(meta, row)
            if self._terminate_queued(spec, "deadline_exceeded",
                                      "deadline %.3f passed before dispatch" % spec.deadline, now):
                report.failed += 1

    def _terminate_queued(self, spec, kind, reason, now):
        """Terminal failure for a task that must not run (deadline, permanent input error).

        TaskCore has no queued->failed transition, so the orchestrator claims the task
        with its system identity and fails it terminally in the same pass. That keeps
        the audit honest: the attempt exists, it just never reached a worker.

        The reservation is written BEFORE the claim, exactly as dispatch does it, so
        the one-live-assignment index decides whether this pass may act at all. A task
        that already has a live assignment is left untouched: claiming it would open a
        second attempt in TaskCore while the existing assignment keeps pointing at the
        task, and failing it would leave that live assignment attached to a terminal
        task (a broken invariant, and a second worker could still be running). In that
        case the pass stops, records why, and the task stays with whoever holds the
        live assignment - or with reconciliation, when the row is a leftover
        reservation.
        """
        aid = "as_" + uuid.uuid4().hex[:20]
        try:
            self.store.create_assignment(aid, spec.task_id, self.SYSTEM_WORKER, now=now,
                                         state=models.RESERVED)
        except DuplicateActiveAssignment:
            # A live assignment already owns this task: never claim over it and
            # never terminate the task under it.
            self.store.event("terminate_blocked", task_id=spec.task_id,
                             worker_id=self.SYSTEM_WORKER,
                             detail={"kind": kind, "reason": reason,
                                     "blocked_by": "a live assignment already exists"})
            return False
        try:
            claimed = self.core.claim(self.SYSTEM_WORKER, spec.task_id)
        except TaskError as e:
            self._safe_state_by_id(aid, models.LOST_RACE, "claim refused: %r" % (e,))
            return False
        if claimed is None:
            self._safe_state_by_id(aid, models.LOST_RACE, "task no longer queued")
            return False
        self._safe_state_by_id(aid, models.ACTIVE, "system claim for terminal failure",
                               attempt=claimed["attempt"],
                               attempt_id=claimed["attempt_id"],
                               fence=claimed["fence"], heartbeat_at=now)
        try:
            self.core.fail(spec.task_id, claimed["attempt_id"], claimed["fence"],
                           "%s: %s" % (kind, reason), worker=self.SYSTEM_WORKER, retry=False)
        except TaskError:
            # the terminal write did not land: drop the live assignment instead of
            # leaving one pointing at an attempt we could not fail (the task lease
            # then expires and TaskCore requeues the task on its own)
            self._safe_state_by_id(aid, models.ABANDONED, "terminal fail refused")
            return False
        self.store.update_task(spec.task_id, last_failure_kind=kind, last_failure_at=now)
        self.store.event("failed_terminal", task_id=spec.task_id, worker_id=self.SYSTEM_WORKER,
                         detail={"kind": kind, "reason": reason, "attempts": claimed["attempt"]})
        a = self.store.get_assignment(aid)
        if a is not None:
            try:
                self._set_state(a, models.FAILED, reason, outcome="failed", failure_kind=kind,
                                error=reason)
            except StoreError:
                pass
        return True

    # ------------------------------------------------------------------ #
    # dispatch
    # ------------------------------------------------------------------ #
    def _dispatch(self, now, report):
        live = self.store.live_assignments()
        capacity = self.max_inflight - len(live)
        if capacity <= 0:
            return
        loads = self.store.live_loads()
        for spec, worker in self.scheduler.plan(capacity, now, loads):
            if self._start_attempt(spec, worker, now):
                report.dispatched += 1

    def _start_attempt(self, spec, worker, now):
        wid = worker["worker_id"]
        aid = "as_" + uuid.uuid4().hex[:20]
        try:
            self.store.create_assignment(aid, spec.task_id, wid, now=now)
        except DuplicateActiveAssignment:
            self.store.event("dispatch_blocked", task_id=spec.task_id, worker_id=wid,
                             detail={"reason": "a live assignment already exists"})
            return False
        try:
            claimed = self.core.claim(wid, spec.task_id)
        except (StaleAttempt, IllegalTransition, NotFound, ValidationError, TaskError) as e:
            self._safe_state_by_id(aid, models.LOST_RACE, "claim refused: %r" % (e,))
            return False
        if claimed is None:
            self._safe_state_by_id(aid, models.LOST_RACE, "task no longer queued")
            return False
        attempt_timeout = spec.attempt_timeout if spec.attempt_timeout is not None \
            else self.default_attempt_timeout
        deadline = None if not attempt_timeout else now + attempt_timeout
        self._safe_state_by_id(aid, models.ACTIVE, "claimed", attempt=claimed["attempt"],
                               attempt_id=claimed["attempt_id"], fence=claimed["fence"],
                               deadline=deadline, heartbeat_at=now)
        meta = self.store.get_task(spec.task_id) or {}
        self.store.update_task(spec.task_id,
                               dispatched_count=int(meta.get("dispatched_count") or 0) + 1,
                               last_assignment_id=aid, last_progress_at=now,
                               backoff_until=None, retry_delay=None)
        self.store.update_worker(wid, last_assigned_at=now, last_heartbeat_at=now)
        self.store.event("dispatched", task_id=spec.task_id, worker_id=wid, assignment_id=aid,
                         detail={"attempt": claimed["attempt"], "fence": claimed["fence"],
                                 "priority": spec.priority,
                                 "effective_priority": self.scheduler.effective_priority(spec, now),
                                 "queue_age": now - (meta.get("created_at") or now),
                                 "inflight": len(self.store.live_assignments())})
        workdir = os.path.join(self.workdir, aid)
        try:
            os.makedirs(workdir, exist_ok=True)
        except OSError:
            workdir = None
        ctx = workers.AttemptContext(
            task_id=spec.task_id, assignment_id=aid, worker_id=wid, attempt=claimed["attempt"],
            attempt_id=claimed["attempt_id"], fence=claimed["fence"], spec=spec,
            payload=claimed["payload"], workdir=workdir, started_at=now, deadline=deadline,
            clock=self.clock, on_finish=lambda c: self._wake.set())
        runner = self.registry.runner(wid)
        if runner is None:
            self._fail_attempt(self.store.get_assignment(aid), ctx, "worker_unavailable",
                               "no runner bound to worker %r" % wid, now, TickReport())
            return False
        ctx.runner = runner
        self._contexts[aid] = ctx
        try:
            runner.start(ctx)
        except Exception as e:
            self._fail_attempt(self.store.get_assignment(aid), ctx, "dispatch_error",
                               "runner start failed: %r" % (e,), now, TickReport())
            return False
        if ctx.pid:
            # recorded so a restarted orchestrator can recognise and kill its orphan
            self.store.update_assignment(aid, pid=ctx.pid)
        return True

    # ------------------------------------------------------------------ #
    # helpers
    # ------------------------------------------------------------------ #
    def _spec_for(self, task_id):
        meta = self.store.get_task(task_id)
        row = self.scheduler.row(task_id)
        if meta is None:
            return models.TaskSpec(None, task_id=task_id)
        return self.scheduler.spec(meta, row)

    def _set_state(self, a, to_state, reason, **fields):
        return self.store.assignment_transition(a["assignment_id"], to_state, reason, **fields)

    def _safe_state(self, a, to_state, reason, **fields):
        try:
            return self._set_state(a, to_state, reason, **fields)
        except StoreError as e:
            try:
                self.store.event("state_change_refused", task_id=a["task_id"],
                                 worker_id=a["worker_id"], assignment_id=a["assignment_id"],
                                 detail={"to": to_state, "error": str(e)})
            except StoreError:
                pass  # fenced out: even the refusal record cannot be written
            return None

    def _reconstruct(self, a, target, reason):
        """Walk the legal assignment path to `target` (used only by reconciliation)."""
        chain = {models.VERIFIED: [models.EXECUTION_DONE, models.VERIFYING, models.VERIFIED],
                 models.VERIFYING: [models.EXECUTION_DONE, models.VERIFYING],
                 models.EXECUTION_DONE: [models.EXECUTION_DONE]}.get(target, [target])
        cur = a
        for step in chain:
            cur = self._safe_state(cur, step, reason) or cur
        return cur

    def _safe_state_by_id(self, aid, to_state, reason, **fields):
        a = self.store.get_assignment(aid)
        if a is None:
            return None
        return self._safe_state(a, to_state, reason, **fields)

    def _kill(self, ctx):
        if ctx is None or ctx.runner is None:
            return
        try:
            ctx.runner.kill(ctx)
        except Exception as e:
            self.store.event("kill_failed", task_id=ctx.task_id, worker_id=ctx.worker_id,
                             assignment_id=ctx.assignment_id, detail={"error": repr(e)})

    def _kill_ctx_for(self, assignment_id):
        ctx = self._contexts.get(assignment_id)
        if ctx is not None:
            self._kill(ctx)

    def _drop_ctx(self, assignment_id):
        ctx = self._contexts.pop(assignment_id, None)
        self._stall_noted.pop(assignment_id, None)
        if ctx is not None and ctx.runner is not None:
            try:
                ctx.runner.cleanup(ctx)
            except Exception:
                pass

    def _kill_orphan(self, a):
        """Best effort: kill a worker process left over from a previous orchestrator.

        Only if /proc/<pid>/cmdline still contains this assignment id - the worker's
        own spec path. Never kill a pid we cannot prove is ours.
        """
        pid = a.get("pid")
        if not pid:
            return False
        try:
            with open("/proc/%d/cmdline" % int(pid), "rb") as f:
                cmdline = f.read().decode("utf-8", "replace")
        except (OSError, ValueError):
            return False
        if a["assignment_id"] not in cmdline:
            return False
        try:
            os.killpg(os.getpgid(int(pid)), signal.SIGKILL)
            return True
        except OSError:
            try:
                os.kill(int(pid), signal.SIGKILL)
                return True
            except OSError:
                return False

    def _note_blocked(self, now):
        """Record (once per reason change) why queued tasks are not moving."""
        loads = self.store.live_loads()
        rows = self.scheduler.rows()
        for spec, row, el in self.scheduler.ready(now, loads):
            if el.ok or el.code == "backoff":
                continue
            key = (el.code, tuple(el.reasons))
            if self._stall_noted.get(spec.task_id) == key:
                continue
            self._stall_noted[spec.task_id] = key
            self.store.event("scheduling_blocked", task_id=spec.task_id,
                             detail={"code": el.code, "reasons": el.reasons})

    # ------------------------------------------------------------------ #
    # reporting
    # ------------------------------------------------------------------ #
    def status(self):
        now = self.clock()
        counts = self.core.counts()
        rows = self.scheduler.rows()
        metas = {m["task_id"]: m for m in self.store.all_tasks()}
        loads = self.store.live_loads()
        queue = {"ready": 0, "blocked": 0, "backoff": 0, "no_worker": 0, "deadline_passed": 0}
        queued_ages = []
        retrying = []
        for tid, meta in metas.items():
            row = rows.get(tid)
            if row is None or row["status"] != "queued":
                continue
            queued_ages.append(now - row["created_at"])
            spec = self.scheduler.spec(meta, row)
            el = self.scheduler.eligibility(spec, row, rows, now, loads)
            if el.ok:
                queue["ready"] += 1
            elif el.code == "backoff":
                queue["backoff"] += 1
                retrying.append({"task_id": tid, "attempts": row["attempts"],
                                 "max_attempts": row["max_attempts"],
                                 "last_failure_kind": meta["last_failure_kind"],
                                 "backoff_until": meta["backoff_until"]})
            elif el.code == "no_worker":
                queue["no_worker"] += 1
            elif el.code == "deadline_passed":
                queue["deadline_passed"] += 1
            else:
                queue["blocked"] += 1
        inflight = []
        for a in self.store.live_assignments():
            ctx = self._contexts.get(a["assignment_id"])
            inflight.append({
                "assignment_id": a["assignment_id"], "task_id": a["task_id"],
                "worker_id": a["worker_id"], "state": a["state"], "attempt": a["attempt"],
                "fence": a["fence"], "adopted": bool(a["adopted"]),
                "started_at": a["started_at"], "heartbeat_at": a["heartbeat_at"],
                "deadline": a["deadline"],
                "progress_age": None if ctx is None else now - ctx.last_progress_at,
                "pid": a["pid"],
            })
        verif = {"passed": 0, "failed": 0}
        for v in self.store.all_verifications():
            verif["passed" if v["passed"] else "failed"] += 1
        return {
            "instance_id": self.instance_id,
            "db": self.db_path,
            "ticks": self.tick_count,
            "tasks": {"total": sum(counts.values()), "by_status": counts, "queue": queue},
            "workers": self.registry.snapshot(loads),
            "inflight": inflight,
            "retrying": retrying,
            "verifications": verif,
            "oldest_queued_age": max(queued_ages) if queued_ages else None,
            "audit_events": self.store.event_count(),
            "errors": self.errors,
            "stalled": sorted(self._stall_noted) if self._stall_noted else [],
        }

    def explain(self, task_id):
        out = self.scheduler.explain(task_id)
        out["verifications"] = self.store.verifications_for(task_id)
        a = self.store.last_assignment(task_id)
        out["last_assignment"] = None if a is None else {
            "assignment_id": a["assignment_id"], "worker_id": a["worker_id"],
            "state": a["state"], "attempt": a["attempt"], "fence": a["fence"],
            "outcome": a["outcome"], "failure_kind": a["failure_kind"], "error": a["error"],
            "started_at": a["started_at"], "finished_at": a["finished_at"]}
        out["history"] = self.history(task_id)
        return out

    def history(self, task_id):
        ev = []
        for e in self.core.events(task_id):
            ev.append({"ts": e["ts"], "source": "taskcore", "type": e["type"],
                       "from": e["from_state"], "to": e["to_state"], "actor": e["actor"],
                       "attempt_id": e["attempt_id"], "fence": e["fence"],
                       "detail": json.loads(e["detail"]) if e["detail"] else None})
        for e in self.store.events(task_id):
            ev.append({"ts": e["ts"], "source": "orchestrator", "type": e["type"],
                       "worker_id": e["worker_id"], "assignment_id": e["assignment_id"],
                       "detail": json.loads(e["detail"]) if e["detail"] else None})
        ev.sort(key=lambda x: x["ts"])
        return ev

    def report(self):
        s = self.status()
        lines = ["orchestrator %s  db=%s  ticks=%d" % (s["instance_id"], s["db"], s["ticks"]),
                 "tasks: %s" % json.dumps(s["tasks"]["by_status"], sort_keys=True),
                 "queue: %s" % json.dumps(s["tasks"]["queue"], sort_keys=True),
                 "verifications: %s" % json.dumps(s["verifications"], sort_keys=True),
                 "workers:"]
        for w in s["workers"]:
            lines.append("  %-16s %-12s load %d/%d  ok=%d fail=%d" % (
                w["worker_id"], w["status"], w["load"], w["max_concurrency"],
                w["total_successes"], w["total_failures"]))
        for a in s["inflight"]:
            lines.append("  running %s on %s attempt %s state %s%s" % (
                a["task_id"], a["worker_id"], a["attempt"], a["state"],
                " (adopted)" if a["adopted"] else ""))
        for r in s["retrying"]:
            lines.append("  retrying %s attempts %d/%d last %s until %.1f" % (
                r["task_id"], r["attempts"], r["max_attempts"],
                r["last_failure_kind"], r["backoff_until"] or 0))
        return "\n".join(lines)

    # ------------------------------------------------------------------ #
    # invariant checking
    # ------------------------------------------------------------------ #
    def check_invariants(self):
        bad = []
        try:
            bad.extend(self.core.check_invariants())
        except Exception as e:
            bad.append("core invariant check failed: %r" % (e,))
        rows = {r["id"]: dict(r) for r in self.core.db.execute("SELECT * FROM tasks")}
        metas = {m["task_id"]: m for m in self.store.all_tasks()}
        for tid in metas:
            if tid not in rows:
                bad.append("%s: orchestration metadata without a task row" % tid)
        live = {}
        for a in self.store.live_assignments():
            if a["task_id"] in live:
                bad.append("%s: more than one live assignment" % a["task_id"])
            live[a["task_id"]] = a
            row = rows.get(a["task_id"])
            if row is None:
                bad.append("%s: live assignment for a missing task" % a["task_id"])
                continue
            if a["state"] == models.RESERVED:
                continue
            if row["status"] != "running":
                bad.append("%s: live assignment %s but task is %s"
                           % (a["task_id"], a["state"], row["status"]))
                continue
            if row["attempt_id"] != a["attempt_id"] or row["fence"] != a["fence"]:
                bad.append("%s: assignment attempt/fence does not match the task" % a["task_id"])
            if row["lease_owner"] != a["worker_id"]:
                bad.append("%s: assignment worker %r != lease owner %r"
                           % (a["task_id"], a["worker_id"], row["lease_owner"]))
        passed_by_task = {}
        for v in self.store.all_verifications():
            if v["passed"]:
                passed_by_task.setdefault(v["task_id"], []).append(v)
        for tid, row in rows.items():
            m = metas.get(tid)
            if row["status"] == "completed":
                if m is None:
                    bad.append("%s: completed without orchestration metadata" % tid)
                elif m["verification_status"] != "passed":
                    bad.append("%s: completed but verification_status=%r"
                               % (tid, m["verification_status"]))
                if not passed_by_task.get(tid):
                    bad.append("%s: completed without a passing verification record" % tid)
            if m is not None and m["verification_status"] == "passed" and row["status"] != "completed":
                bad.append("%s: verification passed but task is %s" % (tid, row["status"]))
            if m is not None and m["backoff_until"] and row["status"] != "queued":
                bad.append("%s: backoff set on a %s task" % (tid, row["status"]))
        for tid, m in metas.items():
            row = rows.get(tid)
            if row is None or row["status"] != "running":
                continue
            spec = models.TaskSpec.from_row(m)
            for dep in spec.depends_on:
                d = rows.get(dep)
                if d is None or d["status"] in ("failed", "cancelled"):
                    bad.append("%s: running while dependency %s is %s"
                               % (tid, dep, None if d is None else d["status"]))
        loads = self.store.live_loads()
        for w in self.store.list_workers(include_removed=True):
            if w["status"] != "removed" and loads.get(w["worker_id"], 0) > int(w["max_concurrency"]):
                bad.append("%s: load %d > max_concurrency %d"
                           % (w["worker_id"], loads.get(w["worker_id"], 0),
                              int(w["max_concurrency"])))
        bad.extend(self._replay_assignments())
        return bad

    def _replay_assignments(self):
        """Rebuild every assignment's state from the audit log and compare with the row."""
        bad = []
        state = {}
        for e in self.store.events(type_="assignment"):
            try:
                d = json.loads(e["detail"]) if e["detail"] else {}
            except ValueError:
                bad.append("assignment event %s has unreadable detail" % e["seq"])
                continue
            aid = d.get("assignment_id") or e["assignment_id"]
            frm, to = d.get("from"), d.get("to")
            cur = state.get(aid)
            if frm is None:                      # creation record (store.create_assignment)
                if cur is not None:
                    bad.append("%s: assignment created twice" % aid)
                elif to not in models.ASSIGNMENT_INITIAL_STATES:
                    bad.append("%s: illegal initial assignment state %s" % (aid, to))
                state[aid] = to
                continue
            if cur is None:
                bad.append("%s: transition %s -> %s logged before the assignment was created"
                           % (aid, frm, to))
            elif cur != frm:
                bad.append("%s: audit gap %s != %s" % (aid, cur, frm))
            allowed = models.ASSIGNMENT_TRANSITIONS.get(frm, set())
            if to not in allowed:
                bad.append("%s: illegal logged transition %s -> %s" % (aid, frm, to))
            state[aid] = to
        for a in self.store.all_assignments():
            if state.get(a["assignment_id"]) != a["state"]:
                bad.append("%s: assignment state %s != audit log %s"
                           % (a["assignment_id"], a["state"], state.get(a["assignment_id"])))
        return bad
