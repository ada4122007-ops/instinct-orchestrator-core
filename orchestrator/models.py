"""P2 orchestration data model: task specs, worker descriptors, assignment states,
run outcomes and failure classification. Standard library only.

Everything here is pure data + validation. Persistence lives in store.py; the
durable task state machine itself stays in taskcore (P1) and is never duplicated.
"""
import json
import math

MAX_PRIORITY = 1000
MIN_PRIORITY = -1000
MAX_ATTEMPTS = 1000

# Assignment lifecycle (orchestration-level, stored in orch_assignments.state).
# This is *not* task state: the task's state lives in taskcore.tasks.
RESERVED = "reserved"            # row written before the TaskCore claim
ACTIVE = "active"                # TaskCore claim succeeded, worker running
EXECUTION_DONE = "execution_done"  # worker reported a result, not yet verified
VERIFYING = "verifying"          # independent verification in progress
VERIFIED = "verified"            # verification passed AND task completed in TaskCore
FAILED = "failed"                # attempt failed (task may have been requeued)
ABANDONED = "abandoned"          # lease lost / orchestrator restart / superseded attempt
LOST_RACE = "lost_race"          # reservation could not claim the task

ASSIGNMENT_TERMINAL = frozenset({VERIFIED, FAILED, ABANDONED, LOST_RACE})
ASSIGNMENT_ACTIVE_STATES = frozenset({RESERVED, ACTIVE, EXECUTION_DONE, VERIFYING})
# States an assignment row may be *created* in: a reservation, or active when the
# orchestrator itself claims a task it must never hand to a worker (deadline,
# permanent input error - see Orchestrator._terminate_queued).
ASSIGNMENT_INITIAL_STATES = frozenset({RESERVED, ACTIVE})
ASSIGNMENT_TRANSITIONS = {
    RESERVED: {ACTIVE, LOST_RACE, ABANDONED},
    ACTIVE: {EXECUTION_DONE, FAILED, ABANDONED},
    EXECUTION_DONE: {VERIFYING, FAILED, ABANDONED},
    VERIFYING: {VERIFIED, FAILED, ABANDONED},
}

# Worker lifecycle.
WORKER_ONLINE = "online"
WORKER_DRAINING = "draining"
WORKER_QUARANTINED = "quarantined"
WORKER_OFFLINE = "offline"
WORKER_REMOVED = "removed"
WORKER_STATUSES = frozenset({WORKER_ONLINE, WORKER_DRAINING, WORKER_QUARANTINED,
                             WORKER_OFFLINE, WORKER_REMOVED})

# Failure classification. The first group is retryable (a different attempt, or a
# different worker, may succeed); the second is terminal for the task.
RETRYABLE_KINDS = frozenset({
    "retryable", "timeout", "heartbeat_lost", "worker_crash", "worker_unavailable",
    "lease_expired", "malformed_output", "verification_failed", "dispatch_error",
    "internal_error",
    # A quota refusal is retryable, but only after a real wait: the provider (or the
    # fleet router) has nothing left until its window resets, so retrying in one
    # second burns an attempt and changes nothing. policy.RetryPolicy holds the floor.
    "quota",
})
PERMANENT_KINDS = frozenset({
    "permanent", "invalid_input", "dependency_failed", "deadline_exceeded",
    "cancelled", "verification_terminal", "retry_exhausted",
})
FAILURE_KINDS = RETRYABLE_KINDS | PERMANENT_KINDS

ON_VERIFICATION_FAILURE = frozenset({"retry", "reassign", "fail"})


class OrchestrationError(Exception):
    """Base class for orchestration-level errors."""


class SpecError(OrchestrationError, ValueError):
    """Invalid task/worker specification."""


class DependencyCycle(SpecError):
    """A dependency graph that contains a cycle."""


class MissingDependency(SpecError):
    """depends_on references task ids that do not exist.

    `missing` carries every absent id, so one rejection reports the whole set.
    """

    def __init__(self, missing):
        self.missing = sorted(set(missing))
        super().__init__("unknown dependencies: %s" % ", ".join(self.missing))


def _is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def _check_id(name, v, maxlen=128):
    if not isinstance(v, str) or not v or len(v) > maxlen or "\x00" in v:
        raise SpecError("%s must be a non-empty str (<= %d chars)" % (name, maxlen))
    return v


def _check_str_list(name, v):
    if isinstance(v, (str, bytes)) or not isinstance(v, (list, tuple, set, frozenset)):
        raise SpecError("%s must be a list of strings" % name)
    out = []
    for item in v:
        out.append(_check_id(name, item, 256))
    if len(set(out)) != len(out):
        raise SpecError("%s contains duplicates" % name)
    return tuple(out)


def _jsonable(name, v):
    try:
        json.dumps(v, sort_keys=True, allow_nan=False)
    except (TypeError, ValueError) as e:
        raise SpecError("%s must be JSON-serialisable (no NaN/Infinity): %s" % (name, e))
    return v


class TaskSpec:
    """Everything the orchestrator needs to know about a task beyond what TaskCore
    stores (priority, requirements, dependencies, acceptance criteria, limits)."""

    __slots__ = ("task_id", "payload", "priority", "requires", "depends_on", "acceptance",
                 "deadline", "attempt_timeout", "heartbeat_timeout", "progress_timeout",
                 "max_attempts", "on_verification_failure", "max_verification_failures",
                 "idem_key", "created_at", "meta")

    def __init__(self, payload, *, task_id=None, priority=0, requires=(), depends_on=(),
                 acceptance=None, deadline=None, attempt_timeout=None, heartbeat_timeout=None,
                 progress_timeout=None, max_attempts=3, on_verification_failure="retry",
                 max_verification_failures=None, idem_key=None, created_at=0.0, meta=None):
        self.task_id = None if task_id is None else _check_id("task_id", task_id)
        self.payload = _jsonable("payload", payload)
        if isinstance(priority, bool) or not isinstance(priority, int) \
                or not (MIN_PRIORITY <= priority <= MAX_PRIORITY):
            raise SpecError("priority must be an int in [%d, %d]" % (MIN_PRIORITY, MAX_PRIORITY))
        self.priority = priority
        self.requires = _check_str_list("requires", requires)
        self.depends_on = _check_str_list("depends_on", depends_on)
        if acceptance is not None:
            if not isinstance(acceptance, dict):
                raise SpecError("acceptance must be a dict or None")
            _jsonable("acceptance", acceptance)
        self.acceptance = acceptance
        for name, v in (("deadline", deadline), ("attempt_timeout", attempt_timeout),
                        ("heartbeat_timeout", heartbeat_timeout),
                        ("progress_timeout", progress_timeout)):
            if v is not None and (not _is_num(v) or v <= 0):
                raise SpecError("%s must be a finite number > 0 or None" % name)
        self.deadline = deadline
        self.attempt_timeout = attempt_timeout
        self.heartbeat_timeout = heartbeat_timeout
        self.progress_timeout = progress_timeout
        if isinstance(max_attempts, bool) or not isinstance(max_attempts, int) \
                or not (1 <= max_attempts <= MAX_ATTEMPTS):
            raise SpecError("max_attempts must be an int in [1, %d]" % MAX_ATTEMPTS)
        self.max_attempts = max_attempts
        if on_verification_failure not in ON_VERIFICATION_FAILURE:
            raise SpecError("on_verification_failure must be one of %s"
                            % sorted(ON_VERIFICATION_FAILURE))
        self.on_verification_failure = on_verification_failure
        if max_verification_failures is not None:
            if isinstance(max_verification_failures, bool) or not isinstance(max_verification_failures, int) \
                    or max_verification_failures < 1:
                raise SpecError("max_verification_failures must be an int >= 1 or None")
        self.max_verification_failures = max_verification_failures
        self.idem_key = None if idem_key is None else _check_id("idem_key", idem_key, 255)
        self.created_at = float(created_at or 0.0)
        self.meta = _jsonable("meta", meta or {})

    # -- helpers -------------------------------------------------------
    def effective_priority(self, now, aging_interval=0.0, aging_step=1, max_aging=50):
        """Priority plus an aging bonus so a low-priority task cannot starve.
        Deterministic given (now, created_at)."""
        if not aging_interval or aging_interval <= 0:
            return self.priority
        waited = max(0.0, now - self.created_at)
        bonus = min(max_aging, int(waited // aging_interval) * aging_step)
        return self.priority + bonus

    def to_row(self, now):
        return {
            "task_id": self.task_id,
            "priority": self.priority,
            "requires": json.dumps(list(self.requires)),
            "depends_on": json.dumps(list(self.depends_on)),
            "acceptance": None if self.acceptance is None else json.dumps(self.acceptance, sort_keys=True),
            "deadline": self.deadline,
            "attempt_timeout": self.attempt_timeout,
            "heartbeat_timeout": self.heartbeat_timeout,
            "progress_timeout": self.progress_timeout,
            "on_verification_failure": self.on_verification_failure,
            "max_verification_failures": self.max_verification_failures,
            "idem_key": self.idem_key,
            "created_at": self.created_at or now,
            "updated_at": now,
        }

    @classmethod
    def from_row(cls, row):
        s = cls.__new__(cls)
        s.task_id = row["task_id"]
        s.payload = None
        s.priority = int(row["priority"])
        s.requires = tuple(json.loads(row["requires"]))
        s.depends_on = tuple(json.loads(row["depends_on"]))
        s.acceptance = None if row["acceptance"] is None else json.loads(row["acceptance"])
        s.deadline = row["deadline"]
        s.attempt_timeout = row["attempt_timeout"]
        s.heartbeat_timeout = row["heartbeat_timeout"]
        s.progress_timeout = row["progress_timeout"]
        s.max_attempts = int(row.get("max_attempts", 3) or 3)
        s.on_verification_failure = row["on_verification_failure"]
        s.max_verification_failures = row["max_verification_failures"]
        s.idem_key = row["idem_key"]
        s.created_at = float(row["created_at"])
        s.meta = {}
        return s

    def __repr__(self):
        return ("TaskSpec(task_id=%r, priority=%d, requires=%r, depends_on=%r)"
                % (self.task_id, self.priority, self.requires, self.depends_on))


class WorkerSpec:
    __slots__ = ("worker_id", "capabilities", "max_concurrency", "status", "metadata",
                 "instance_id", "note")

    def __init__(self, worker_id, *, capabilities=(), max_concurrency=1, status=WORKER_ONLINE,
                 metadata=None, instance_id=None, note=None):
        self.worker_id = _check_id("worker_id", worker_id)
        self.capabilities = frozenset(_check_str_list("capabilities", capabilities))
        if isinstance(max_concurrency, bool) or not isinstance(max_concurrency, int) \
                or not (1 <= max_concurrency <= 1000):
            raise SpecError("max_concurrency must be an int in [1, 1000]")
        self.max_concurrency = max_concurrency
        if status not in WORKER_STATUSES:
            raise SpecError("status must be one of %s" % sorted(WORKER_STATUSES))
        self.status = status
        self.metadata = _jsonable("metadata", metadata or {})
        self.instance_id = instance_id
        self.note = note

    def can_run(self, requires):
        return set(requires) <= set(self.capabilities)

    def to_row(self, now):
        return {
            "worker_id": self.worker_id,
            "capabilities": json.dumps(sorted(self.capabilities)),
            "max_concurrency": self.max_concurrency,
            "status": self.status,
            "instance_id": self.instance_id,
            "registered_at": now,
            "last_heartbeat_at": now,
            "note": self.note,
            "updated_at": now,
        }

    @classmethod
    def from_row(cls, row):
        w = cls.__new__(cls)
        w.worker_id = row["worker_id"]
        w.capabilities = frozenset(json.loads(row["capabilities"]))
        w.max_concurrency = int(row["max_concurrency"])
        w.status = row["status"]
        w.metadata = {}
        w.instance_id = row["instance_id"]
        w.note = row["note"]
        return w


class RunOutcome:
    """What a runner reports about one attempt. `result` is untrusted worker output."""

    __slots__ = ("status", "result", "error", "kind", "evidence", "exit_code")

    def __init__(self, status, result=None, error=None, kind=None, evidence=None, exit_code=None):
        if status not in ("succeeded", "failed"):
            raise OrchestrationError("bad run status %r" % (status,))
        self.status = status
        self.result = result
        self.error = error
        self.kind = kind
        self.evidence = evidence or {}
        self.exit_code = exit_code

    def __repr__(self):
        return "RunOutcome(%s, kind=%r, error=%r)" % (self.status, self.kind, self.error)


class VerificationResult:
    __slots__ = ("passed", "reasons", "evidence", "verifier")

    def __init__(self, passed, reasons=(), evidence=None, verifier="accept"):
        self.passed = bool(passed)
        self.reasons = list(reasons)
        self.evidence = evidence or {}
        self.verifier = verifier

    def to_json(self):
        return {"passed": self.passed, "reasons": self.reasons,
                "verifier": self.verifier, "evidence": self.evidence}

    def __repr__(self):
        return "VerificationResult(%s, %r)" % (self.passed, self.reasons)


def failure_retryable(kind):
    """Unknown kinds are treated as retryable: a transient bug should not burn a task."""
    if kind in PERMANENT_KINDS:
        return False
    return True


def normalize_kind(kind):
    if kind is None:
        return "retryable"
    if not isinstance(kind, str) or kind not in FAILURE_KINDS:
        return "retryable"
    return kind


def result_digest(result):
    """Stable digest of a worker result, recorded with verification evidence."""
    import hashlib
    try:
        blob = json.dumps(result, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError):
        blob = repr(result)
    return hashlib.sha256(blob.encode("utf-8", "replace")).hexdigest()
