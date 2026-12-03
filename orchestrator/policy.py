"""Retry / backoff / failure-classification policy (pure logic, no I/O)."""
import math

from . import models


class RetryPolicy:
    """Exponential backoff with a hard cap. Deterministic by default (jitter=0)."""

    __slots__ = ("base", "factor", "max_delay", "jitter", "quota_delay")

    def __init__(self, base=1.0, factor=2.0, max_delay=60.0, jitter=0.0, quota_delay=60.0):
        for name, v in (("base", base), ("factor", factor), ("max_delay", max_delay),
                        ("quota_delay", quota_delay)):
            if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or v < 0:
                raise ValueError("%s must be a finite number >= 0" % name)
        if not (0.0 <= jitter <= 1.0):
            raise ValueError("jitter must be in [0, 1]")
        self.quota_delay = float(quota_delay)
        self.base = float(base)
        self.factor = float(factor)
        self.max_delay = float(max_delay)
        self.jitter = float(jitter)

    def delay(self, attempt, rand=None):
        """Seconds to wait before the next attempt. `attempt` is the attempt that failed."""
        if attempt < 1:
            attempt = 1
        d = self.base * (self.factor ** (attempt - 1))
        d = min(self.max_delay, d)
        if self.jitter and rand is not None:
            d = d * (1.0 + self.jitter * (2.0 * rand() - 1.0))
        return max(0.0, d)

    def __repr__(self):
        return "RetryPolicy(base=%s, factor=%s, max_delay=%s, quota_delay=%s)" % (
            self.base, self.factor, self.max_delay, self.quota_delay)


class Decision:
    """Outcome of the retry decision for one failed attempt."""

    __slots__ = ("retry", "reason", "kind", "delay")

    def __init__(self, retry, reason, kind, delay=0.0):
        self.retry = retry
        self.reason = reason
        self.kind = kind
        self.delay = delay

    def __repr__(self):
        return "Decision(retry=%s, kind=%r, reason=%r, delay=%s)" % (
            self.retry, self.kind, self.reason, self.delay)


def decide(spec, task_row, kind, verification_failures=0, policy=None):
    """Should this failed attempt be retried?

    Bounded by TaskCore's max_attempts (the authoritative attempt budget), by the
    task's verification policy, and by an explicit verification-failure cap. This is
    what prevents infinite retry loops: every retry consumes an attempt, and
    TaskCore refuses to requeue once attempts == max_attempts.
    """
    policy = policy or RetryPolicy()
    kind = models.normalize_kind(kind)
    attempts = int(task_row["attempts"])
    max_attempts = int(task_row["max_attempts"])

    if kind in models.PERMANENT_KINDS:
        return Decision(False, "permanent failure kind %r" % kind, kind)
    if kind == "verification_failed":
        if spec.on_verification_failure == "fail":
            return Decision(False, "verification policy is 'fail'", "verification_terminal")
        cap = spec.max_verification_failures
        if cap is not None and verification_failures >= cap:
            return Decision(False, "verification failure cap %d reached" % cap, "verification_terminal")
    if attempts >= max_attempts:
        return Decision(False, "attempts %d/%d exhausted" % (attempts, max_attempts), "retry_exhausted")
    delay = policy.delay(attempts)
    if kind == "quota":
        # Decision 12: a quota refusal never retries immediately. The floor is the
        # provider's window, not our backoff curve, so a retry costs an attempt only
        # after the wait that could actually make a difference.
        delay = max(delay, policy.quota_delay)
        return Decision(True, "quota refused, waiting %.0fs before attempt %d/%d"
                        % (delay, attempts + 1, max_attempts), kind, delay)
    return Decision(True, "retryable %r, attempts %d/%d" % (kind, attempts, max_attempts), kind,
                    delay)


def classify_exception(exc):
    """Map an unexpected exception raised by a runner/worker into a failure kind."""
    if isinstance(exc, TimeoutError):
        return "timeout"
    if isinstance(exc, (MemoryError, KeyboardInterrupt, SystemExit)):
        return "internal_error"
    if isinstance(exc, OSError):
        return "worker_crash"
    return "retryable"
