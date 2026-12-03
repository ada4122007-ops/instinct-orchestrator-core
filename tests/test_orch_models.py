"""Unit tests for the P2 data model and retry policy (no database, no threads)."""
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import orch_support  # noqa: E402,F401  (path setup)
from orchestrator import models, policy


class TestTaskSpec(unittest.TestCase):
    def test_defaults_and_roundtrip(self):
        s = models.TaskSpec({"a": 1}, task_id="t1")
        row = s.to_row(100.0)
        self.assertEqual(row["priority"], 0)
        self.assertEqual(json.loads(row["requires"]), [])
        back = models.TaskSpec.from_row(row)
        self.assertEqual(back.task_id, "t1")
        self.assertEqual(back.priority, 0)
        self.assertEqual(back.depends_on, ())
        self.assertEqual(back.created_at, 100.0)

    def test_priority_bounds(self):
        for bad in (1001, -1001, 1.5, "5", True, None):
            with self.assertRaises(models.SpecError):
                models.TaskSpec({}, priority=bad)
        self.assertEqual(models.TaskSpec({}, priority=-1000).priority, -1000)

    def test_payload_must_be_json(self):
        with self.assertRaises(models.SpecError):
            models.TaskSpec({"x": float("nan")})
        with self.assertRaises(models.SpecError):
            models.TaskSpec({"x": object()})

    def test_requires_and_deps_validation(self):
        with self.assertRaises(models.SpecError):
            models.TaskSpec({}, requires="math")
        with self.assertRaises(models.SpecError):
            models.TaskSpec({}, requires=["a", "a"])
        with self.assertRaises(models.SpecError):
            models.TaskSpec({}, depends_on=[""])
        self.assertEqual(models.TaskSpec({}, requires=("a", "b")).requires, ("a", "b"))

    def test_time_limits_validation(self):
        for name in ("deadline", "attempt_timeout", "heartbeat_timeout", "progress_timeout"):
            for bad in (0, -1, float("inf"), "3", True):
                with self.assertRaises(models.SpecError):
                    models.TaskSpec({}, **{name: bad})
            self.assertIsNone(getattr(models.TaskSpec({}), name))

    def test_verification_policy_validation(self):
        with self.assertRaises(models.SpecError):
            models.TaskSpec({}, on_verification_failure="sometimes")
        with self.assertRaises(models.SpecError):
            models.TaskSpec({}, max_verification_failures=0)
        s = models.TaskSpec({}, on_verification_failure="reassign", max_verification_failures=2)
        self.assertEqual(s.on_verification_failure, "reassign")

    def test_attempts_validation(self):
        with self.assertRaises(models.SpecError):
            models.TaskSpec({}, max_attempts=0)
        with self.assertRaises(models.SpecError):
            models.TaskSpec({}, max_attempts=True)

    def test_aging_is_deterministic_and_capped(self):
        s = models.TaskSpec({}, priority=0, created_at=100.0)
        self.assertEqual(s.effective_priority(100.0, 10.0, 1), 0)
        self.assertEqual(s.effective_priority(135.0, 10.0, 1), 3)
        self.assertEqual(s.effective_priority(10_000.0, 10.0, 1), 50)   # capped
        self.assertEqual(s.effective_priority(135.0, 0, 1), 0)          # aging off


class TestWorkerSpec(unittest.TestCase):
    def test_capability_subset(self):
        w = models.WorkerSpec("w", capabilities=["a", "b"])
        self.assertTrue(w.can_run(["a"]))
        self.assertTrue(w.can_run([]))
        self.assertFalse(w.can_run(["c"]))

    def test_validation(self):
        with self.assertRaises(models.SpecError):
            models.WorkerSpec("")
        with self.assertRaises(models.SpecError):
            models.WorkerSpec("w", max_concurrency=0)
        with self.assertRaises(models.SpecError):
            models.WorkerSpec("w", status="sleeping")


class TestFailureClassification(unittest.TestCase):
    def test_kinds(self):
        self.assertFalse(models.failure_retryable("permanent"))
        self.assertFalse(models.failure_retryable("dependency_failed"))
        self.assertTrue(models.failure_retryable("timeout"))
        self.assertTrue(models.failure_retryable("verification_failed"))
        self.assertTrue(models.failure_retryable("something-unknown"))

    def test_normalize(self):
        self.assertEqual(models.normalize_kind(None), "retryable")
        self.assertEqual(models.normalize_kind("nonsense"), "retryable")
        self.assertEqual(models.normalize_kind("timeout"), "timeout")

    def test_result_digest_stable(self):
        a = models.result_digest({"b": 2, "a": 1})
        b = models.result_digest({"a": 1, "b": 2})
        self.assertEqual(a, b)
        self.assertNotEqual(a, models.result_digest({"a": 1, "b": 3}))


class TestRetryPolicy(unittest.TestCase):
    def test_exponential_and_capped(self):
        p = policy.RetryPolicy(base=1.0, factor=2.0, max_delay=5.0)
        self.assertEqual([p.delay(n) for n in (1, 2, 3, 4, 10)], [1.0, 2.0, 4.0, 5.0, 5.0])

    def test_validation(self):
        with self.assertRaises(ValueError):
            policy.RetryPolicy(base=-1)
        with self.assertRaises(ValueError):
            policy.RetryPolicy(jitter=2)

    def test_decide_retryable_then_exhausted(self):
        spec = models.TaskSpec({}, max_attempts=2)
        row = {"attempts": 1, "max_attempts": 2}
        d = policy.decide(spec, row, "timeout")
        self.assertTrue(d.retry)
        self.assertEqual(d.kind, "timeout")
        d = policy.decide(spec, {"attempts": 2, "max_attempts": 2}, "timeout")
        self.assertFalse(d.retry)
        self.assertEqual(d.kind, "retry_exhausted")

    def test_decide_permanent_never_retries(self):
        spec = models.TaskSpec({})
        d = policy.decide(spec, {"attempts": 1, "max_attempts": 5}, "permanent")
        self.assertFalse(d.retry)

    def test_decide_verification_policies(self):
        base = {"attempts": 1, "max_attempts": 5}
        self.assertTrue(policy.decide(models.TaskSpec({}), base, "verification_failed").retry)
        d = policy.decide(models.TaskSpec({}, on_verification_failure="fail"), base,
                          "verification_failed")
        self.assertFalse(d.retry)
        self.assertEqual(d.kind, "verification_terminal")
        d = policy.decide(models.TaskSpec({}, max_verification_failures=1), base,
                          "verification_failed", verification_failures=1)
        self.assertFalse(d.retry)


if __name__ == "__main__":
    unittest.main(verbosity=2)
