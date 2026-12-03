"""Process-level tests: real subprocess workers, real crashes, real kills.

These use the real clock. They cover the failure modes a thread-based test cannot:
a worker process that dies, hangs, ignores heartbeats, or lies about its output.
"""
import json
import os
import signal
import sys
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import orch_support  # noqa: E402,F401
from orchestrator.policy import RetryPolicy  # noqa: E402
from orchestrator.workers import ProcessRunner  # noqa: E402


def alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


class ProcessBase(orch_support.ProcessBase):
    def make(self, **kw):
        kw.setdefault("retry_policy", RetryPolicy(base=0.05, factor=1.0, max_delay=0.1))
        return super().make(**kw)

    def worker(self, script, wid="w1", caps=(), conc=1, **kw):
        runner = ProcessRunner([sys.executable, orch_support.worker_script(script)], **kw)
        self.orch.register_worker(wid, capabilities=caps, max_concurrency=conc, runner=runner)
        return runner

    def acceptance(self, script="check_sum.py"):
        return {"verifier": "command",
                "argv": [sys.executable, orch_support.worker_script(script)], "timeout": 10}

    def wait_status(self, task_id, statuses, timeout=15.0):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            self.orch.tick()
            st = self.orch.core.get(task_id)["status"]
            if st in statuses:
                return st
            time.sleep(0.01)
        raise AssertionError("timed out waiting for task %s in %s (now %s)"
                             % (task_id, statuses, self.orch.core.get(task_id)["status"]))

    def pid_of(self, task_id):
        a = self.orch.store.last_assignment(task_id)
        return None if a is None else a["pid"]


class TestProcessSuccess(ProcessBase):
    def test_end_to_end_with_command_verification(self):
        # this test drives a spec-declared command verifier, which is now opt-in
        self.make(allow_spec_command_verifier=True)
        self.worker("sum_worker.py", caps=["math"])
        t = self.orch.submit({"items": [1, 2, 3, 4]}, requires=["math"],
                             acceptance=self.acceptance())
        self.assertTrue(self.orch.run_until_idle(timeout=30))
        row = self.orch.core.get(t.task_id)
        self.assertEqual(row["status"], "completed")
        out = json.loads(row["result"])
        self.assertEqual(out["output"], {"sum": 10, "n": 4})
        self.assertTrue(out["verification"]["passed"])
        self.assertEqual(out["verification"]["evidence"]["exit_code"], 0)
        self.assertEqual(self.orch.check_invariants(), [])

    def test_many_tasks_with_two_workers(self):
        self.make(max_inflight=4)
        self.worker("slow_worker.py", "w1", caps=["x"], conc=2)
        self.worker("slow_worker.py", "w2", caps=["x"], conc=2)
        ids = [self.orch.submit({"i": i, "sleep": 0.15}, requires=["x"]).task_id
               for i in range(8)]
        self.assertTrue(self.orch.run_until_idle(timeout=60))
        self.assertEqual(self.orch.core.counts(), {"completed": 8})
        results = sorted(json.loads(self.orch.core.get(t)["result"])["output"]["i"] for t in ids)
        self.assertEqual(results, list(range(8)))
        self.assertEqual(self.orch.check_invariants(), [])


class TestProcessFailures(ProcessBase):
    def test_crash_is_detected_and_retried_until_exhausted(self):
        self.make()
        self.worker("crash_worker.py", caps=["x"])
        t = self.orch.submit({}, requires=["x"], max_attempts=2)
        self.assertEqual(self.wait_status(t.task_id, {"failed"}), "failed")
        row = self.orch.core.get(t.task_id)
        self.assertEqual(row["attempts"], 2)
        self.assertEqual(self.orch.store.get_task(t.task_id)["last_failure_kind"], "worker_crash")
        self.assertIn("worker_crash", row["error"])
        a = self.orch.store.last_assignment(t.task_id)
        self.assertEqual(json.loads(a["evidence"])["exit_code"], 7)
        self.assertFalse(alive(a["pid"]))
        self.assertEqual(self.orch.check_invariants(), [])

    def test_retryable_error_then_success(self):
        self.make()
        self.worker("flaky_worker.py", caps=["x"])
        counter = os.path.join(self.dir, "count")
        t = self.orch.submit({"items": [1, 2], "counter": counter, "fail_first": 1},
                             requires=["x"], max_attempts=3)
        self.assertTrue(self.orch.run_until_idle(timeout=30))
        row = self.orch.core.get(t.task_id)
        self.assertEqual(row["status"], "completed")
        self.assertEqual(row["attempts"], 2)
        self.assertEqual(json.loads(row["result"])["output"]["sum"], 3)
        types = [e["type"] for e in self.orch.store.events(task_id=t.task_id)]
        self.assertIn("retry_scheduled", types)
        self.assertEqual(self.orch.check_invariants(), [])

    def test_malformed_output(self):
        self.make()
        self.worker("malformed_worker.py", caps=["x"])
        t = self.orch.submit({}, requires=["x"], max_attempts=1)
        self.assertEqual(self.wait_status(t.task_id, {"failed"}), "failed")
        self.assertEqual(self.orch.store.get_task(t.task_id)["last_failure_kind"],
                         "malformed_output")

    def test_missing_result_file_is_a_crash(self):
        self.make()
        self.worker("noresult_worker.py", caps=["x"])
        t = self.orch.submit({}, requires=["x"], max_attempts=1)
        self.assertEqual(self.wait_status(t.task_id, {"failed"}), "failed")
        self.assertEqual(self.orch.store.get_task(t.task_id)["last_failure_kind"], "worker_crash")

    def test_false_success_is_caught_by_independent_verification(self):
        self.make(allow_spec_command_verifier=True)
        self.worker("liar_then_honest.py", caps=["x"])
        counter = os.path.join(self.dir, "lies")
        t = self.orch.submit({"items": [4, 5, 6], "counter": counter}, requires=["x"],
                             acceptance=self.acceptance(), max_attempts=3)
        self.assertTrue(self.orch.run_until_idle(timeout=30))
        row = self.orch.core.get(t.task_id)
        self.assertEqual(row["status"], "completed")
        self.assertEqual(row["attempts"], 2)
        self.assertEqual(json.loads(row["result"])["output"], {"sum": 15})
        self.assertEqual(self.orch.store.get_task(t.task_id)["verification_failures"], 1)
        v = self.orch.store.verifications_for(t.task_id)
        self.assertEqual([x["passed"] for x in v], [0, 1])
        self.assertEqual(self.orch.check_invariants(), [])

    def test_timeout_kills_the_process_group(self):
        self.make()
        self.worker("hang_worker.py", caps=["x"])
        t = self.orch.submit({"sleep": 30}, requires=["x"], attempt_timeout=0.6, max_attempts=1)
        self.assertEqual(self.wait_status(t.task_id, {"failed"}, timeout=20), "failed")
        self.assertEqual(self.orch.store.get_task(t.task_id)["last_failure_kind"], "timeout")
        pid = self.pid_of(t.task_id)
        self.assertFalse(alive(pid), "timed-out worker process must be dead")
        self.assertEqual(self.orch.check_invariants(), [])

    def test_heartbeat_loss_kills_the_process(self):
        self.make()
        self.worker("hang_worker.py", caps=["x"])
        t = self.orch.submit({"sleep": 30}, requires=["x"], heartbeat_timeout=0.6,
                             attempt_timeout=30, max_attempts=1)
        self.assertEqual(self.wait_status(t.task_id, {"failed"}, timeout=20), "failed")
        self.assertEqual(self.orch.store.get_task(t.task_id)["last_failure_kind"],
                         "heartbeat_lost")
        self.assertFalse(alive(self.pid_of(t.task_id)))
        self.assertEqual(self.orch.check_invariants(), [])

    def test_external_sigkill_is_detected_and_retried(self):
        self.make()
        self.worker("slow_worker.py", caps=["x"])
        t = self.orch.submit({"i": 1, "sleep": 0.8}, requires=["x"], max_attempts=2)
        self.orch.tick()
        pid = self.pid_of(t.task_id)
        self.assertTrue(alive(pid))
        os.killpg(os.getpgid(pid), signal.SIGKILL)      # simulate a worker killed from outside
        self.assertTrue(self.orch.run_until_idle(timeout=30))
        row = self.orch.core.get(t.task_id)
        self.assertEqual(row["status"], "completed")
        self.assertEqual(row["attempts"], 2)
        self.assertEqual(self.orch.check_invariants(), [])


class TestWorkerIsolation(ProcessBase):
    def test_worker_gets_no_secrets_and_no_db_path(self):
        self.make()
        os.environ["ORCH_TEST_SECRET"] = "top-secret-value"
        try:
            self.worker("env_probe_worker.py", caps=["x"])
            t = self.orch.submit({"hello": 1}, requires=["x"])
            self.assertTrue(self.orch.run_until_idle(timeout=30))
            out = json.loads(self.orch.core.get(t.task_id)["result"])["output"]
            self.assertNotIn("ORCH_TEST_SECRET", out["env_keys"])
            self.assertEqual(out["spec_keys"],
                             sorted(["task_id", "attempt", "worker_id", "payload",
                                     "deadline", "dir", "spec_file", "result_file",
                                     "heartbeat_file", "heartbeat_interval", "priority",
                                     "max_result_bytes"]))
            self.assertNotIn("attempt_id", out["spec_keys"])
            self.assertNotIn("fence", out["spec_keys"])
            blob = json.dumps(out)
            self.assertNotIn(self.db, blob)          # no database path
            self.assertNotIn("top-secret-value", blob)
            self.assertTrue(out["cwd"].endswith(os.path.basename(out["cwd"])))
            self.assertEqual(len(out["argv"]), 1)
        finally:
            os.environ.pop("ORCH_TEST_SECRET", None)

    def test_inflight_attempt_has_no_lease_authority(self):
        """A worker cannot complete a task by itself: it never sees attempt_id/fence."""
        self.make()
        self.worker("env_probe_worker.py", caps=["x"])
        t = self.orch.submit({}, requires=["x"])
        self.orch.tick()
        a = self.orch.store.last_assignment(t.task_id)
        spec = json.load(open(os.path.join(self.orch.workdir, a["assignment_id"], "spec.json")))
        self.assertNotIn("fence", spec)
        self.assertNotIn("db", spec)
        self.assertNotIn("db_path", spec)


if __name__ == "__main__":
    unittest.main(verbosity=2)
