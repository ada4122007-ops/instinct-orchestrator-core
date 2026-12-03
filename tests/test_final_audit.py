"""Regression tests for the final hardening audit (P1/P2).

One class per defect found in the audit. Each test fails against the code as it
was before the fix:

  A1 attempt budget: a graceful shutdown on the last attempt must not requeue the
     task into a claim that pushes attempts past max_attempts.
  A2 verification outliving the lease: a verifier slower than lease_seconds must
     not lose a verified result to a lease expiry.
  A3 completion payload: a result/evidence value the store cannot hold must not
     turn a verified success into an internal_error retry.
  A4 assignment audit: creation is an audit fact; a reservation is not a
     violation, a transition without creation is.
  A5 deadline accounting: a task is counted as failed only if it was terminated.
  A6 worker result cap: the runner's cap reaches the worker's spec.
  A7 stall timeout: --stall-timeout actually enforces a progress limit.
"""
import json
import os
import sys
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import orch_support  # noqa: E402,F401
from orchestrator import Orchestrator, models  # noqa: E402
from orchestrator.verification import VerificationEngine  # noqa: E402
from orchestrator.workers import ProcessRunner  # noqa: E402
from taskcore import TaskCore  # noqa: E402


class AuditBase(orch_support.Base):
    def setUp(self):
        super().setUp()
        self.o = self.make(max_inflight=4, aging_interval=0)
        self.o.start()

    def dispatch(self, runner, payload=None, **kw):
        t = self.submit({} if payload is None else payload, **kw)
        self.o.tick()
        self.assertTrue(runner.started, "task was not dispatched")
        return t.task_id, runner.started[-1]


class TestAttemptBudget(AuditBase):
    """A1: the attempt budget is authoritative at every exit path."""

    def test_graceful_shutdown_on_the_last_attempt_stays_terminal(self):
        r = self.scripted(caps=["x"])
        tid, _ = self.dispatch(r, requires=["x"], max_attempts=1)
        self.assertEqual(self.o.core.get(tid)["attempts"], 1)
        self.o.close()                                   # graceful == "fail"
        self.o = None
        core = TaskCore(self.db, clock=self.clk, lease_seconds=self.lease_seconds)
        try:
            row = core.get(tid)
            self.assertEqual(row["status"], "failed",
                             "the last attempt must fail terminally, not requeue")
            self.assertEqual(row["attempts"], row["max_attempts"])
            self.assertIsNone(row["lease_owner"])
            self.assertIsNone(row["lease_expires"])
            self.assertEqual(core.check_invariants(), [])
        finally:
            core.close()
        # a new orchestrator must not start a second attempt for a spent budget
        o2 = self.make(max_inflight=4, aging_interval=0)
        r2 = self.scripted(caps=["x"])
        o2.start()
        o2.tick()
        self.assertEqual(r2.started, [])
        self.assertEqual(o2.core.get(tid)["attempts"], 1)
        self.assertEqual(o2.check_invariants(), [])

    def test_graceful_shutdown_with_budget_left_requeues(self):
        r = self.scripted(caps=["x"])
        tid, _ = self.dispatch(r, requires=["x"], max_attempts=3)
        self.o.close()
        self.o = None
        core = TaskCore(self.db, clock=self.clk, lease_seconds=self.lease_seconds)
        try:
            self.assertEqual(core.get(tid)["status"], "queued")
            self.assertEqual(core.get(tid)["attempts"], 1)
            self.assertEqual(core.check_invariants(), [])
        finally:
            core.close()

    def test_fail_retry_true_cannot_exceed_max_attempts(self):
        core = TaskCore(self.db, clock=self.clk, lease_seconds=self.lease_seconds)
        try:
            tid, _ = core.enqueue({}, max_attempts=2)
            for attempt in (1, 2):
                c = core.claim("w")
                self.assertEqual(c["attempt"], attempt)
                core.fail(tid, c["attempt_id"], c["fence"], "boom", retry=True)
            row = core.get(tid)
            self.assertEqual(row["status"], "failed")
            self.assertEqual(row["attempts"], row["max_attempts"])
            self.assertEqual(core.check_invariants(), [])
        finally:
            core.close()


class TestVerificationLease(AuditBase):
    """A2: verification runs inside a tick, so it must keep the lease alive."""

    def test_verifier_slower_than_the_lease_still_completes(self):
        eng = VerificationEngine()
        eng.register_callable("slow", lambda ctx: (time.sleep(0.9), True)[1])
        self.o.close(inflight="kill")
        self.o = self.make(max_inflight=2, aging_interval=0, clock=time.time,
                           lease_seconds=0.4, verification=eng)
        r = self.scripted(caps=["x"])
        self.o.start()
        tid, _ = self.dispatch(r, requires=["x"], acceptance={"verifier": "callable",
                                                             "name": "slow"})
        r.finish(r.started[-1], {"ok": 1})
        self.o.tick()                                    # verification outlives the lease
        row = self.o.core.get(tid)
        self.assertEqual(row["status"], "completed", "verified work must not be discarded")
        self.assertEqual(row["attempts"], 1)
        types = [e["type"] for e in self.o.store.events(task_id=tid)]
        self.assertNotIn("stale_completion_rejected", types)
        self.assertNotIn("lease_expired", types)
        self.assertEqual(self.o.check_invariants(), [])


class TestCompletionPayload(AuditBase):
    """A3: an unstorable value must not defeat a passing verification."""

    def test_unstorable_result_and_evidence_still_complete(self):
        eng = VerificationEngine()
        eng.register_callable("weird",
                              lambda ctx: models.VerificationResult(True, ["looks fine"],
                                                                    {"obj": object()}))
        self.o.close(inflight="kill")
        self.o = self.make(max_inflight=2, aging_interval=0, verification=eng)
        r = self.scripted(caps=["x"])
        self.o.start()
        tid, _ = self.dispatch(r, requires=["x"], acceptance={"verifier": "callable",
                                                             "name": "weird"})
        r.finish(r.started[-1], {"sum": 6, "when": object()})
        self.o.tick()
        row = self.o.core.get(tid)
        self.assertEqual(row["status"], "completed")
        stored = json.loads(row["result"])
        self.assertEqual(stored["output"]["sum"], 6)
        self.assertIsInstance(stored["output"]["when"], str)
        self.assertEqual(self.o.store.get_task(tid)["verification_status"], "passed")
        types = [e["type"] for e in self.o.store.events(task_id=tid)]
        self.assertIn("result_coerced", types)
        self.assertNotIn("internal_error", types)
        self.assertEqual(self.o.check_invariants(), [])

    def test_nan_in_evidence_still_completes(self):
        eng = VerificationEngine()
        eng.register_callable("nan",
                              lambda ctx: models.VerificationResult(True, ["ok"],
                                                                    {"score": float("nan")}))
        self.o.close(inflight="kill")
        self.o = self.make(max_inflight=2, aging_interval=0, verification=eng)
        r = self.scripted(caps=["x"])
        self.o.start()
        tid, _ = self.dispatch(r, requires=["x"], acceptance={"verifier": "callable",
                                                             "name": "nan"})
        r.finish(r.started[-1], {"ok": 1})
        self.o.tick()
        self.assertEqual(self.o.core.get(tid)["status"], "completed")
        self.assertEqual(self.o.check_invariants(), [])


class TestAssignmentAudit(AuditBase):
    """A4: the assignment audit log explains creation as well as transitions."""

    def test_creation_is_audited_and_a_reservation_is_not_a_violation(self):
        t = self.submit(requires=["x"])
        self.o.store.create_assignment("as_probe", t.task_id, "w1", now=self.o.clock())
        events = self.o.store.events(type_="assignment")
        self.assertEqual(len(events), 1)
        detail = json.loads(events[0]["detail"])
        self.assertIsNone(detail["from"])
        self.assertEqual(detail["to"], "reserved")
        self.assertEqual(self.o.check_invariants(), [],
                         "a reservation waiting for its claim is a legal state")

    def test_transition_without_a_creation_record_is_a_violation(self):
        t = self.submit(requires=["x"])
        # a row written without its audit record, plus a transition that claims one:
        # exactly the gap the creation record exists to close
        self.o.store.db.execute(
            "INSERT INTO orch_assignments(assignment_id,task_id,worker_id,state,started_at,"
            "updated_at) VALUES('as_ghost',?,'w9','failed',1.0,1.0)", (t.task_id,))
        self.o.store.event("assignment", task_id=t.task_id, assignment_id="as_ghost",
                           detail={"assignment_id": "as_ghost", "from": "active",
                                   "to": "failed", "reason": "forged"})
        bad = self.o.check_invariants()
        self.assertTrue(any("before the assignment was created" in b for b in bad), bad)

    def test_crash_between_reservation_and_claim_is_recovered(self):
        t = self.submit(requires=["x"])
        self.o.store.create_assignment("as_crash", t.task_id, "w1", now=self.o.clock())
        self.o.close(inflight="kill")
        self.o = self.make(max_inflight=4, aging_interval=0)
        r = self.scripted(caps=["x"])
        self.o.start()
        self.assertEqual(self.o.store.get_assignment("as_crash")["state"], "lost_race")
        self.o.tick()
        self.assertEqual(len(r.started), 1)
        r.finish(r.started[-1], {"ok": 1})
        self.o.tick()
        self.assertEqual(self.o.core.get(t.task_id)["status"], "completed")
        self.assertEqual(self.o.check_invariants(), [])


class TestDeadlineAccounting(AuditBase):
    """A5: report.failed counts terminations that actually happened."""

    def test_deadline_expiry_counts_only_real_terminations(self):
        self.submit(requires=["x"], deadline=self.clk() + 1)
        self.clk.adv(5)
        report = self.o.tick()
        self.assertEqual(report.failed, 1)
        # the task is terminal now: a second pass must not count it again
        report = self.o.tick()
        self.assertEqual(report.failed, 0)
        # a claim that cannot happen must not be reported as a failure
        self.submit(requires=["x"], deadline=self.clk() + 1)
        self.clk.adv(5)
        original = self.o.core.claim
        self.o.core.claim = lambda *a, **k: None
        try:
            report = self.o.tick()
        finally:
            self.o.core.claim = original
        self.assertEqual(report.failed, 0)


class TestWorkerResultCap(orch_support.ProcessBase):
    """A6: the runner's cap is passed to the worker, so the worker self-reports."""

    def test_spec_carries_the_runner_result_cap(self):
        self.make()
        runner = ProcessRunner([sys.executable, orch_support.worker_script("big_result_worker.py")],
                               max_result_bytes=300)
        self.orch.register_worker("w1", capabilities=["x"], runner=runner)
        t = self.orch.submit({"size": 5000}, requires=["x"], max_attempts=1)
        self.assertTrue(self.orch.run_until_idle(timeout=30))
        row = self.orch.core.get(t.task_id)
        self.assertEqual(row["status"], "failed")
        self.assertIn("malformed_output", row["error"])
        # the worker reported the cap itself instead of writing an oversize file that
        # the runner then rejected on read
        self.assertIn("result of", row["error"])
        self.assertNotIn("result file of", row["error"])
        self.assertEqual(self.orch.check_invariants(), [])


class TestCrossProcessCancel(AuditBase):
    """A8: an operator command must not take over a running orchestrator."""

    def test_cli_cancel_is_refused_while_another_orchestrator_owns_the_db(self):
        import contextlib
        import io
        from orchestrator import cli
        from orchestrator import OwnershipError  # noqa: F401
        r = self.scripted(caps=["x"])
        a = self.submit(requires=["x"]).task_id
        b = self.submit(requires=["x"]).task_id
        self.o.tick()
        self.assertEqual(self.o.core.get(a)["status"], "running")
        self.assertEqual(self.o.core.get(b)["status"], "queued")
        # a second process (the CLI) does not own this database: its cancel is
        # refused instead of mutating state behind the owner's back
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli.main(["--db", self.db, "cancel", "--task", a, "--reason", "test"])
        self.assertEqual(rc, 2)
        out = json.loads(buf.getvalue())
        self.assertFalse(out["cancelled"])
        self.assertIn("owned by", out["error"])
        self.assertEqual(self.o.core.get(a)["status"], "running",
                         "a refused cancel must not touch the task")
        self.assertEqual(self.o.registry.get("w1")["status"], "online")
        self.assertEqual([c.task_id for c in r.killed], [])
        # the owner's own cancel still works exactly as before
        self.assertTrue(self.o.cancel(a, "test"))
        self.o.tick()
        self.assertEqual(self.o.core.get(a)["status"], "cancelled")
        self.assertEqual([c.task_id for c in r.killed], [a],
                         "the cancelled attempt must be released, not left unsupervised")
        self.assertEqual(self.o.core.get(b)["status"], "running",
                         "the rest of the work must keep flowing")
        self.assertEqual(self.o.check_invariants(), [])

    def test_second_operator_cannot_acquire_ownership_or_mutate(self):
        from orchestrator import OwnershipError
        r = self.scripted(caps=["x"])
        a = self.submit(requires=["x"]).task_id
        self.o.tick()
        o2 = Orchestrator(self.db, clock=self.clk, lease_seconds=self.lease_seconds,
                          workdir=os.path.join(self.dir, "w2"))
        try:
            # a second active orchestrator cannot take ownership of this database
            with self.assertRaises(OwnershipError):
                o2.start()
            # recover=False is a read-only open, not ownership: it cannot mutate
            o2.start(recover=False)
            with self.assertRaises(OwnershipError):
                o2.cancel(a, "second operator")
        finally:
            o2.close(inflight="kill")
        self.assertEqual(self.o.registry.get("w1")["status"], "online")
        self.o.tick()
        self.assertEqual(self.o.core.get(a)["status"], "running",
                         "a refused second operator must leave the owner's work alone")
        self.assertEqual([c.task_id for c in r.killed], [])
        self.assertEqual(self.o.check_invariants(), [])


class TestStallTimeout(AuditBase):
    """A7: the operator-facing stall timeout is enforced, not just stored."""

    def test_stall_timeout_sets_the_progress_limit(self):
        self.o.close(inflight="kill")
        self.o = self.make(max_inflight=2, aging_interval=0, stall_timeout=5.0)
        self.assertEqual(self.o.default_progress_timeout, 5.0)
        r = self.scripted(caps=["x"])
        self.o.start()
        tid, _ = self.dispatch(r, requires=["x"])
        self.clk.adv(6)
        self.o.tick()
        events = [e for e in self.o.store.events(task_id=tid) if e["type"] == "no_progress"]
        self.assertEqual(len(events), 1)
        self.assertEqual(json.loads(events[0]["detail"])["limit"], 5.0)
        self.assertEqual(self.o.core.get(tid)["status"], "running")   # recorded, not killed


if __name__ == "__main__":
    unittest.main(verbosity=2)
