"""Lifecycle tests: dispatch, verification, retries, timeouts, staleness, cancellation.

All deterministic: controllable clock, scripted runners, explicit ticks.
"""
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import orch_support  # noqa: E402,F401
from orchestrator import Orchestrator, models  # noqa: E402
from orchestrator.verification import CallableVerifier, VerificationEngine  # noqa: E402
from orchestrator.workers import ScriptedRunner  # noqa: E402
from taskcore import StaleAttempt  # noqa: E402


class LifecycleBase(orch_support.Base):
    def setUp(self):
        super().setUp()
        self.o = self.make(max_inflight=4, aging_interval=0)
        self.o.start()

    def dispatch(self, runner, payload=None, wid="w1", **kw):
        t = self.submit({} if payload is None else payload, **kw)
        self.o.tick()
        self.assertTrue(runner.started, "task was not dispatched")
        return t.task_id, runner.started[-1]

    def finish(self, runner, result):
        runner.finish(runner.started[-1], result)
        return self.o.tick()


class TestHappyPath(LifecycleBase):
    def test_dispatch_verify_complete(self):
        r = self.scripted(caps=["x"])
        tid, ctx = self.dispatch(r, {"n": 1}, requires=["x"],
                                 acceptance={"verifier": "schema", "required": ["sum"],
                                             "types": {"sum": "int"}})
        self.assertEqual(self.status_of(tid), "running")
        self.finish(r, {"sum": 6})
        self.assertEqual(self.status_of(tid), "completed")
        row = self.o.core.get(tid)
        result = json.loads(row["result"])
        self.assertEqual(result["output"], {"sum": 6})
        self.assertTrue(result["verification"]["passed"])
        self.assertEqual(result["verification"]["verifier"], "schema")
        self.assertEqual(row["attempts"], 1)
        self.assertHealthy()

    def test_audit_history_shows_each_decision(self):
        r = self.scripted(caps=["x"])
        tid, _ = self.dispatch(r, requires=["x"])
        self.finish(r, {"ok": True})
        types = [e["type"] for e in self.o.store.events(task_id=tid)]
        for expected in ("submitted", "dispatched", "execution_finished",
                         "verification_started", "verification_passed", "completed"):
            self.assertIn(expected, types)
        states = [json.loads(e["detail"])["to"] for e in self.o.store.events(task_id=tid)
                  if e["type"] == "assignment"]
        self.assertEqual(states, ["reserved", "active", "execution_done", "verifying", "verified"])
        hist = self.o.history(tid)
        self.assertEqual(hist[0]["type"], "enqueued")
        self.assertEqual(hist[-1]["type"], "completed")

    def test_one_task_per_attempt_and_no_duplicate_completion(self):
        r = self.scripted(caps=["x"])
        tid, ctx = self.dispatch(r, requires=["x"])
        self.finish(r, {"v": 1})
        self.o.tick()
        self.o.tick()
        completes = [e for e in self.o.core.events(tid) if e["type"] == "completed"]
        self.assertEqual(len(completes), 1)
        self.assertEqual(len(self.o.store.assignments_for(tid)), 1)
        self.assertHealthy()

    def test_max_inflight_is_respected(self):
        self.o.max_inflight = 2
        r = self.scripted(caps=["x"], conc=5)
        for _ in range(5):
            self.submit(requires=["x"])
        self.o.tick()
        self.assertEqual(len(self.o.store.live_assignments()), 2)
        self.assertEqual(len(r.started), 2)


class TestRetries(LifecycleBase):
    def test_retryable_failure_backs_off_then_retries(self):
        r = self.scripted(caps=["x"])
        tid, ctx = self.dispatch(r, requires=["x"])
        r.fail(ctx, "transient", "retryable")
        self.o.tick()
        self.assertEqual(self.status_of(tid), "queued")
        meta = self.o.store.get_task(tid)
        self.assertIsNotNone(meta["backoff_until"])
        self.assertEqual(meta["last_failure_kind"], "retryable")
        # still inside the backoff window: no dispatch
        self.o.tick()
        self.assertEqual(len(r.started), 1)
        self.clk.adv(2.0)
        self.o.tick()
        self.assertEqual(len(r.started), 2)
        self.finish(r, {"ok": True})
        self.assertEqual(self.status_of(tid), "completed")
        self.assertEqual(self.o.core.get(tid)["attempts"], 2)
        self.assertHealthy()

    def test_permanent_failure_is_terminal(self):
        r = self.scripted(caps=["x"])
        tid, ctx = self.dispatch(r, requires=["x"], max_attempts=5)
        r.fail(ctx, "bad input", "permanent")
        self.o.tick()
        self.assertEqual(self.status_of(tid), "failed")
        self.assertEqual(self.o.core.get(tid)["attempts"], 1)
        self.assertTrue(any(e["type"] == "failed_terminal"
                            for e in self.o.store.events(task_id=tid)))
        self.assertHealthy()

    def test_retry_exhaustion(self):
        r = self.scripted(caps=["x"])
        tid, _ = self.dispatch(r, requires=["x"], max_attempts=2)
        for i in range(2):
            self.o.tick()                      # make sure the attempt is running
            r.fail(r.started[-1], "boom", "retryable")
            self.o.tick()
            self.clk.adv(5.0)
        self.assertEqual(self.status_of(tid), "failed")
        self.assertEqual(self.o.core.get(tid)["attempts"], 2)
        types = [e["type"] for e in self.o.store.events(task_id=tid)]
        self.assertEqual(types.count("retry_scheduled"), 1)
        self.assertEqual(types.count("failed_terminal"), 1)
        self.assertHealthy()

    def test_failure_does_not_stop_other_tasks(self):
        r = self.scripted(caps=["x"], conc=2)
        a = self.submit(requires=["x"], max_attempts=1)
        b = self.submit(requires=["x"])
        self.o.tick()
        ctx_a = [c for c in r.started if c.task_id == a.task_id][0]
        r.fail(ctx_a, "boom", "permanent")
        self.o.tick()
        self.assertEqual(self.status_of(a.task_id), "failed")
        self.assertEqual(self.status_of(b.task_id), "running")
        ctx_b = [c for c in r.started if c.task_id == b.task_id][0]
        r.finish(ctx_b, {"ok": 1})
        self.o.tick()
        self.assertEqual(self.status_of(b.task_id), "completed")
        self.assertHealthy()


class TestVerification(LifecycleBase):
    def _wrong_then_right(self):
        """A worker that reports a wrong sum on attempt 1 and the right one later."""
        def fn(task):
            if task.attempt == 1:
                return {"sum": 999}
            return {"sum": sum(task.payload["items"])}
        return fn

    def test_false_success_is_rejected_and_retried(self):
        eng = VerificationEngine()
        eng.register_callable("sum_check",
                              lambda ctx: sum(ctx.payload["items"]) == (ctx.result or {}).get("sum"))
        self.o.verifier = eng
        r = self.scripted(caps=["x"])
        tid, _ = self.dispatch(r, {"items": [1, 2, 3]}, requires=["x"],
                               acceptance={"verifier": "callable", "name": "sum_check"})
        r.finish(r.started[-1], {"sum": 999})
        self.o.tick()
        self.assertEqual(self.status_of(tid), "queued")     # not completed on the claim
        self.assertEqual(self.o.store.get_task(tid)["verification_failures"], 1)
        self.clk.adv(5)
        self.o.tick()
        self.assertEqual(len(r.started), 2)
        r.finish(r.started[-1], {"sum": 6})
        self.o.tick()
        self.assertEqual(self.status_of(tid), "completed")
        self.assertEqual(json.loads(self.o.core.get(tid)["result"])["output"], {"sum": 6})
        self.assertEqual(len(self.o.store.verifications_for(tid)), 2)
        self.assertHealthy()

    def test_verification_terminal_policy(self):
        self.o.verifier = VerificationEngine()
        self.o.verifier.register_callable("never", lambda ctx: (False, ["nope"]))
        r = self.scripted(caps=["x"])
        tid, _ = self.dispatch(r, requires=["x"],
                               acceptance={"verifier": "callable", "name": "never"},
                               on_verification_failure="fail", max_attempts=5)
        r.finish(r.started[-1], {"sum": 1})
        self.o.tick()
        self.assertEqual(self.status_of(tid), "failed")
        self.assertEqual(self.o.core.get(tid)["attempts"], 1)
        ev = self.o.store.events(task_id=tid, type_="failed_terminal")
        self.assertEqual(json.loads(ev[-1]["detail"])["kind"], "verification_failed")
        self.assertHealthy()

    def test_verification_failure_cap(self):
        self.o.verifier = VerificationEngine()
        self.o.verifier.register_callable("never", lambda ctx: False)
        r = self.scripted(caps=["x"])
        tid, _ = self.dispatch(r, requires=["x"],
                               acceptance={"verifier": "callable", "name": "never"},
                               max_verification_failures=1, max_attempts=10)
        r.finish(r.started[-1], {"a": 1})
        self.o.tick()
        self.assertEqual(self.status_of(tid), "failed")
        self.assertEqual(self.o.core.get(tid)["attempts"], 1)
        self.assertHealthy()

    def test_reassign_bans_the_failing_worker(self):
        self.o.verifier = VerificationEngine()
        self.o.verifier.register_callable("never", lambda ctx: False)
        r1 = self.scripted("w1", caps=["x"])
        r2 = self.scripted("w2", caps=["x"])
        tid, _ = self.dispatch(r1, requires=["x"],
                               acceptance={"verifier": "callable", "name": "never"},
                               on_verification_failure="reassign", max_attempts=5)
        r1.finish(r1.started[-1], {"a": 1})
        self.o.tick()
        self.assertEqual(json.loads(self.o.store.get_task(tid)["banned_workers"]), ["w1"])
        self.clk.adv(5)
        self.o.tick()
        self.assertEqual(len(r2.started), 1)
        self.assertEqual(len(r1.started), 1)
        r2.finish(r2.started[-1], {"a": 2})
        self.o.tick()
        # both workers are banned now, so nothing can take the task: it waits, it does
        # not complete and it does not silently fail
        self.assertEqual(json.loads(self.o.store.get_task(tid)["banned_workers"]), ["w1", "w2"])
        self.assertEqual(self.status_of(tid), "queued")
        self.clk.adv(10)
        self.o.tick()
        self.assertEqual(self.o.explain(tid)["state"], "no_worker")
        self.assertHealthy()

    def test_broken_verifier_cannot_fake_success(self):
        def boom(ctx):
            raise RuntimeError("verifier bug")
        eng = VerificationEngine()
        eng.register(CallableVerifier(boom, name="boom"))
        self.o.verifier = eng
        r = self.scripted(caps=["x"])
        tid, _ = self.dispatch(r, requires=["x"], acceptance={"verifier": "callable", "name": "boom"})
        r.finish(r.started[-1], {"a": 1})
        self.o.tick()
        self.assertNotEqual(self.status_of(tid), "completed")
        self.assertEqual(self.o.store.get_task(tid)["verification_status"], "failed")

    def test_unknown_verifier_is_a_failed_verification(self):
        r = self.scripted(caps=["x"])
        tid, _ = self.dispatch(r, requires=["x"], acceptance={"verifier": "does-not-exist"})
        r.finish(r.started[-1], {"a": 1})
        self.o.tick()
        self.assertNotEqual(self.status_of(tid), "completed")
        v = self.o.store.verifications_for(tid)[-1]
        self.assertEqual(v["passed"], 0)

    def test_missing_result_is_not_success(self):
        r = self.scripted(caps=["x"])
        tid, _ = self.dispatch(r, requires=["x"], max_attempts=1)
        r.finish(r.started[-1], None)
        self.o.tick()
        self.assertEqual(self.status_of(tid), "failed")
        self.assertEqual(self.o.store.verifications_for(tid)[-1]["passed"], 0)


class TestTimeoutsAndStalls(LifecycleBase):
    def test_attempt_timeout_kills_and_retries(self):
        r = self.scripted(caps=["x"])
        tid, ctx = self.dispatch(r, requires=["x"], attempt_timeout=5.0, max_attempts=2)
        self.clk.adv(6)
        self.o.tick()
        self.assertIn(ctx, r.killed)
        self.assertEqual(self.o.core.get(tid)["attempts"], 1)
        self.assertEqual(self.o.store.get_task(tid)["last_failure_kind"], "timeout")
        self.assertEqual(self.status_of(tid), "queued")
        self.clk.adv(5)
        self.o.tick()
        self.assertEqual(len(r.started), 2)
        self.assertHealthy()

    def test_heartbeat_loss_detected(self):
        r = self.scripted(caps=["x"])
        tid, ctx = self.dispatch(r, requires=["x"], heartbeat_timeout=5.0, max_attempts=1)
        self.clk.adv(6)
        self.o.tick()
        self.assertIn(ctx, r.killed)
        self.assertEqual(self.status_of(tid), "failed")
        self.assertEqual(self.o.store.get_task(tid)["last_failure_kind"], "heartbeat_lost")
        self.assertHealthy()

    def test_worker_heartbeat_prevents_stall(self):
        r = self.scripted(caps=["x"])
        tid, ctx = self.dispatch(r, requires=["x"], heartbeat_timeout=5.0)
        for _ in range(4):
            self.clk.adv(4)
            ctx.heartbeat("still working")
            self.o.tick()
        self.assertEqual(self.status_of(tid), "running")

    def test_progress_stall_is_recorded(self):
        r = self.scripted(caps=["x"])
        tid, ctx = self.dispatch(r, requires=["x"], progress_timeout=5.0)
        for _ in range(3):
            self.clk.adv(4)
            ctx.heartbeat()          # alive, but no progress
            self.o.tick()
        self.assertTrue(any(e["type"] == "no_progress"
                            for e in self.o.store.events(task_id=tid)))
        self.assertEqual(self.status_of(tid), "running")

    def test_progress_stall_can_fail_the_attempt(self):
        self.o.on_progress_stall = "fail"
        r = self.scripted(caps=["x"])
        tid, ctx = self.dispatch(r, requires=["x"], progress_timeout=5.0, max_attempts=1)
        self.clk.adv(6)
        self.o.tick()
        self.assertEqual(self.status_of(tid), "failed")

    def test_deadline_before_dispatch_fails_terminal(self):
        r = self.scripted(caps=["x"])
        tid = self.submit(requires=["x"], deadline=self.clk() + 5).task_id
        self.clk.adv(6)
        self.o.tick()
        self.assertEqual(self.status_of(tid), "failed")
        self.assertEqual(self.o.store.get_task(tid)["last_failure_kind"], "deadline_exceeded")
        self.assertEqual(len(r.started), 0)
        self.assertHealthy()


class TestStalenessAndDuplicates(LifecycleBase):
    def test_stale_attempt_cannot_complete(self):
        r = self.scripted(caps=["x"])
        tid, ctx = self.dispatch(r, requires=["x"], max_attempts=3)
        # a restart takes the task lease over after expiry (a raw TaskCore probe
        # plays the successor's TaskCore side; orchestrator-level takeover is
        # covered by the ownership tests)
        from taskcore import TaskCore
        probe = TaskCore(self.db, clock=self.clk, lease_seconds=self.lease_seconds)
        try:
            self.clk.adv(self.lease_seconds + 1)
            self.assertEqual(probe.recover_expired(), [tid])
            claimed = probe.claim("w2", tid)
            self.assertIsNotNone(claimed)
            # the old attempt tries to finish; TaskCore refuses it
            with self.assertRaises(StaleAttempt):
                self.o.core.complete(tid, ctx.attempt_id, ctx.fence, {"stale": True})
            # the orchestrator notices the supersession on its next heartbeat
            self.o.tick()
            self.assertTrue(any(e["type"] == "stale_execution"
                                for e in self.o.store.events(task_id=tid)))
            self.assertEqual(self.o.store.get_assignment(ctx.assignment_id)["state"], "abandoned")
            self.assertEqual(self.o.core.get(tid)["attempt_id"], claimed["attempt_id"])
        finally:
            probe.close()

    def test_duplicate_dispatch_is_prevented(self):
        from orchestrator import OwnershipError
        r = self.scripted(caps=["x"])
        tid, ctx = self.dispatch(r, requires=["x"])
        o2 = Orchestrator(self.db, clock=self.clk, lease_seconds=self.lease_seconds,
                          workdir=os.path.join(self.dir, "work2"))
        r2 = ScriptedRunner()
        try:
            # while the owner is live a second orchestrator cannot even start
            with self.assertRaises(OwnershipError):
                o2.start()
            # after the owner releases the database (detaching, not failing, the
            # in-flight attempt), a successor adopts the running task and still
            # does not dispatch it a second time
            self.o.close(inflight="leave")
            o2.start()
            o2.register_worker("w2", capabilities=["x"], runner=r2)
            o2.tick()
            self.assertEqual(r2.started, [])
            self.assertEqual(len(o2.store.live_assignments()), 1)
            self.assertEqual(o2.core.get(tid)["attempts"], 1)
        finally:
            o2.close(graceful=False)
            self.orch = None

    def test_lost_race_marks_assignment(self):
        r = self.scripted(caps=["x"])
        tid, ctx = self.dispatch(r, requires=["x"])
        # Another instance already holds the claim while our assignment row is gone
        # (a dispatch interrupted between claim and bookkeeping): the reservation must
        # not start a second execution.
        self.o.store.update_assignment(ctx.assignment_id, state="abandoned")
        spec = self.o._spec_for(tid)
        worker = self.o.store.get_worker("w1")
        self.assertFalse(self.o._start_attempt(spec, worker, self.clk()))
        lost = [a for a in self.o.store.assignments_for(tid) if a["state"] == "lost_race"]
        self.assertEqual(len(lost), 1)
        self.assertEqual(self.o.core.get(tid)["attempts"], 1)


class TestCancellation(LifecycleBase):
    def test_cancel_running(self):
        r = self.scripted(caps=["x"])
        tid, ctx = self.dispatch(r, requires=["x"])
        self.assertTrue(self.o.cancel(tid, reason="operator"))
        self.assertEqual(self.status_of(tid), "cancelled")
        self.assertIn(ctx, r.killed)
        self.assertEqual(self.o.store.get_assignment(ctx.assignment_id)["state"], "abandoned")
        self.o.tick()
        self.assertEqual(self.status_of(tid), "cancelled")
        self.assertHealthy()

    def test_cancel_cascades_to_dependents(self):
        r = self.scripted(caps=["x"])
        a = self.submit(requires=["x"])
        b = self.submit(depends_on=[a.task_id])
        c = self.submit(depends_on=[b.task_id])
        self.o.tick()
        self.o.cancel(a.task_id, reason="no longer needed")
        for t in (b, c):
            self.assertEqual(self.status_of(t.task_id), "cancelled")
            self.assertTrue(any(e["type"] == "dependency_failed"
                                for e in self.o.store.events(task_id=t.task_id)))
        self.assertHealthy()

    def test_cancel_terminal_task_is_noop(self):
        r = self.scripted(caps=["x"])
        tid, _ = self.dispatch(r, requires=["x"])
        r.finish(r.started[-1], {"ok": 1})
        self.o.tick()
        self.assertFalse(self.o.cancel(tid))


class TestSubmissionAndWorkers(LifecycleBase):
    def test_idempotent_submit(self):
        a = self.submit({"x": 1}, idem_key="k1", priority=5)
        b = self.submit({"x": 1}, idem_key="k1", priority=5)
        self.assertEqual(a.task_id, b.task_id)
        self.assertTrue(a.created)
        self.assertFalse(b.created)
        self.assertEqual(self.o.store.get_task(a.task_id)["priority"], 5)
        self.assertEqual(self.o.core.counts(), {"queued": 1})

    def test_no_worker_then_worker_registered(self):
        t = self.submit(requires=["gpu"])
        self.o.tick()
        self.assertEqual(self.status_of(t.task_id), "queued")
        self.assertEqual(self.o.explain(t.task_id)["state"], "no_worker")
        self.assertTrue(any(e["type"] == "scheduling_blocked"
                            for e in self.o.store.events(task_id=t.task_id)))
        r = self.scripted(caps=["gpu"])
        self.o.tick()
        self.assertEqual(len(r.started), 1)
        r.finish(r.started[-1], {"ok": 1})
        self.o.tick()
        self.assertEqual(self.status_of(t.task_id), "completed")

    def test_force_unregister_fails_inflight_and_retries_elsewhere(self):
        r1 = self.scripted("w1", caps=["x"])
        r2 = self.scripted("w2", caps=["x"])
        tid, ctx = self.dispatch(r1, requires=["x"])
        self.o.unregister_worker("w1", force=True, reason="retiring")
        self.assertEqual(self.status_of(tid), "queued")
        self.assertEqual(self.o.store.get_assignment(ctx.assignment_id)["state"], "failed")
        self.clk.adv(5)
        self.o.tick()
        self.assertEqual(len(r2.started), 1)
        self.assertHealthy()

    def test_unregister_without_force_refused(self):
        r = self.scripted(caps=["x"])
        tid, _ = self.dispatch(r, requires=["x"])
        from orchestrator.registry import RegistryError
        with self.assertRaises(RegistryError):
            self.o.unregister_worker("w1")
        self.assertEqual(self.status_of(tid), "running")

    def test_quarantined_worker_gets_no_new_tasks(self):
        self.o.registry.quarantine_threshold = 2
        r = self.scripted(caps=["x"])
        for _ in range(2):
            t = self.submit(requires=["x"], max_attempts=1)
            self.o.tick()
            ctx = [c for c in r.started if c.task_id == t.task_id][0]
            r.fail(ctx, "boom", "permanent")
            self.o.tick()
            self.clk.adv(5)
        self.assertEqual(self.o.registry.get("w1")["status"], "quarantined")
        r2 = self.scripted("w2", caps=["x"])
        t3 = self.submit(requires=["x"])
        self.o.tick()
        self.assertEqual([c.task_id for c in r2.started], [t3.task_id])
        self.assertHealthy()

    def test_graceful_close_requeues_inflight(self):
        r = self.scripted(caps=["x"])
        tid, ctx = self.dispatch(r, requires=["x"])
        self.o.close()
        from taskcore import TaskCore
        probe = TaskCore(self.db, clock=self.clk, lease_seconds=self.lease_seconds)
        try:
            self.assertEqual(probe.get(tid)["status"], "queued")
        finally:
            probe.close()
        from orchestrator.store import OrchestrationStore
        st = OrchestrationStore(self.db, self.clk)
        try:
            self.assertEqual(st.get_assignment(ctx.assignment_id)["state"], "failed")
        finally:
            st.close()
        o2 = Orchestrator(self.db, clock=self.clk, lease_seconds=self.lease_seconds,
                          workdir=os.path.join(self.dir, "work2"))
        try:
            o2.start()
            r2 = ScriptedRunner()
            o2.register_worker("w2", capabilities=["x"], runner=r2)
            o2.tick()
            self.assertEqual(len(r2.started), 1)
            r2.finish(r2.started[-1], {"ok": 1})
            o2.tick()
            self.assertEqual(o2.core.get(tid)["status"], "completed")
            self.assertEqual(o2.check_invariants(), [])
        finally:
            o2.close()
            self.orch = None

    def test_status_report_shape(self):
        r = self.scripted(caps=["x"])
        t = self.submit(requires=["x"])
        self.o.tick()
        s = self.o.status()
        self.assertEqual(s["tasks"]["by_status"]["running"], 1)
        self.assertEqual(s["workers"][0]["load"], 1)
        self.assertEqual(s["inflight"][0]["task_id"], t.task_id)
        self.assertIn("orchestrator", self.o.report())
        self.assertGreater(s["audit_events"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
