"""Unit tests for the scheduling engine: eligibility, ordering, fairness, capacity."""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import orch_support  # noqa: E402,F401
from orchestrator import models  # noqa: E402


class SchedBase(orch_support.Base):
    def setUp(self):
        super().setUp()
        self.o = self.make(max_inflight=10, aging_interval=0)   # aging off unless a test sets it
        self.o.start()
        self.s = self.o.scheduler

    def meta(self, tid):
        return self.o.store.get_task(tid)

    def row(self, tid):
        return self.o.core.get(tid)

    def eligibility(self, tid):
        rows = self.s.rows()
        return self.s.eligibility(self.s.spec(self.meta(tid), rows[tid]), rows[tid], rows,
                                  self.o.clock())


class TestEligibility(SchedBase):
    def test_ready_task(self):
        self.scripted(caps=["math"])
        r = self.submit(requires=["math"])
        self.assertEqual(self.eligibility(r.task_id).code, "ready")

    def test_dependency_blocks_until_completed(self):
        self.scripted(caps=["math"])
        a = self.submit()
        b = self.submit(depends_on=[a.task_id])
        el = self.eligibility(b.task_id)
        self.assertFalse(el.ok)
        self.assertEqual(el.code, "blocked_dependency")
        self.assertEqual(el.blocked_by, [(a.task_id, "queued")])
        self.o.core.cancel(a.task_id)
        self.assertEqual(self.eligibility(b.task_id).code, "dependency_failed")

    def test_failed_dependency_is_terminal_for_dependents(self):
        r = self.scripted(caps=["math"])
        a = self.submit(max_attempts=1)
        b = self.submit(depends_on=[a.task_id])
        self.o.tick()
        r.fail(self.attempt(r), "nope", "permanent")
        self.o.tick()
        self.assertEqual(self.status_of(a.task_id), "failed")
        # the dependent is cancelled by the cascade and never runs
        self.assertEqual(self.status_of(b.task_id), "cancelled")
        self.assertTrue(any(e["type"] == "dependency_failed"
                            for e in self.o.store.events(task_id=b.task_id)))
        el = self.eligibility(b.task_id)
        self.assertEqual(el.code, "not_queued")

    def test_missing_dependency(self):
        self.scripted(caps=["math"])
        # missing dependencies are rejected at submit; the scheduler's 'missing'
        # branch is defense-in-depth for store-level inconsistencies, exercised
        # here by writing the metadata directly
        with self.assertRaises(models.MissingDependency):
            self.submit(depends_on=["does-not-exist"])
        spec = models.TaskSpec({}, task_id="t_raw", depends_on=("does-not-exist",),
                               created_at=self.o.clock())
        self.o.store.put_task(spec)
        self.o.core.enqueue({}, task_id="t_raw")
        el = self.eligibility("t_raw")
        self.assertEqual(el.code, "blocked_dependency")
        self.assertEqual(el.missing_deps, ["does-not-exist"])

    def test_backoff_window(self):
        self.scripted(caps=["math"])
        r = self.submit()
        self.o.store.update_task(r.task_id, backoff_until=self.o.clock() + 30)
        self.assertEqual(self.eligibility(r.task_id).code, "backoff")
        self.clk.adv(31)
        self.assertEqual(self.eligibility(r.task_id).code, "ready")

    def test_deadline_passed(self):
        self.scripted(caps=["math"])
        r = self.submit(deadline=self.o.clock() + 5)
        self.assertEqual(self.eligibility(r.task_id).code, "ready")
        self.clk.adv(6)
        self.assertEqual(self.eligibility(r.task_id).code, "deadline_passed")

    def test_no_worker(self):
        self.scripted(caps=["math"])
        r = self.submit(requires=["astrophysics"])
        el = self.eligibility(r.task_id)
        self.assertEqual(el.code, "no_worker")
        self.assertTrue(any("no worker has capabilities" in x for x in el.reasons))

    def test_cycle_rejected_at_submit(self):
        # a self-dependency is the one cycle reachable through submit (forward
        # references are rejected as missing before the cycle walk runs)
        with self.assertRaises(models.DependencyCycle):
            self.submit(task_id="a", depends_on=["a"])
        # multi-node cycles are still caught by the walk when the graph itself
        # contains one (store-level inconsistency, crash recovery, ...)
        x = models.TaskSpec({}, task_id="x", depends_on=("y",), created_at=self.o.clock())
        y = models.TaskSpec({}, task_id="y", depends_on=("x",), created_at=self.o.clock())
        self.o.store.put_task(x)
        self.o.store.put_task(y)
        with self.assertRaises(models.DependencyCycle):
            self.submit(depends_on=["x"])


class TestOrdering(SchedBase):
    def test_priority_order(self):
        self.scripted(caps=["x"], conc=1)
        low = self.submit(priority=0)
        high = self.submit(priority=10)
        plan = self.s.plan(1)
        self.assertEqual([p[0].task_id for p in plan], [high.task_id])

    def test_fifo_within_same_priority(self):
        self.scripted(caps=["x"], conc=2)
        a = self.submit()
        b = self.submit()
        plan = self.s.plan(2)
        self.assertEqual([p[0].task_id for p in plan], [a.task_id, b.task_id])

    def test_aging_prevents_starvation(self):
        self.o.scheduler.aging_interval = 10.0
        self.o.scheduler.aging_step = 1
        self.scripted(caps=["x"], conc=1)
        old_low = self.submit(priority=0)
        self.clk.adv(100)                      # +10 aging bonus
        new_high = self.submit(priority=5)
        plan = self.s.plan(1)
        self.assertEqual([p[0].task_id for p in plan], [old_low.task_id])
        # a fresh high-priority task still wins against a fresh low-priority one
        self.clk.adv(100)
        newer = self.submit(priority=100)
        plan = self.s.plan(1)
        self.assertEqual([p[0].task_id for p in plan], [newer.task_id])

    def test_aging_bonus_is_capped(self):
        self.o.scheduler.aging_interval = 10.0
        self.o.scheduler.max_aging = 5
        self.scripted(caps=["x"], conc=1)
        self.submit(priority=0)
        self.clk.adv(10_000)
        high = self.submit(priority=100)
        plan = self.s.plan(1)
        self.assertEqual([p[0].task_id for p in plan], [high.task_id])


class TestPlanning(SchedBase):
    def test_capacity_bounds_dispatch(self):
        self.scripted(caps=["x"], conc=5)
        for _ in range(5):
            self.submit(requires=["x"])
        self.assertEqual(len(self.s.plan(2)), 2)
        self.assertEqual(self.s.plan(0), [])

    def test_per_worker_concurrency(self):
        self.scripted("w1", caps=["x"], conc=2)
        for _ in range(4):
            self.submit(requires=["x"])
        self.assertEqual(len(self.s.plan(10)), 2)
        self.assertEqual(len(self.o.store.live_loads()), 0)   # planning does not dispatch

    def test_blocked_head_does_not_stall_the_queue(self):
        self.scripted(caps=["x"], conc=1)
        # blocked head: depends on a task that can never be dispatched (no worker)
        dep = self.submit(requires=["absent-capability"])
        blocked = self.submit(priority=100, depends_on=[dep.task_id])
        free = self.submit(priority=0)
        plan = self.s.plan(1)
        self.assertEqual([p[0].task_id for p in plan], [free.task_id])

    def test_planner_never_selects_incompatible_worker(self):
        self.scripted("math", caps=["math"])
        self.scripted("text", caps=["text"])
        m = self.submit(requires=["math"])
        t = self.submit(requires=["text"])
        plan = self.s.plan(5)
        pairs = {p[0].task_id: p[1]["worker_id"] for p in plan}
        self.assertEqual(pairs, {m.task_id: "math", t.task_id: "text"})

    def test_banned_worker_not_reused_after_verification_failure(self):
        self.scripted("w1", caps=["x"])
        self.scripted("w2", caps=["x"])
        r = self.submit(requires=["x"])
        self.o.store.ban_worker(r.task_id, "w1")
        plan = self.s.plan(5)
        self.assertEqual([p[1]["worker_id"] for p in plan], ["w2"])


class TestExplain(SchedBase):
    def test_explain_queued_blocked(self):
        self.scripted(caps=["x"])
        a = self.submit()
        b = self.submit(depends_on=[a.task_id])
        out = self.o.explain(b.task_id)
        self.assertEqual(out["state"], "blocked_dependency")
        self.assertTrue(out["reasons"])
        self.assertEqual(out["status"], "queued")

    def test_explain_reports_queue_position(self):
        self.scripted(caps=["x"], conc=1)
        for _ in range(3):
            self.submit(priority=5)
        last = self.submit(priority=0)
        out = self.o.explain(last.task_id)
        self.assertEqual(out["state"], "ready")
        self.assertEqual(out["ahead_in_queue"], 3)

    def test_explain_running_and_failed(self):
        r = self.scripted(caps=["x"])
        t = self.submit(requires=["x"])
        self.o.tick()
        out = self.o.explain(t.task_id)
        self.assertEqual(out["state"], "running")
        self.assertEqual(out["assignment"]["worker_id"], "w1")
        r.fail(self.attempt(r), "bad", "permanent")
        self.o.tick()
        out = self.o.explain(t.task_id)
        self.assertEqual(out["state"], "failed")
        self.assertEqual(out["last_assignment"]["failure_kind"], "permanent")

    def test_explain_unknown_task(self):
        self.assertIn("error", self.o.explain("nope"))

    def test_explain_no_worker(self):
        self.scripted(caps=["x"])
        t = self.submit(requires=["y"])
        out = self.o.explain(t.task_id)
        self.assertEqual(out["state"], "no_worker")
        self.assertEqual(out["capable_workers"], [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
