"""Regression tests for the two P2 audit findings E1 and E2.

E1 single-orchestrator ownership
--------------------------------
Before the fix there was no ownership at all: any number of Orchestrator
instances could start on the same database, and the only notion of a passive
open was start(recover=False) - which still allowed every mutating call
(cancel, submit, register_worker, tick). The old test
"test_second_operator_without_recovery_leaves_the_owner_alone" proved exactly
that: a second instance started and cancelled a task. These tests fail against
the pre-fix code because OwnershipError did not exist and every one of those
mutations succeeded.

E2 missing dependencies
-----------------------
Before the fix, _check_acyclic silently skipped dependency ids absent from its
graph, so submit(depends_on=["typo"]) was accepted and the task parked forever
at 'blocked_dependency: dependency does not exist'. These tests fail against
the pre-fix code because submit returned a task instead of raising
MissingDependency.
"""
import os
import sqlite3
import sys
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import orch_support  # noqa: E402,F401
from orchestrator import Orchestrator, OwnershipError, models  # noqa: E402
from taskcore import NotFound  # noqa: E402


class OwnershipBase(orch_support.Base):
    def second(self, **kw):
        kw.setdefault("clock", self.clk)
        kw.setdefault("lease_seconds", self.lease_seconds)
        kw.setdefault("workdir", os.path.join(self.dir, "work2"))
        return Orchestrator(self.db, **kw)

    def owner_row(self):
        c = sqlite3.connect(self.db)
        try:
            return c.execute("SELECT * FROM orch_owner WHERE id=1").fetchone()
        finally:
            c.close()

    def event_types(self):
        c = sqlite3.connect(self.db)
        try:
            return [r[0] for r in c.execute("SELECT type FROM orch_events ORDER BY seq")]
        finally:
            c.close()


class TestOwnershipGuard(OwnershipBase):
    """E1: one live owner at a time; everyone else is read-only."""

    def test_second_orchestrator_cannot_start_with_recovery(self):
        o1 = self.make()
        o1.start()
        o2 = self.second()
        try:
            with self.assertRaises(OwnershipError) as cm:
                o2.start()
            self.assertEqual(cm.exception.holder, o1.instance_id)
            self.assertIn(o1.instance_id, str(cm.exception))
            # the refused start left no trace: still exactly one owner, o1
            row = self.owner_row()
            self.assertEqual(row[1], o1.instance_id)
            self.assertTrue(o1.owns())
            self.assertFalse(o2.owns())
        finally:
            o2.close(graceful=False)

    def test_readonly_open_cannot_mutate(self):
        o1 = self.make()
        o1.start()
        r = self.scripted(caps=["x"])
        t = self.submit(requires=["x"])
        o1.tick()
        self.assertEqual(self.status_of(t.task_id), "running")
        o2 = self.second()
        try:
            # recover=False is a diagnostic open, NOT ownership: reads work,
            # every mutation is refused
            o2.start(recover=False)
            self.assertEqual(o2.status()["tasks"]["by_status"], {"running": 1})
            self.assertEqual(o2.explain(t.task_id)["status"], "running")
            with self.assertRaises(OwnershipError):
                o2.cancel(t.task_id, "second operator")
            with self.assertRaises(OwnershipError):
                o2.submit({})
            with self.assertRaises(OwnershipError):
                o2.register_worker("w9", capabilities=["x"])
            with self.assertRaises(OwnershipError):
                o2.unregister_worker("w1", force=True)
            with self.assertRaises(OwnershipError):
                o2.worker_heartbeat("w1")
            with self.assertRaises(OwnershipError):
                o2.tick()
            # nothing changed: the task still runs under o1, its worker is fine
            self.assertEqual(o1.core.get(t.task_id)["status"], "running")
            self.assertEqual(o1.registry.get("w1")["status"], "online")
            self.assertFalse(r.killed)
        finally:
            o2.close(graceful=False)
        # the owner keeps working undisturbed
        o1.tick()
        self.assertEqual(self.status_of(t.task_id), "running")
        self.assertEqual(o1.check_invariants(), [])

    def test_mutations_acquire_ownership_lazily_but_only_when_free(self):
        # no start() at all: the first mutation acquires the lease
        o1 = self.make()
        t = o1.submit({})
        self.assertTrue(o1.owns())
        o2 = self.second()
        try:
            with self.assertRaises(OwnershipError):
                o2.submit({})
            with self.assertRaises(OwnershipError):
                o2.cancel(t.task_id)
        finally:
            o2.close(graceful=False)

    def test_close_releases_ownership_for_immediate_takeover(self):
        o1 = self.make()
        o1.start()
        o1.close()
        self.assertIsNone(self.owner_row())
        o2 = self.second()
        try:
            o2.start()                       # no TTL wait after a clean shutdown
            self.assertTrue(o2.owns())
            t = o2.submit({})
            self.assertEqual(o2.core.get(t.task_id)["status"], "queued")
        finally:
            o2.close(graceful=False)

    def test_expired_lease_allows_takeover_and_fences_out_the_old_owner(self):
        o1 = self.make(ownership_ttl=0.3)
        o1.start()
        self.assertTrue(o1.owns())
        # simulated crash: no close, no heartbeat; wall time runs past the lease
        # (ownership expiry is wall-clock: a fake task clock must not be able to
        # make a live owner look dead, nor a dead owner look alive)
        time.sleep(0.4)
        o2 = self.second()
        try:
            o2.start()                       # takeover after the lease expired
            self.assertTrue(o2.owns())
            self.assertEqual(self.owner_row()[1], o2.instance_id)
            # the fenced-out former owner cannot mutate anything anymore
            with self.assertRaises(OwnershipError):
                o1.submit({})
            with self.assertRaises(OwnershipError):
                o1.tick()
            with self.assertRaises(OwnershipError):
                o1.cancel("t_whatever")
            # and its stale token cannot release the new owner's lease
            o1.close()
            self.assertTrue(o2.owns())
        finally:
            o2.close(graceful=False)
            self.orch = None

    def test_ownership_transitions_are_audited(self):
        o1 = self.make()
        o1.start()
        self.assertIn("ownership_acquired", self.event_types())
        o1.close()
        self.assertIn("ownership_released", self.event_types())
        # a refused takeover attempt writes no audit record and no owner change
        o1b = self.make(workdir=os.path.join(self.dir, "work1b"))
        o1b.start()
        before = self.event_types()
        o2 = self.second()
        try:
            with self.assertRaises(OwnershipError):
                o2.start()
            self.assertEqual(self.event_types(), before)
        finally:
            o2.close(graceful=False)


class TestMissingDependencies(orch_support.Base):
    """E2: depends_on is validated against existing tasks before enqueue."""

    def setUp(self):
        super().setUp()
        # deliberately NOT started: a rejected submission must not even acquire
        # the ownership lease, and valid submissions acquire it lazily
        self.o = self.make()

    def test_nonexistent_dependency_is_rejected_immediately(self):
        with self.assertRaises(models.MissingDependency) as cm:
            self.submit(depends_on=["t_ghost"])
        self.assertEqual(cm.exception.missing, ["t_ghost"])
        self.assertIn("t_ghost", str(cm.exception))
        self.assertIsInstance(cm.exception, models.SpecError)

    def test_multiple_missing_dependencies_are_all_reported(self):
        with self.assertRaises(models.MissingDependency) as cm:
            self.submit(depends_on=["t_c", "t_a", "t_b"])
        self.assertEqual(cm.exception.missing, ["t_a", "t_b", "t_c"])

    def test_only_the_missing_ones_are_reported(self):
        a = self.submit()
        with self.assertRaises(models.MissingDependency) as cm:
            self.submit(depends_on=[a.task_id, "t_missing"])
        self.assertEqual(cm.exception.missing, ["t_missing"])

    def test_valid_dependencies_remain_accepted(self):
        # a dependency on a completed task is accepted
        r = self.scripted(caps=["x"])
        d = self.submit(requires=["x"])
        self.o.tick()
        r.finish(r.started[-1], {"ok": 1})
        self.o.tick()
        self.assertEqual(self.status_of(d.task_id), "completed")
        a = self.submit()
        b = self.submit(depends_on=[a.task_id])
        c = self.submit(depends_on=[a.task_id, b.task_id, d.task_id])
        self.assertTrue(b.created)
        self.assertTrue(c.created)
        self.assertHealthy()

    def test_rejection_is_atomic(self):
        o = self.o
        core_counts = o.core.counts()
        meta_rows = len(o.store.all_tasks())
        events = o.store.event_count()
        assignments = len(o.store.live_assignments())
        with self.assertRaises(models.MissingDependency):
            o.submit({"n": 1}, task_id="t_atomic", idem_key="k_atomic",
                     depends_on=["t_nope"])
        self.assertEqual(o.core.counts(), core_counts, "a task row was created")
        self.assertEqual(len(o.store.all_tasks()), meta_rows,
                         "orchestration metadata was created")
        self.assertEqual(o.store.event_count(), events,
                         "a task-creation audit record was created")
        self.assertEqual(len(o.store.live_assignments()), assignments,
                         "an assignment was created")
        self.assertIsNone(o.store.owner_get(),
                          "even the ownership lease must not be taken by a "
                          "rejected submission")
        with self.assertRaises(NotFound):
            o.core.get("t_atomic")
        self.assertIsNone(o.store.get_task("t_atomic"))
        # a later valid submit with the same id/key is a fresh create, not a replay
        ok = o.submit({"n": 1}, task_id="t_atomic", idem_key="k_atomic")
        self.assertTrue(ok.created)

    def test_self_dependency_is_still_a_cycle(self):
        with self.assertRaises(models.DependencyCycle):
            self.submit(task_id="t_loop", depends_on=["t_loop"])

    def test_multi_node_cycle_detection_remains_intact(self):
        # submit() can no longer build a multi-node cycle (forward references are
        # rejected as missing), so construct one at the store layer, the same way
        # a crash/recovery inconsistency could, and prove the walk still catches it
        o = self.o
        x = models.TaskSpec({}, task_id="t_x", depends_on=("t_y",), created_at=o.clock())
        y = models.TaskSpec({}, task_id="t_y", depends_on=("t_x",), created_at=o.clock())
        o.store.put_task(x)
        o.store.put_task(y)
        with self.assertRaises(models.DependencyCycle):
            o.submit({}, depends_on=["t_x"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
