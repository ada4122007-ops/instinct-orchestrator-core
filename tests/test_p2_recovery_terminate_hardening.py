"""Regression tests for the two remaining findings of the independent P2 review.

1. Ownership protection during recovery.
   tick() ran the deferred recovery of an instance opened with
   start(recover=False) BEFORE entering _OwnershipKeeper, so a long recovery
   could outlive the ownership lease and let a second orchestrator take over
   while this one was still recovering. Recovery now runs inside the keeper,
   and a recovery that loses ownership mid-flight is not marked done.

2. DuplicateActiveAssignment in _terminate_queued().
   The old order claimed the task in TaskCore and only then tried to write the
   assignment; on DuplicateActiveAssignment it swallowed the error and went on
   to fail the task, which left a live assignment attached to a terminal task
   and opened a second attempt over an existing one. The reservation is now
   written first, so a task that already has a live assignment is left alone.
"""
import os
import sqlite3
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import orch_support  # noqa: E402,F401
from orchestrator import Orchestrator, OwnershipError  # noqa: E402
from orchestrator import models  # noqa: E402


class Base(orch_support.Base):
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

    def drop_owner_row(self):
        c = sqlite3.connect(self.db)
        try:
            c.execute("DELETE FROM orch_owner WHERE id=1")
            c.commit()
        finally:
            c.close()

    def attempts(self, task_id):
        return self.orch.core.get(task_id)["attempts"]

    def deadline_task(self, slack=-5.0):
        """A queued task whose deadline is already past (fake clock)."""
        t = self.orch.submit({}, deadline=self.clk() + slack)
        return t.task_id


class TestRecoveryUnderOwnershipKeeper(Base):
    """Finding 1: deferred recovery runs under the keeper and stays fenced."""

    def test_deferred_recovery_is_renewed_while_it_runs(self):
        o1 = self.make(ownership_ttl=0.8)
        o1.start(recover=False)              # read-only open: no ownership yet
        self.assertIsNone(self.owner_row())

        entered = threading.Event()
        real_recover = o1._recover

        def slow_recover():
            entered.set()
            time.sleep(1.5)                  # far longer than the 0.8s TTL
            real_recover()

        o1._recover = slow_recover
        errors = []

        def run():
            try:
                o1.tick()
            except BaseException as e:       # noqa: BLE001 - reported below
                errors.append(e)

        th = threading.Thread(target=run)
        th.start()
        try:
            self.assertTrue(entered.wait(timeout=5.0), "recovery never started")
            row = self.owner_row()
            self.assertEqual(row[1], o1.instance_id)
            hb_before = row[4]
            time.sleep(1.2)                  # > ownership_ttl since the tick began
            row = self.owner_row()
            self.assertEqual(row[1], o1.instance_id,
                             "ownership was lost during recovery")
            self.assertGreater(row[4], hb_before,
                               "ownership lease was not renewed during recovery")
            o2 = self.second()
            try:
                with self.assertRaises(OwnershipError):
                    o2.start()               # a takeover mid-recovery is refused
            finally:
                o2.close(graceful=False)
        finally:
            th.join(timeout=20.0)
        self.assertFalse(th.is_alive(), "tick did not finish")
        self.assertEqual(errors, [])
        self.assertTrue(o1._recovered, "recovery was not recorded as done")
        self.assertTrue(o1.owns())
        self.assertEqual(o1.check_invariants(), [])

    def test_recovery_lost_mid_flight_is_not_marked_done(self):
        o1 = self.make(ownership_ttl=0.8)
        # a task row that only exists in TaskCore: recovery would adopt it
        tid, _ = o1.core.enqueue({"n": 1})
        o1.start(recover=False)
        self.assertEqual(self.orch.store.task_ids(), [])

        real_recover = o1._recover

        def lose_then_recover():
            self.drop_owner_row()            # lease expired and was taken over
            real_recover()                   # its writes must be refused

        o1._recover = lose_then_recover
        with self.assertRaises(OwnershipError):
            o1.tick()
        # the fenced-out recovery wrote nothing and is not treated as complete
        self.assertEqual(o1.store.task_ids(), [], "adoption landed without ownership")
        self.assertFalse(o1._recovered, "a refused recovery was marked done")
        self.assertEqual(self.status_of(tid), "queued")
        self.assertEqual(o1.store.all_assignments(), [])


class TestTerminateQueuedDuplicateAssignment(Base):
    """Finding 2: a live assignment stops the queued-termination path cold."""

    def setUp(self):
        super().setUp()
        self.make().start()

    def leftover_reservation(self, task_id):
        aid = "as_leftover_reservation"
        self.orch.store.create_assignment(aid, task_id, "w_leftover",
                                          now=self.clk(), state=models.RESERVED)
        return aid

    def test_no_claim_when_a_live_assignment_exists(self):
        tid = self.deadline_task()
        self.leftover_reservation(tid)
        self.clk.adv(10.0)                   # deadline is now in the past
        self.orch.tick()
        # TaskCore was not touched: no second attempt, no claim, no terminal fail
        row = self.orch.core.get(tid)
        self.assertEqual(row["status"], "queued")
        self.assertEqual(row["attempts"], 0)
        self.assertIsNone(row["attempt_id"])
        self.assertEqual([e["type"] for e in self.events(tid, type_="failed_terminal")], [])
        blocked = self.events(tid, type_="terminate_blocked")
        self.assertEqual(len(blocked), 1, "the blocked termination was not audited")
        self.assertIn("deadline_exceeded", blocked[0]["detail"])

    def test_no_extra_assignment_and_state_stays_consistent(self):
        tid = self.deadline_task()
        aid = self.leftover_reservation(tid)
        self.clk.adv(10.0)
        self.orch.tick()
        live = self.orch.store.live_assignments()
        self.assertEqual([a["assignment_id"] for a in live], [aid],
                         "a second live assignment was created")
        self.assertEqual([a["assignment_id"] for a in self.orch.store.assignments_for(tid)],
                         [aid])
        self.assertEqual(self.orch.store.get_assignment(aid)["state"], models.RESERVED)
        # no live assignment may ever point at a terminal task
        for a in self.orch.store.live_assignments():
            self.assertNotIn(self.status_of(a["task_id"]),
                             ("failed", "cancelled", "completed"),
                             "live assignment %s attached to a terminal task"
                             % a["assignment_id"])
        self.assertEqual(self.orch.check_invariants(), [])

    def test_leftover_reservation_clears_and_the_deadline_still_terminates(self):
        tid = self.deadline_task()
        self.leftover_reservation(tid)
        self.clk.adv(10.0)
        self.orch.tick()
        self.assertEqual(self.status_of(tid), "queued")   # left alone, not stalled forever
        # a restart reconciles the leftover reservation, then the deadline lands
        self.orch.close()
        o2 = self.make()
        o2.start()
        o2.tick()
        self.assertEqual(self.status_of(tid), "failed")
        assignments = o2.store.assignments_for(tid)
        self.assertTrue(assignments)
        self.assertTrue(all(a["state"] in models.ASSIGNMENT_TERMINAL for a in assignments))
        self.assertEqual(o2.check_invariants(), [])

    def test_deadline_termination_without_a_live_assignment_is_unchanged(self):
        tid = self.deadline_task()
        self.clk.adv(10.0)
        report = self.orch.tick()
        self.assertEqual(report.failed, 1)
        self.assertEqual(self.status_of(tid), "failed")
        self.assertEqual(self.attempts(tid), 1)
        assignments = self.orch.store.assignments_for(tid)
        self.assertEqual(len(assignments), 1)
        self.assertEqual(assignments[0]["state"], models.FAILED)
        self.assertEqual(assignments[0]["failure_kind"], "deadline_exceeded")
        self.assertEqual(self.orch.store.live_assignments(), [])
        self.assertEqual([e["type"] for e in self.events(tid, type_="failed_terminal")],
                         ["failed_terminal"])
        self.assertEqual(self.orch.check_invariants(), [])

    def test_reservation_that_cannot_claim_leaves_nothing_live(self):
        tid = self.deadline_task()
        spec = self.orch._spec_for(tid)
        original = self.orch.core.claim
        self.orch.core.claim = lambda worker, task_id=None: None
        try:
            done = self.orch._terminate_queued(spec, "deadline_exceeded", "test", self.clk())
        finally:
            self.orch.core.claim = original
        self.assertFalse(done)
        self.assertEqual(self.status_of(tid), "queued")
        self.assertEqual(self.attempts(tid), 0)
        self.assertEqual(self.orch.store.live_assignments(), [])
        assignments = self.orch.store.assignments_for(tid)
        self.assertEqual([a["state"] for a in assignments], [models.LOST_RACE])
        self.assertEqual(self.orch.check_invariants(), [])


if __name__ == "__main__":
    unittest.main()
