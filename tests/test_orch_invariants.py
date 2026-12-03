"""Invariant and fault-injection tests.

Each test damages one piece of durable state the way a bug or an interrupted write
could, and asserts that the orchestrator's own integrity check reports it. The
point is that the system can *detect* storage/state inconsistency rather than
silently trusting it.
"""
import json
import os
import sqlite3
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import orch_support  # noqa: E402,F401
from orchestrator import models  # noqa: E402
from orchestrator.verification import CommandVerifier, VerificationEngine  # noqa: E402
from taskcore import backup, restore, verify, TaskCore  # noqa: E402


class InvariantBase(orch_support.Base):
    def setUp(self):
        super().setUp()
        self.o = self.make(max_inflight=4, aging_interval=0)
        self.o.start()
        self.r = self.scripted(caps=["x"])

    def one_completed(self):
        t = self.submit(requires=["x"])
        self.o.tick()
        self.r.finish(self.r.started[-1], {"ok": 1})
        self.o.tick()
        self.assertEqual(self.o.core.get(t.task_id)["status"], "completed")
        return t.task_id

    def assertReports(self, needle):
        bad = self.o.check_invariants()
        self.assertTrue(any(needle in b for b in bad), "expected %r in %r" % (needle, bad))


class TestInvariantDetection(InvariantBase):
    def test_healthy_after_normal_work(self):
        self.one_completed()
        self.assertEqual(self.o.check_invariants(), [])

    def test_metadata_without_task(self):
        self.o.store.put_task(models.TaskSpec({}, task_id="ghost"))
        self.assertReports("without a task row")

    def test_assignment_attempt_mismatch(self):
        t = self.submit(requires=["x"])
        self.o.tick()
        a = self.o.store.last_assignment(t.task_id)
        self.o.store.db.execute("UPDATE orch_assignments SET fence=fence+5 WHERE assignment_id=?",
                                (a["assignment_id"],))
        self.assertReports("attempt/fence does not match")

    def test_completed_without_verification_record(self):
        t = self.submit(requires=["x"])
        self.o.tick()
        a = self.o.store.last_assignment(t.task_id)
        # completed out of band, with no verification row at all
        self.o.core.complete(t.task_id, a["attempt_id"], a["fence"], {"out_of_band": True})
        self.o.store.update_task(t.task_id, verification_status="passed")
        self.assertReports("without a passing verification record")

    def test_external_state_tampering_is_detected(self):
        tid = self.one_completed()
        self.o.core.db.execute("UPDATE tasks SET status='failed' WHERE id=?", (tid,))
        self.assertReports("!= log")

    def test_backoff_on_running_task(self):
        t = self.submit(requires=["x"])
        self.o.tick()
        self.o.store.update_task(t.task_id, backoff_until=self.o.clock() + 10)
        self.assertReports("backoff set on a")

    def test_worker_over_capacity(self):
        t = self.submit(requires=["x"])
        self.o.tick()
        self.o.store.update_worker("w1", max_concurrency=0)
        self.assertReports("max_concurrency")

    def test_audit_gap_is_detected(self):
        t = self.submit(requires=["x"])
        self.o.tick()
        a = self.o.store.last_assignment(t.task_id)
        # an event claiming a transition from a state that never happened
        self.o.store.event("assignment", task_id=t.task_id, assignment_id=a["assignment_id"],
                           detail={"assignment_id": a["assignment_id"], "from": "verifying",
                                   "to": "verified", "reason": "forged"})
        self.assertReports("audit gap")

    def test_illegal_logged_transition_is_detected(self):
        t = self.submit(requires=["x"])
        self.o.tick()
        a = self.o.store.last_assignment(t.task_id)
        self.o.store.event("assignment", task_id=t.task_id, assignment_id=a["assignment_id"],
                           detail={"assignment_id": a["assignment_id"], "from": "active",
                                   "to": "verified", "reason": "forged"})
        self.assertReports("illegal logged transition")

    def test_two_live_assignments_detected(self):
        t = self.submit(requires=["x"])
        self.o.tick()
        a = self.o.store.last_assignment(t.task_id)
        self.o.store.db.execute("DROP INDEX idx_orch_one_live_assignment")
        self.o.store.create_assignment("as_dup", t.task_id, "w9", state="reserved")
        self.assertReports("more than one live assignment")

    def test_core_invariants_still_checked(self):
        tid = self.one_completed()
        self.o.core.db.execute("UPDATE tasks SET fence=fence+3 WHERE id=?", (tid,))
        self.assertReports("fence")


class TestRepairOnRestart(InvariantBase):
    def test_reconcile_repairs_assignment_for_completed_task(self):
        t = self.submit(requires=["x"])
        self.o.tick()
        a = self.o.store.last_assignment(t.task_id)
        # the task was completed out of band (e.g. by an operator or a lost result)
        self.o.core.complete(t.task_id, a["attempt_id"], a["fence"], {"out_of_band": True})
        self.o.store.record_verification(t.task_id, a["assignment_id"], 1, "accept", True,
                                         ["result present"], {}, "digest", 1.0, 2.0)
        self.o.store.update_task(t.task_id, verification_status="passed")
        self.o._reconcile(self.o.clock())
        self.assertEqual(self.o.store.get_assignment(a["assignment_id"])["state"], "verified")
        self.assertEqual(self.o.check_invariants(), [])

    def test_reconcile_abandons_assignment_for_cancelled_task(self):
        t = self.submit(requires=["x"])
        self.o.tick()
        a = self.o.store.last_assignment(t.task_id)
        self.o.core.cancel(t.task_id, "out of band")
        self.o._reconcile(self.o.clock())
        self.assertEqual(self.o.store.get_assignment(a["assignment_id"])["state"], "abandoned")
        self.assertEqual(self.o.check_invariants(), [])


class TestVerifierFaults(InvariantBase):
    def test_command_verifier_timeout_is_a_failure(self):
        self.o.verifier = VerificationEngine()
        self.o.verifier.register(CommandVerifier([sys.executable, "-c", "import time;time.sleep(5)"],
                                                 timeout=0.2))
        self.o.verifier.default = "command"
        t = self.submit(requires=["x"], max_attempts=1)
        self.o.tick()
        self.r.finish(self.r.started[-1], {"ok": 1})
        self.o.tick()
        self.assertEqual(self.o.core.get(t.task_id)["status"], "failed")
        v = self.o.store.verifications_for(t.task_id)[-1]
        self.assertEqual(v["passed"], 0)
        self.assertIn("timed out", json.loads(v["reasons"])[0])

    def test_verification_evidence_is_stored(self):
        self.o.verifier = VerificationEngine()
        self.o.verifier.register(CommandVerifier([sys.executable, "-c", "print('checked'); raise SystemExit(0)"]))
        self.o.verifier.default = "command"
        t = self.submit(requires=["x"])
        self.o.tick()
        self.r.finish(self.r.started[-1], {"ok": 1})
        self.o.tick()
        v = self.o.store.verifications_for(t.task_id)[-1]
        ev = json.loads(v["evidence"])
        self.assertEqual(ev["exit_code"], 0)
        self.assertIn("checked", ev["stdout"])
        self.assertTrue(v["result_digest"])


class TestBackupOfCombinedState(InvariantBase):
    def setUp(self):
        super().setUp()
        # the backup preserves the ownership lease as of backup time; a short
        # TTL keeps the post-restore takeover wait tiny (expiry is wall time)
        self.o.ownership_ttl = 1.0

    def test_backup_verify_restore_keeps_both_layers(self):
        self.one_completed()
        bk = os.path.join(self.dir, "backup.db")
        backup(self.db, bk)
        self.assertEqual(verify(bk), [])
        t2 = self.submit(requires=["x"])
        self.o.tick()
        self.r.finish(self.r.started[-1], {"ok": 2})
        self.o.tick()
        self.o.close()
        restore(bk, self.db)
        # the restore rolls the database back to backup time, reviving the
        # ownership lease from before the clean close; a restored database must
        # not be taken over until that lease has actually expired
        o2 = self.make(max_inflight=4, aging_interval=0)
        from orchestrator import OwnershipError
        with self.assertRaises(OwnershipError):
            o2.start()
        import time as _time
        _time.sleep(1.1)
        o2.start()
        self.assertEqual(o2.core.counts(), {"completed": 1})
        self.assertEqual(o2.check_invariants(), [])
        restored_id = o2.store.all_tasks()[0]["task_id"]
        self.assertEqual(len(o2.store.verifications_for(restored_id)), 1)
        self.assertEqual(o2.store.get_task(restored_id)["verification_status"], "passed")


class TestHardening(InvariantBase):
    """Fault injection for the orchestrator's own failure paths."""

    def test_task_deadline_also_bounds_a_running_attempt(self):
        r = self.scripted(caps=["x"])
        t = self.submit(requires=["x"], deadline=self.clk() + 5, max_attempts=2)
        self.o.tick()
        self.clk.adv(6)
        self.o.tick()
        self.assertIn(r.started[-1], r.killed)
        self.assertEqual(self.o.core.get(t.task_id)["attempts"], 1)
        self.assertEqual(self.o.store.get_task(t.task_id)["last_failure_kind"],
                         "deadline_exceeded")
        self.assertEqual(self.status_of(t.task_id), "failed")   # permanent: no retry
        self.assertHealthy()

    def test_unexpected_orchestrator_error_is_isolated_to_one_task(self):
        r = self.scripted(caps=["x"], conc=2)
        bad = self.submit(requires=["x"], max_attempts=2)
        good = self.submit(requires=["x"])
        self.o.tick()
        original = self.o._verify_and_complete

        def explode(a, ctx, out, now, report, digest):
            if a["task_id"] == bad.task_id:
                raise RuntimeError("injected orchestrator bug")
            return original(a, ctx, out, now, report, digest)

        self.o._verify_and_complete = explode
        for ctx in r.started:
            r.finish(ctx, {"ok": 1})
        self.o.tick()
        self.o._verify_and_complete = original
        self.assertGreaterEqual(self.o.errors, 1)
        self.assertTrue(any(e["type"] == "internal_error"
                            for e in self.o.store.events(task_id=bad.task_id)))
        self.assertEqual(self.status_of(good.task_id), "completed")
        self.assertEqual(self.status_of(bad.task_id), "queued")
        self.clk.adv(5)
        self.o.tick()
        self.assertEqual(len([c for c in r.started if c.task_id == bad.task_id]), 2)
        self.assertEqual(self.o.check_invariants(), [])

    def test_verification_metadata_repaired_from_append_only_records(self):
        tid = self.one_completed()
        self.o.store.db.execute("UPDATE orch_tasks SET verification_status='none' WHERE task_id=?",
                                (tid,))
        self.assertTrue(self.o.check_invariants())          # the gap is visible
        self.o._repair_verification_metadata()
        self.assertEqual(self.o.store.get_task(tid)["verification_status"], "passed")
        self.assertEqual(self.o.check_invariants(), [])
        self.assertTrue(any(e["type"] == "metadata_repaired"
                            for e in self.o.store.events(task_id=tid)))

    def test_task_enqueued_outside_the_orchestrator_is_picked_up(self):
        core = TaskCore(self.db, clock=self.o.clock, lease_seconds=self.lease_seconds)
        try:
            tid, _ = core.enqueue({"external": True})
        finally:
            core.close()
        self.o.tick()
        self.assertEqual([c.task_id for c in self.r.started], [tid])
        self.r.finish(self.r.started[-1], {"ok": 1})
        self.o.tick()
        self.assertEqual(self.o.core.get(tid)["status"], "completed")
        self.assertEqual(self.o.check_invariants(), [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
