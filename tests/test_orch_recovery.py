"""Restart and recovery tests: lease expiry, adoption, interrupted bookkeeping, audit."""
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import orch_support  # noqa: E402,F401
from orchestrator import Orchestrator, models  # noqa: E402
from orchestrator.workers import ScriptedRunner  # noqa: E402
from taskcore import TaskCore  # noqa: E402


class RecoveryBase(orch_support.Base):
    def setUp(self):
        super().setUp()
        self.o1 = None

    def tearDown(self):
        if self.o1 is not None:
            try:
                self.o1.close(graceful=False)
            except Exception:
                pass
        super().tearDown()

    def boot(self, **kw):
        kw.setdefault("max_inflight", 4)
        kw.setdefault("aging_interval", 0)
        o = self.make(**kw)
        o.start()
        return o

    def crash(self, o):
        """Simulate a process death: memory gone, database left as it was."""
        o.close(graceful=False)

    def restart(self, **kw):
        kw.setdefault("max_inflight", 4)
        kw.setdefault("aging_interval", 0)
        kw.setdefault("workdir", os.path.join(self.dir, "work-%d" % len(os.listdir(self.dir))))
        o = Orchestrator(self.db, clock=self.clk, lease_seconds=self.lease_seconds, **kw)
        self.orch = o
        o.start()
        return o


class TestRestart(RecoveryBase):
    def test_crash_while_running_is_adopted_then_requeued(self):
        o1 = self.boot()
        self.o1 = o1
        r1 = ScriptedRunner()
        o1.register_worker("w1", capabilities=["x"], runner=r1)
        t = o1.submit({"n": 1}, requires=["x"])
        o1.tick()
        self.assertEqual(o1.core.get(t.task_id)["status"], "running")
        self.crash(o1)

        o2 = self.restart()
        # the running attempt is adopted, not completed and not lost
        live = o2.store.live_assignments()
        self.assertEqual(len(live), 1)
        self.assertEqual(live[0]["adopted"], 1)
        self.assertEqual(o2.core.get(t.task_id)["status"], "running")
        self.assertEqual(o2.check_invariants(), [])

        r2 = ScriptedRunner()
        o2.register_worker("w2", capabilities=["x"], runner=r2)
        o2.tick()
        self.assertEqual(r2.started, [])            # lease still valid: no double execution

        self.clk.adv(self.lease_seconds + 1)
        o2.tick()
        self.assertEqual(o2.core.get(t.task_id)["status"], "queued")
        self.assertEqual(o2.store.get_task(t.task_id)["last_failure_kind"], "lease_expired")
        self.assertEqual(o2.store.get_assignment(live[0]["assignment_id"])["state"], "abandoned")
        types = [e["type"] for e in o2.store.events(task_id=t.task_id)]
        self.assertIn("lease_expired", types)

        self.clk.adv(5)
        o2.tick()
        self.assertEqual(len(r2.started), 1)
        r2.finish(r2.started[-1], {"ok": 1})
        o2.tick()
        self.assertEqual(o2.core.get(t.task_id)["status"], "completed")
        self.assertEqual(o2.core.get(t.task_id)["attempts"], 2)
        self.assertEqual(o2.check_invariants(), [])

    def test_workers_from_previous_process_are_offline(self):
        o1 = self.boot()
        self.o1 = o1
        o1.register_worker("w1", capabilities=["x"], runner=ScriptedRunner())
        self.crash(o1)
        o2 = self.restart()
        self.assertEqual(o2.registry.get("w1")["status"], "offline")
        self.assertIsNone(o2.registry.runner("w1"))
        self.assertTrue(any(e["type"] == "worker_offline_on_restart"
                            for e in o2.store.events()))

    def test_reservation_from_a_previous_run_is_lost_race(self):
        o1 = self.boot()
        self.o1 = o1
        t = o1.submit({})
        # simulate a crash between reservation and claim
        o1.store.create_assignment("as_orphan", t.task_id, "w1")
        self.crash(o1)
        o2 = self.restart()
        self.assertEqual(o2.store.get_assignment("as_orphan")["state"], "lost_race")
        r = ScriptedRunner()
        o2.register_worker("w2", capabilities=[], runner=r)
        o2.tick()
        self.assertEqual(len(r.started), 1)
        r.finish(r.started[-1], {"ok": 1})
        o2.tick()
        self.assertEqual(o2.core.get(t.task_id)["status"], "completed")
        self.assertEqual(o2.check_invariants(), [])

    def test_task_without_orchestration_metadata_is_adopted(self):
        o1 = self.boot()
        self.o1 = o1
        core = TaskCore(self.db, clock=self.clk, lease_seconds=self.lease_seconds)
        try:
            tid, _ = core.enqueue({"direct": True})
        finally:
            core.close()
        self.assertIsNone(o1.store.get_task(tid))
        self.crash(o1)
        o2 = self.restart()
        self.assertIsNotNone(o2.store.get_task(tid))
        r = ScriptedRunner()
        o2.register_worker("w2", capabilities=[], runner=r)
        o2.tick()
        self.assertEqual([c.task_id for c in r.started], [tid])
        r.finish(r.started[-1], {"ok": 1})
        o2.tick()
        self.assertEqual(o2.core.get(tid)["status"], "completed")

    def test_running_task_without_assignment_is_not_lost(self):
        o1 = self.boot()
        self.o1 = o1
        r1 = ScriptedRunner()
        o1.register_worker("w1", capabilities=[], runner=r1)
        t = o1.submit({})
        o1.tick()
        # lose the bookkeeping row entirely (worst case crash window)
        o1.store.db.execute("DELETE FROM orch_assignments WHERE task_id=?", (t.task_id,))
        self.crash(o1)
        o2 = self.restart()
        self.assertEqual(o2.core.get(t.task_id)["status"], "running")
        self.clk.adv(self.lease_seconds + 1)
        o2.tick()
        self.assertEqual(o2.core.get(t.task_id)["status"], "queued")
        r2 = ScriptedRunner()
        o2.register_worker("w2", capabilities=[], runner=r2)
        self.clk.adv(5)
        o2.tick()
        self.assertEqual(len(r2.started), 1)
        r2.finish(r2.started[-1], {"ok": 1})
        o2.tick()
        self.assertEqual(o2.core.get(t.task_id)["status"], "completed")
        self.assertEqual(o2.check_invariants(), [])

    def test_crash_during_verification_reexecutes(self):
        o1 = self.boot()
        self.o1 = o1
        r1 = ScriptedRunner()
        o1.register_worker("w1", capabilities=[], runner=r1)
        t = o1.submit({})
        o1.tick()
        a = o1.store.last_assignment(t.task_id)
        o1.store.assignment_transition(a["assignment_id"], "execution_done", "simulated")
        o1.store.assignment_transition(a["assignment_id"], "verifying", "simulated")
        self.crash(o1)
        o2 = self.restart()
        self.assertEqual(o2.core.get(t.task_id)["status"], "running")
        self.clk.adv(self.lease_seconds + 1)
        o2.tick()
        r2 = ScriptedRunner()
        o2.register_worker("w2", capabilities=[], runner=r2)
        self.clk.adv(5)
        o2.tick()
        self.assertEqual(len(r2.started), 1)
        r2.finish(r2.started[-1], {"ok": 1})
        o2.tick()
        self.assertEqual(o2.core.get(t.task_id)["status"], "completed")
        self.assertEqual(o2.core.get(t.task_id)["attempts"], 2)
        self.assertEqual(o2.check_invariants(), [])

    def test_clean_shutdown_requeues_immediately(self):
        o1 = self.boot()
        self.o1 = o1
        r1 = ScriptedRunner()
        o1.register_worker("w1", capabilities=[], runner=r1)
        t = o1.submit({})
        o1.tick()
        o1.close()                      # graceful
        self.o1 = None
        o2 = self.restart()
        self.assertEqual(o2.core.get(t.task_id)["status"], "queued")
        r2 = ScriptedRunner()
        o2.register_worker("w2", capabilities=[], runner=r2)
        o2.tick()                       # no lease wait, no extra backoff
        self.assertEqual(len(r2.started), 1)
        r2.finish(r2.started[-1], {"ok": 1})
        o2.tick()
        self.assertEqual(o2.core.get(t.task_id)["status"], "completed")
        self.assertEqual(o2.check_invariants(), [])


class TestAuditAcrossRestart(RecoveryBase):
    def test_history_survives_and_explains_the_restart(self):
        o1 = self.boot()
        self.o1 = o1
        r1 = ScriptedRunner()
        o1.register_worker("w1", capabilities=[], runner=r1)
        t = o1.submit({})
        o1.tick()
        self.crash(o1)
        o2 = self.restart()
        o2.register_worker("w2", capabilities=[], runner=ScriptedRunner())
        self.clk.adv(self.lease_seconds + 1)
        o2.tick()
        hist = o2.history(t.task_id)
        types = [h["type"] for h in hist]
        for expected in ("enqueued", "claimed", "dispatched", "assignment_adopted",
                         "lease_expired", "retry_scheduled"):
            self.assertIn(expected, types)
        # both orchestrator instances are represented in the audit trail
        instances = {json.loads(e["detail"]).get("instance_id")
                     for e in o2.store.events(type_="orchestrator_started")}
        self.assertEqual(len([i for i in instances if i]), 2)

    def test_no_task_is_lost_or_double_completed_across_restarts(self):
        o1 = self.boot(max_inflight=2)
        self.o1 = o1
        r1 = ScriptedRunner()
        o1.register_worker("w1", capabilities=["x"], max_concurrency=2, runner=r1)
        tasks = [o1.submit({"i": i}, requires=["x"]).task_id for i in range(8)]
        o1.tick()
        self.assertEqual(len(o1.store.live_assignments()), 2)
        self.crash(o1)
        o2 = self.restart(max_inflight=2)
        r2 = ScriptedRunner()
        o2.register_worker("w2", capabilities=["x"], max_concurrency=2, runner=r2)
        done = []
        for _ in range(40):
            self.clk.adv(self.lease_seconds + 1)
            o2.tick()
            for ctx in r2.started:
                if ctx.outcome is None:
                    r2.finish(ctx, {"i": ctx.payload["i"]})
                    done.append(ctx.task_id)
            o2.tick()
            if not o2.pending():
                break
        self.assertEqual(sorted(set(done)), sorted(tasks))
        self.assertEqual(o2.core.counts(), {"completed": 8})
        for tid in tasks:
            ev = [e for e in o2.core.events(tid) if e["type"] == "completed"]
            self.assertEqual(len(ev), 1)
        self.assertEqual(o2.check_invariants(), [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
