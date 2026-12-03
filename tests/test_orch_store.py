"""Unit tests for the durable orchestration store (schema, atomicity, audit)."""
import os
import sqlite3
import sys
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import orch_support  # noqa: E402,F401
from orchestrator import models  # noqa: E402
from orchestrator.store import (OrchestrationStore, StoreError, DuplicateActiveAssignment)  # noqa: E402
from taskcore import TaskCore  # noqa: E402


class StoreBase(unittest.TestCase):
    def setUp(self):
        import tempfile
        self.dir = tempfile.mkdtemp(prefix="orch-store-")
        self.path = os.path.join(self.dir, "state.db")
        self.clk = orch_support.Clock()
        self.store = OrchestrationStore(self.path, self.clk)

    def tearDown(self):
        self.store.close()
        import shutil
        shutil.rmtree(self.dir, ignore_errors=True)

    def spec(self, task_id="t1", **kw):
        return models.TaskSpec({"x": 1}, task_id=task_id, created_at=self.clk(), **kw)


class TestSchema(StoreBase):
    def test_tables_and_triggers_exist(self):
        names = {r[0] for r in self.store.db.execute(
            "SELECT name FROM sqlite_master WHERE type IN ('table','trigger','index')")}
        for t in ("orch_tasks", "orch_workers", "orch_assignments", "orch_verifications",
                  "orch_events", "orch_meta"):
            self.assertIn(t, names)
        self.assertIn("orch_events_no_update", names)
        self.assertIn("orch_events_no_delete", names)

    def test_coexists_with_taskcore(self):
        core = TaskCore(self.path, clock=self.clk)
        try:
            tid, _ = core.enqueue({"a": 1})
            self.store.put_task(self.spec(tid))
            self.assertEqual(core.check_invariants(), [])
            self.assertEqual(self.store.get_task(tid)["task_id"], tid)
            # TaskCore's own tables are untouched by the orchestration schema
            self.assertEqual(core.counts(), {"queued": 1})
        finally:
            core.close()

    def test_reopening_is_idempotent(self):
        self.store.put_task(self.spec())
        s2 = OrchestrationStore(self.path, self.clk)
        try:
            self.assertIsNotNone(s2.get_task("t1"))
            self.assertEqual(s2.event_count(), 0)
        finally:
            s2.close()


class TestTaskMeta(StoreBase):
    def test_put_get_update(self):
        self.store.put_task(self.spec(priority=5, requires=["a"], depends_on=["d"]))
        row = self.store.get_task("t1")
        self.assertEqual(row["priority"], 5)
        self.assertEqual(row["requires"], '["a"]')
        self.store.update_task("t1", backoff_until=12.5, last_failure_kind="timeout")
        row = self.store.get_task("t1")
        self.assertEqual(row["backoff_until"], 12.5)
        self.assertEqual(row["last_failure_kind"], "timeout")

    def test_put_is_insert_or_ignore(self):
        self.store.put_task(self.spec(priority=5))
        self.store.put_task(self.spec(priority=9))
        self.assertEqual(self.store.get_task("t1")["priority"], 5)

    def test_unknown_field_rejected(self):
        self.store.put_task(self.spec())
        with self.assertRaises(StoreError):
            self.store.update_task("t1", not_a_column=1)

    def test_ban_worker_is_idempotent(self):
        self.store.put_task(self.spec())
        self.store.ban_worker("t1", "w1")
        self.store.ban_worker("t1", "w1")
        self.assertEqual(self.store.get_task("t1")["banned_workers"], '["w1"]')


class TestWorkers(StoreBase):
    def test_put_list_update(self):
        self.store.put_worker(models.WorkerSpec("w1", capabilities=["a"], max_concurrency=2,
                                                instance_id="i1"))
        self.store.put_worker(models.WorkerSpec("w2", capabilities=["b"], instance_id="i1"))
        self.assertEqual([w["worker_id"] for w in self.store.list_workers()], ["w1", "w2"])
        self.store.update_worker("w1", status="draining")
        self.assertEqual(self.store.get_worker("w1")["status"], "draining")
        with self.assertRaises(StoreError):
            self.store.update_worker("w1", nope=1)

    def test_mark_other_instance_workers_offline(self):
        self.store.put_worker(models.WorkerSpec("old", instance_id="i-old"))
        self.store.put_worker(models.WorkerSpec("new", instance_id="i-new"))
        moved = self.store.mark_instance_workers_offline("i-new")
        self.assertEqual(moved, ["old"])
        self.assertEqual(self.store.get_worker("old")["status"], "offline")
        self.assertEqual(self.store.get_worker("new")["status"], "online")

    def test_removed_workers_hidden_by_default(self):
        self.store.put_worker(models.WorkerSpec("w1"))
        self.store.update_worker("w1", status="removed")
        self.assertEqual(self.store.list_workers(), [])
        self.assertEqual(len(self.store.list_workers(include_removed=True)), 1)


class TestAssignments(StoreBase):
    def test_create_and_update(self):
        a = self.store.create_assignment("as1", "t1", "w1", now=100.0)
        self.assertEqual(a["state"], "reserved")
        self.store.update_assignment("as1", state="active", attempt=1, fence=1)
        self.assertEqual(self.store.get_assignment("as1")["fence"], 1)
        with self.assertRaises(StoreError):
            self.store.update_assignment("as1", bogus=1)

    def test_only_one_live_assignment_per_task(self):
        self.store.create_assignment("as1", "t1", "w1")
        with self.assertRaises(DuplicateActiveAssignment):
            self.store.create_assignment("as2", "t1", "w2")
        # a terminal assignment does not block a new one
        self.store.update_assignment("as1", state="failed")
        self.store.create_assignment("as3", "t1", "w2")

    def test_live_loads_and_queries(self):
        for i in range(3):
            self.store.create_assignment("as%d" % i, "t%d" % i, "w1")
        self.store.create_assignment("as9", "t9", "w2")
        self.store.update_assignment("as9", state="verified")
        self.assertEqual(self.store.live_loads(), {"w1": 3})
        self.assertEqual(len(self.store.live_assignments()), 3)
        self.assertEqual([a["assignment_id"] for a in self.store.assignments_for_worker("w1")],
                         ["as0", "as1", "as2"])

    def test_transition_legal_and_audited(self):
        self.store.create_assignment("as1", "t1", "w1", now=100.0)
        self.store.assignment_transition("as1", "active", "claimed", attempt=1, fence=1)
        a = self.store.assignment_transition("as1", "failed", "boom", failure_kind="timeout")
        self.assertEqual(a["state"], "failed")
        self.assertIsNotNone(a["finished_at"])
        ev = self.store.events(type_="assignment")
        self.assertEqual([e["detail"] and __import__("json").loads(e["detail"])["to"] for e in ev],
                         ["reserved", "active", "failed"])
        # terminal states cannot move again
        with self.assertRaises(StoreError):
            self.store.assignment_transition("as1", "active", "again")

    def test_transition_illegal_refused(self):
        self.store.create_assignment("as1", "t1", "w1")
        with self.assertRaises(StoreError):
            self.store.assignment_transition("as1", "verified", "skip ahead")
        self.assertEqual(self.store.get_assignment("as1")["state"], "reserved")

    def test_transition_unknown_assignment(self):
        with self.assertRaises(StoreError):
            self.store.assignment_transition("nope", "active")


class TestVerificationAndAudit(StoreBase):
    def test_verification_recorded_and_append_only(self):
        vid = self.store.record_verification("t1", "as1", 1, "schema", True, ["ok"], {"a": 1},
                                             "digest", 10.0, 11.0)
        self.assertGreater(vid, 0)
        rows = self.store.verifications_for("t1")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["passed"], 1)
        with self.assertRaises(sqlite3.DatabaseError):
            self.store.db.execute("UPDATE orch_verifications SET passed=0")
        with self.assertRaises(sqlite3.DatabaseError):
            self.store.db.execute("DELETE FROM orch_verifications")

    def test_events_append_only_and_ordered(self):
        for i in range(5):
            self.store.event("e%d" % i, task_id="t1", detail={"i": i})
        ev = self.store.events(task_id="t1")
        self.assertEqual([e["type"] for e in ev], ["e%d" % i for i in range(5)])
        self.assertEqual(len(self.store.events(task_id="t1", since_seq=ev[2]["seq"])), 2)
        with self.assertRaises(sqlite3.DatabaseError):
            self.store.db.execute("UPDATE orch_events SET type='x'")
        with self.assertRaises(sqlite3.DatabaseError):
            self.store.db.execute("DELETE FROM orch_events")

    def test_meta(self):
        self.assertIsNone(self.store.meta_get("k"))
        self.store.meta_set("k", 1)
        self.store.meta_set("k", 2)
        self.assertEqual(self.store.meta_get("k"), "2")


class TestConcurrency(StoreBase):
    def test_many_threads_append_events(self):
        errs = []

        def go(n):
            try:
                for i in range(20):
                    self.store.event("t", task_id="t%d" % n, detail={"i": i})
            except Exception as e:  # pragma: no cover - failure path
                errs.append(e)

        ths = [threading.Thread(target=go, args=(n,)) for n in range(8)]
        [t.start() for t in ths]
        [t.join() for t in ths]
        self.assertEqual(errs, [])
        self.assertEqual(self.store.event_count(), 160)

    def test_two_stores_same_file(self):
        other = OrchestrationStore(self.path, self.clk)
        try:
            self.store.put_task(self.spec("t1"))
            other.update_task("t1", priority=7)
            self.assertEqual(self.store.get_task("t1")["priority"], 7)
        finally:
            other.close()

    def test_nested_transaction_refused(self):
        with self.store.tx():
            with self.assertRaises(StoreError):
                with self.store.tx():
                    pass

    def test_close_is_idempotent_and_blocks_use(self):
        self.store.close()
        self.store.close()
        with self.assertRaises(StoreError):
            self.store.event("x")


if __name__ == "__main__":
    unittest.main(verbosity=2)
