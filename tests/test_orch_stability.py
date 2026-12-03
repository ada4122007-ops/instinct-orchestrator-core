"""Concurrency and stability tests: many tasks, many workers, churn and restarts.

Real threads, real clock. Each test checks final database state, not just return
values: counts, per-task completion events, and the full invariant suite.
"""
import json
import os
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import orch_support  # noqa: E402,F401
from orchestrator import Orchestrator  # noqa: E402
from orchestrator.policy import RetryPolicy  # noqa: E402
from orchestrator.workers import ThreadRunner  # noqa: E402


def make_fn(delay=0.004, fail_every=0, wrong_every=0):
    """Deterministic worker function keyed on the task payload."""
    def fn(task):
        time.sleep(delay)
        i = task.payload["i"]
        task.progress("step %d" % i)
        if fail_every and i % fail_every == 0:
            raise RuntimeError("deterministic failure for %d" % i)
        if wrong_every and i % wrong_every == 0:
            return {"i": i + 1}
        return {"i": i}
    return fn


class StabilityBase(unittest.TestCase):
    def setUp(self):
        import tempfile
        self.dir = tempfile.mkdtemp(prefix="orch-stab-")
        self.db = os.path.join(self.dir, "state.db")
        self.instances = []

    def tearDown(self):
        for o in self.instances:
            try:
                o.close(graceful=False)
            except Exception:
                pass
        import shutil
        shutil.rmtree(self.dir, ignore_errors=True)

    def orch(self, **kw):
        kw.setdefault("clock", time.time)
        kw.setdefault("lease_seconds", 10.0)
        kw.setdefault("max_inflight", 8)
        kw.setdefault("aging_interval", 0)
        kw.setdefault("workdir", os.path.join(self.dir, "w%d" % len(self.instances)))
        kw.setdefault("retry_policy", RetryPolicy(base=0.01, factor=1.0, max_delay=0.05))
        o = Orchestrator(self.db, **kw)
        self.instances.append(o)
        o.start()
        return o

    def add_workers(self, o, n=4, caps=("x",), conc=1, fn=None):
        fn = fn or make_fn()
        for i in range(n):
            wid = "w%d" % i
            row = o.registry.get(wid)
            if row is None or row["status"] != "online":
                o.register_worker(wid, capabilities=caps, max_concurrency=conc,
                                  runner=ThreadRunner(fn))


class TestLoad(StabilityBase):
    def test_forty_tasks_four_workers_no_loss_no_duplicates(self):
        o = self.orch()
        self.add_workers(o, 4, conc=2)
        ids = [o.submit({"i": i}, requires=["x"]).task_id for i in range(40)]
        self.assertTrue(o.run_until_idle(timeout=60))
        self.assertEqual(o.core.counts(), {"completed": 40})
        for tid in ids:
            ev = [e for e in o.core.events(tid) if e["type"] == "completed"]
            self.assertEqual(len(ev), 1)
            self.assertEqual(json.loads(o.core.get(tid)["result"])["output"]["i"],
                             int(json.loads(o.core.get(tid)["payload"])["i"]))
        self.assertEqual(o.check_invariants(), [])

    def test_priority_under_contention(self):
        o = self.orch(max_inflight=2)
        self.add_workers(o, 2, conc=1, fn=make_fn(delay=0.01))
        low = [o.submit({"i": i}, requires=["x"], priority=0).task_id for i in range(6)]
        high = [o.submit({"i": 100 + i}, requires=["x"], priority=100).task_id for i in range(6)]
        self.assertTrue(o.run_until_idle(timeout=60))
        order = [e["task_id"] for e in o.store.events(type_="dispatched")]
        first_high = min(order.index(t) for t in high)
        last_low = max(order.index(t) for t in low)
        self.assertLess(first_high, last_low,
                        "high priority work must start before the low priority tail")
        self.assertEqual(o.core.counts(), {"completed": 12})
        self.assertEqual(o.check_invariants(), [])

    def test_dependency_chain_runs_in_order(self):
        o = self.orch(max_inflight=4)
        self.add_workers(o, 2, conc=1, fn=make_fn(delay=0.005))
        prev = None
        chain = []
        for i in range(6):
            deps = [] if prev is None else [prev]
            t = o.submit({"i": i}, requires=["x"], depends_on=deps)
            chain.append(t.task_id)
            prev = t.task_id
        self.assertTrue(o.run_until_idle(timeout=60))
        self.assertEqual(o.core.counts(), {"completed": 6})
        starts = []
        for tid in chain:
            ev = [e for e in o.core.events(tid) if e["type"] == "claimed"]
            starts.append(ev[0]["ts"])
        self.assertEqual(starts, sorted(starts))
        self.assertEqual(o.check_invariants(), [])

    def test_mixed_failures_leave_no_task_behind(self):
        o = self.orch(max_inflight=6)
        self.add_workers(o, 3, conc=2, fn=make_fn(delay=0.003, fail_every=5))
        ids = [o.submit({"i": i}, requires=["x"], max_attempts=2).task_id for i in range(20)]
        self.assertTrue(o.run_until_idle(timeout=60))
        counts = o.core.counts()
        self.assertEqual(sum(counts.values()), 20)
        self.assertEqual(counts.get("failed"), 4)      # i % 5 == 0 -> 0,5,10,15
        self.assertEqual(counts.get("completed"), 16)
        self.assertEqual(o.check_invariants(), [])

    def test_concurrent_submissions_are_all_accepted(self):
        o = self.orch()
        self.add_workers(o, 3, conc=2)
        ids, lock = [], threading.Lock()

        def submit(n):
            r = o.submit({"i": n}, requires=["x"], idem_key="k%d" % n)
            with lock:
                ids.append(r.task_id)

        ths = [threading.Thread(target=submit, args=(i,)) for i in range(20)]
        [t.start() for t in ths]
        [t.join() for t in ths]
        self.assertEqual(len(set(ids)), 20)
        self.assertTrue(o.run_until_idle(timeout=60))
        self.assertEqual(o.core.counts(), {"completed": 20})
        self.assertEqual(o.check_invariants(), [])

    def test_ticks_from_several_threads_stay_consistent(self):
        o = self.orch(max_inflight=6)
        self.add_workers(o, 3, conc=2)
        for i in range(20):
            o.submit({"i": i}, requires=["x"])
        stop = threading.Event()
        errs = []

        def loop():
            try:
                while not stop.is_set():
                    o.tick()
            except Exception as e:  # pragma: no cover
                errs.append(e)

        ths = [threading.Thread(target=loop) for _ in range(3)]
        [t.start() for t in ths]
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and o.pending():
            time.sleep(0.01)
        stop.set()
        [t.join() for t in ths]
        self.assertEqual(errs, [])
        self.assertEqual(o.core.counts(), {"completed": 20})
        self.assertEqual(o.check_invariants(), [])


class TestRestartChurn(StabilityBase):
    def test_restarts_during_execution_lose_nothing(self):
        o = self.orch(max_inflight=4)
        self.add_workers(o, 2, conc=2, fn=make_fn(delay=0.02))
        ids = [o.submit({"i": i}, requires=["x"], max_attempts=6).task_id for i in range(12)]
        for round_ in range(3):
            for _ in range(3):
                o.tick()
                time.sleep(0.02)
            o.close()                                  # clean shutdown mid-flight
            o = self.orch(max_inflight=4)
            self.add_workers(o, 2, conc=2, fn=make_fn(delay=0.02))
        self.assertTrue(o.run_until_idle(timeout=60))
        self.assertEqual(o.core.counts(), {"completed": 12})
        for tid in ids:
            ev = [e for e in o.core.events(tid) if e["type"] == "completed"]
            self.assertEqual(len(ev), 1)
        self.assertEqual(o.check_invariants(), [])
        self.assertGreater(len(o.store.events(type_="orchestrator_started")), 3)

    def test_restart_with_failures_and_dependencies(self):
        o = self.orch(max_inflight=4)
        self.add_workers(o, 2, conc=2, fn=make_fn(delay=0.005, fail_every=7))
        ids = []
        for i in range(10):
            deps = [ids[-1]] if ids and i % 3 == 0 else []
            ids.append(o.submit({"i": i}, requires=["x"], depends_on=deps,
                                max_attempts=3).task_id)
        for _ in range(2):
            o.tick()
            time.sleep(0.02)
            o.close()
            o = self.orch(max_inflight=4)
            self.add_workers(o, 2, conc=2, fn=make_fn(delay=0.005, fail_every=7))
        self.assertTrue(o.run_until_idle(timeout=60))
        counts = o.core.counts()
        self.assertEqual(sum(counts.values()), 10)
        self.assertNotIn("running", counts)
        self.assertNotIn("queued", counts)
        self.assertEqual(o.check_invariants(), [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
