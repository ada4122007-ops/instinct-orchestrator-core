"""Unit tests for the worker registry: capabilities, load, health, selection."""
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import orch_support  # noqa: E402,F401
from orchestrator import models  # noqa: E402
from orchestrator.registry import WorkerRegistry, RegistryError  # noqa: E402
from orchestrator.store import OrchestrationStore  # noqa: E402
from orchestrator.workers import ScriptedRunner  # noqa: E402


class RegBase(unittest.TestCase):
    def setUp(self):
        import tempfile
        self.dir = tempfile.mkdtemp(prefix="orch-reg-")
        self.path = os.path.join(self.dir, "state.db")
        self.clk = orch_support.Clock()
        self.store = OrchestrationStore(self.path, self.clk)
        self.reg = WorkerRegistry(self.store, self.clk, worker_ttl=10.0, quarantine_threshold=2,
                                  instance_id="i1")

    def tearDown(self):
        self.store.close()
        import shutil
        shutil.rmtree(self.dir, ignore_errors=True)


class TestRegistration(RegBase):
    def test_register_and_read_back(self):
        row = self.reg.register("w1", capabilities=["a", "b"], max_concurrency=3,
                                runner=ScriptedRunner())
        self.assertEqual(row["status"], "online")
        self.assertEqual(json.loads(row["capabilities"]), ["a", "b"])
        self.assertEqual(int(row["max_concurrency"]), 3)
        self.assertEqual([w["worker_id"] for w in self.reg.workers()], ["w1"])

    def test_reregister_updates_metadata(self):
        self.reg.register("w1", capabilities=["a"], max_concurrency=1)
        self.reg.register("w1", capabilities=["a", "c"], max_concurrency=2)
        row = self.reg.get("w1")
        self.assertEqual(json.loads(row["capabilities"]), ["a", "c"])
        self.assertEqual(int(row["max_concurrency"]), 2)
        self.assertEqual(len(self.reg.workers()), 1)

    def test_unregister_removes_runner_and_worker(self):
        self.reg.register("w1", capabilities=["a"], runner=ScriptedRunner())
        self.assertIsNotNone(self.reg.runner("w1"))
        self.reg.unregister("w1", reason="gone")
        self.assertIsNone(self.reg.runner("w1"))
        self.assertEqual(self.reg.workers(), [])
        self.assertEqual(self.reg.get("w1")["status"], "removed")
        with self.assertRaises(RegistryError):
            self.reg.unregister("w1")

    def test_drain_keeps_runner_and_blocks_dispatch(self):
        self.reg.register("w1", capabilities=["a"], runner=ScriptedRunner())
        self.reg.unregister("w1", drain=True, reason="finishing up")
        self.assertEqual(self.reg.get("w1")["status"], "draining")
        self.assertIsNotNone(self.reg.runner("w1"))
        self.assertEqual(self.reg.choose(["a"], {}), None)


class TestSelection(RegBase):
    def test_capability_matching(self):
        self.reg.register("math", capabilities=["math"], runner=ScriptedRunner())
        self.reg.register("text", capabilities=["text"], runner=ScriptedRunner())
        self.assertEqual(self.reg.choose(["math"], {})["worker_id"], "math")
        self.assertEqual(self.reg.choose(["text"], {})["worker_id"], "text")
        self.assertIsNone(self.reg.choose(["math", "text"], {}))

    def test_lowest_load_ratio_wins(self):
        self.reg.register("a", capabilities=["x"], max_concurrency=4, runner=ScriptedRunner())
        self.reg.register("b", capabilities=["x"], max_concurrency=1, runner=ScriptedRunner())
        # b is 1/1 = 100% busy, a is 1/4 = 25% busy
        self.assertEqual(self.reg.choose(["x"], {"a": 1, "b": 1})["worker_id"], "a")

    def test_capacity_respected(self):
        self.reg.register("a", capabilities=["x"], max_concurrency=2, runner=ScriptedRunner())
        self.assertIsNotNone(self.reg.choose(["x"], {"a": 1}))
        self.assertIsNone(self.reg.choose(["x"], {"a": 2}))

    def test_fairness_tiebreak_least_recently_assigned(self):
        self.reg.register("a", capabilities=["x"], runner=ScriptedRunner())
        self.reg.register("b", capabilities=["x"], runner=ScriptedRunner())
        self.reg.store.update_worker("a", last_assigned_at=50.0)
        self.reg.store.update_worker("b", last_assigned_at=10.0)
        self.assertEqual(self.reg.choose(["x"], {})["worker_id"], "b")
        self.reg.store.update_worker("b", last_assigned_at=80.0)
        self.assertEqual(self.reg.choose(["x"], {})["worker_id"], "a")

    def test_banned_worker_excluded(self):
        self.reg.register("a", capabilities=["x"], runner=ScriptedRunner())
        self.reg.register("b", capabilities=["x"], runner=ScriptedRunner())
        self.assertEqual(self.reg.choose(["x"], {}, banned={"a"})["worker_id"], "b")
        self.assertIsNone(self.reg.choose(["x"], {}, banned={"a", "b"}))

    def test_worker_without_runner_not_selectable(self):
        self.reg.register("norun", capabilities=["x"])
        self.assertIsNone(self.reg.choose(["x"], {}))
        self.assertEqual([w["worker_id"] for w in self.reg.eligible(["x"], {}, require_runner=False)],
                         ["norun"])

    def test_why_no_worker_reasons(self):
        self.assertEqual(self.reg.why_no_worker(["x"], {}), ["no workers registered"])
        self.reg.register("a", capabilities=["text"], runner=ScriptedRunner())
        self.assertTrue(any("no worker has capabilities" in r
                            for r in self.reg.why_no_worker(["math"], {})))
        self.reg.register("b", capabilities=["math"], max_concurrency=1, runner=ScriptedRunner())
        self.assertTrue(any("capacity" in r for r in self.reg.why_no_worker(["math"], {"b": 1})))
        self.reg.set_status("b", "quarantined", "bad output")
        self.assertTrue(any("quarantined" in r for r in self.reg.why_no_worker(["math"], {})))


class TestHealth(RegBase):
    def test_quarantine_after_consecutive_failures_and_recovery(self):
        self.reg.register("w", capabilities=["x"], runner=ScriptedRunner())
        self.reg.record_result("w", False)
        self.assertEqual(self.reg.get("w")["status"], "online")
        self.reg.record_result("w", False)
        self.assertEqual(self.reg.get("w")["status"], "quarantined")
        self.assertEqual(self.reg.choose(["x"], {}), None)
        self.reg.record_result("w", True)
        self.assertEqual(self.reg.get("w")["status"], "online")
        self.assertEqual(int(self.reg.get("w")["consecutive_failures"]), 0)

    def test_success_resets_consecutive_failures(self):
        self.reg.register("w", capabilities=["x"], runner=ScriptedRunner())
        self.reg.record_result("w", False)
        self.reg.record_result("w", True)
        self.reg.record_result("w", False)
        self.assertEqual(self.reg.get("w")["status"], "online")

    def test_reset_quarantine(self):
        self.reg.register("w", capabilities=["x"], runner=ScriptedRunner())
        self.reg.record_result("w", False)
        self.reg.record_result("w", False)
        self.reg.reset_quarantine("w")
        self.assertEqual(self.reg.get("w")["status"], "online")

    def test_expire_unresponsive(self):
        self.reg.register("w", capabilities=["x"], runner=ScriptedRunner(), now=100.0)
        self.assertEqual(self.reg.expire_unresponsive(105.0), [])
        self.assertEqual(self.reg.expire_unresponsive(120.0), ["w"])
        self.assertEqual(self.reg.get("w")["status"], "offline")
        self.assertTrue(any(e["type"] == "worker_expired" for e in self.store.events()))

    def test_heartbeat_keeps_worker_online(self):
        self.reg.register("w", capabilities=["x"], runner=ScriptedRunner(), now=100.0)
        self.reg.heartbeat("w", now=115.0)
        self.assertEqual(self.reg.expire_unresponsive(120.0), [])
        self.assertEqual(self.reg.get("w")["status"], "online")

    def test_heartbeat_on_removed_worker_is_false(self):
        self.reg.register("w", capabilities=["x"])
        self.reg.unregister("w")
        self.assertFalse(self.reg.heartbeat("w"))

    def test_snapshot_reports_load_and_runner(self):
        self.reg.register("w", capabilities=["x"], max_concurrency=2, runner=ScriptedRunner())
        snap = self.reg.snapshot({"w": 1})
        self.assertEqual(snap[0]["load"], 1)
        self.assertEqual(snap[0]["runner"], "ScriptedRunner")
        self.assertEqual(snap[0]["status"], "online")


if __name__ == "__main__":
    unittest.main(verbosity=2)
