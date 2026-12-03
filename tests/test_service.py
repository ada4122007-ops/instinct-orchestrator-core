"""Service-layer tests: config, queue, failures, limits, crash-restart, SIGTERM. All offline."""
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)
from orchestrator.service import Service, ConfigError, load_config, build_client  # noqa: E402
from orchestrator.modelclient import (GeminiModelClient, GeminiFallbackClient, MockModelClient,  # noqa: E402
                                      ModelAuthError, ModelAPIError)


class Base(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp(prefix="orch-svc-")

    def tearDown(self):
        shutil.rmtree(self.d, ignore_errors=True)

    def cfg(self, **kw):
        c = {"base_dir": self.d, "exit_when_idle": True, "poll_interval": 0.01,
             "lease_seconds": 3, "ownership_ttl": 3}
        c.update(kw)
        return c

    def drop(self, name, doc):
        os.makedirs(os.path.join(self.d, "inbox"), exist_ok=True)
        with open(os.path.join(self.d, "inbox", name + ".json"), "w") as f:
            json.dump(doc, f) if not isinstance(doc, str) else f.write(doc)

    def result(self, tid):
        with open(os.path.join(self.d, "results", tid + ".json")) as f:
            return json.load(f)

    def results(self):
        p = os.path.join(self.d, "results")
        return sorted(x[:-5] for x in os.listdir(p)) if os.path.isdir(p) else []

    def run_service(self, cfg=None, client=None):
        s = Service(cfg or self.cfg(), client=client)
        reason = s.run()
        return s, reason

    def env(self):
        e = {k: v for k, v in os.environ.items() if k != "GEMINI_API_KEY"}
        e["PYTHONPATH"] = ROOT
        return e

    def spawn(self, cfgdict):
        p = os.path.join(self.d, "cfg.json")
        with open(p, "w") as f:
            json.dump(cfgdict, f)
        return subprocess.Popen([sys.executable, "-m", "orchestrator.service", p], cwd=ROOT,
                                env=self.env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def db_counts(self):
        db = os.path.join(self.d, "db", "state.db")
        if not os.path.exists(db):
            return {}
        try:
            c = sqlite3.connect(db, timeout=2)
            rows = c.execute("SELECT status, count(*) FROM tasks GROUP BY status").fetchall()
            c.close()
            return dict(rows)
        except sqlite3.Error:
            return {}

    def wait(self, pred, timeout=20, msg="condition"):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if pred():
                return
            time.sleep(0.05)
        self.fail("timed out waiting for " + msg)


class TestConfig(Base):
    def test_defaults_and_paths(self):
        c = load_config({"base_dir": self.d})
        self.assertEqual(c["workers"], 2)
        self.assertTrue(c["db_path"].startswith(self.d))

    def test_bad_values_rejected(self):
        for bad in ({"workers": 0}, {"max_queue": "x"}, {"model": "gpt"}, {"nope": 1},
                    {"attempt_timeout": -1}, {"max_tasks_per_run": True}):
            with self.assertRaises(ConfigError):
                load_config(dict(bad, base_dir=self.d))

    def test_config_from_file_and_missing_file(self):
        p = os.path.join(self.d, "c.json")
        with open(p, "w") as f:
            json.dump({"base_dir": self.d, "workers": 3}, f)
        self.assertEqual(load_config(p)["workers"], 3)
        with self.assertRaises(ConfigError):
            load_config(os.path.join(self.d, "missing.json"))

    def test_auto_model_selection(self):
        c = load_config({"base_dir": self.d})
        self.assertIsInstance(build_client(c, {}), MockModelClient)
        self.assertIsInstance(build_client(c, {"GEMINI_API_KEY": "k"}), GeminiFallbackClient)
        self.assertIsInstance(build_client(c, {"GEMINI_API_KEY": "k", "GEMINI_MODEL": "m"}), GeminiModelClient)
        self.assertIsInstance(build_client(c, {"GEMINI_API_KEY": "  "}), MockModelClient)
        cm = load_config({"base_dir": self.d, "gemini_model": "custom-model"})
        self.assertEqual(build_client(cm, {"GEMINI_API_KEY": "k"}).model, "custom-model")
        self.assertEqual(build_client(c, {"GEMINI_API_KEY": "k", "GEMINI_MODEL": "m2"}).model, "m2")
        self.assertEqual(build_client(c, {"GEMINI_API_KEY": "k"}).model, "gemini-3.1-flash-lite")
        c2 = load_config({"base_dir": self.d, "model": "mock"})
        self.assertIsInstance(build_client(c2, {"GEMINI_API_KEY": "k"}), MockModelClient)


class TestEndToEnd(Base):
    def test_runs_with_mock_and_no_key(self):
        for i in range(5):
            self.drop("t%d" % i, {"prompt": "q%d" % i})
        with mock.patch.dict(os.environ):
            os.environ.pop("GEMINI_API_KEY", None)
            s, reason = self.run_service()
        self.assertEqual(reason, "idle")
        self.assertEqual(s.client.name, "mock")
        self.assertEqual(self.results(), ["t0", "t1", "t2", "t3", "t4"])
        for i in range(5):
            r = self.result("t%d" % i)
            self.assertEqual(r["status"], "completed")
            self.assertEqual(r["output"]["answer"], "q%d" % i)
            self.assertTrue(r["verification"]["passed"])
        self.assertEqual(len(os.listdir(os.path.join(self.d, "inbox", "accepted"))), 5)

    def test_invalid_task_files_rejected_not_lost(self):
        self.drop("junk", "not json{")
        self.drop("noprompt", {"x": 1})
        self.drop("badid", {"prompt": "p", "id": "bad id!"})
        self.drop("good", {"prompt": "p"})
        self.run_service()
        self.assertEqual(self.results(), ["good"])
        rej = os.listdir(os.path.join(self.d, "inbox", "rejected"))
        self.assertEqual(len([x for x in rej if x.endswith(".reason")]), 3)

    def test_duplicate_id_not_run_twice(self):
        self.drop("a", {"prompt": "p", "id": "same"})
        self.run_service()
        self.drop("b", {"prompt": "p", "id": "same"})
        s, _ = self.run_service()
        self.assertEqual(s.accepted_this_run, 0)
        self.assertEqual(self.results(), ["same"])


class TestFailureHonesty(Base):
    def test_verification_failure_reported_failed_not_completed(self):
        self.drop("w", {"prompt": "2+2", "expected_answer": "4", "max_attempts": 2})
        self.run_service(client=MockModelClient(default='{"answer": "5"}'))
        r = self.result("w")
        self.assertEqual(r["status"], "failed")
        self.assertEqual(r["failure_kind"], "verification_failed")
        self.assertEqual(r["attempts"], 2)
        self.assertNotIn("output", r)

    def test_correct_expected_answer_completes(self):
        self.drop("w", {"prompt": "2+2", "expected_answer": "4"})
        self.run_service(client=MockModelClient(default='{"answer": "4"}'))
        self.assertEqual(self.result("w")["status"], "completed")

    def test_permanent_failure_no_retry(self):
        self.drop("p", {"prompt": "x"})
        self.run_service(client=MockModelClient(default=ModelAuthError("no key")))
        r = self.result("p")
        self.assertEqual((r["status"], r["failure_kind"], r["attempts"]), ("failed", "permanent", 1))

    def test_retryable_failure_bounded_then_failed(self):
        self.drop("r", {"prompt": "x", "max_attempts": 2})
        c = MockModelClient(default=ModelAPIError("503"))
        s = Service(self.cfg(), client=c)
        s.run()
        r = self.result("r")
        self.assertEqual((r["status"], r["attempts"]), ("failed", 2))
        self.assertEqual(len(c.calls), 2)

    def test_retryable_failure_then_success(self):
        self.drop("r", {"prompt": "x"})
        c = MockModelClient(ModelAPIError("503"), default='{"answer": "ok"}')
        self.run_service(client=c)
        r = self.result("r")
        self.assertEqual((r["status"], r["attempts"]), ("completed", 2))

    def test_malformed_output_failed(self):
        self.drop("m", {"prompt": "x", "max_attempts": 1})
        self.run_service(client=MockModelClient(default="not json"))
        self.assertEqual(self.result("m")["failure_kind"], "malformed_output")


class TestResourceControls(Base):
    def test_task_cap_stops_run_and_leaves_rest_in_inbox(self):
        for i in range(6):
            self.drop("t%d" % i, {"prompt": "q"})
        s, reason = self.run_service(self.cfg(max_tasks_per_run=2, exit_when_idle=False))
        self.assertEqual(reason, "task_cap_reached")
        self.assertEqual(len(self.results()), 2)
        left = [x for x in os.listdir(os.path.join(self.d, "inbox")) if x.endswith(".json")]
        self.assertEqual(len(left), 4)

    def test_backpressure_bounds_queue_depth(self):
        for i in range(8):
            self.drop("t%02d" % i, {"prompt": "q"})
        s = Service(self.cfg(max_queue=3, workers=1))
        s._open()
        try:
            n = s.ingest()
            self.assertEqual(n, 3)
            self.assertEqual(s._load_depth(), 3)
            left = [x for x in os.listdir(os.path.join(self.d, "inbox")) if x.endswith(".json")]
            self.assertEqual(len(left), 5)
        finally:
            s.orch.close(graceful=False)

    def test_everything_eventually_runs_under_backpressure(self):
        for i in range(10):
            self.drop("t%02d" % i, {"prompt": "q"})
        self.run_service(self.cfg(max_queue=2, workers=1))
        self.assertEqual(len(self.results()), 10)

    def test_bounded_concurrency(self):
        active = {"n": 0, "max": 0}
        import threading
        lock = threading.Lock()

        def slow(prompt):
            with lock:
                active["n"] += 1
                active["max"] = max(active["max"], active["n"])
            time.sleep(0.15)
            with lock:
                active["n"] -= 1
            return '{"answer": "x"}'

        for i in range(6):
            self.drop("t%d" % i, {"prompt": "q"})
        self.run_service(self.cfg(workers=2), client=MockModelClient(default=slow))
        self.assertEqual(len(self.results()), 6)
        self.assertLessEqual(active["max"], 2)
        self.assertEqual(active["max"], 2)

    def test_per_task_timeout_fails_hung_model(self):
        self.drop("h", {"prompt": "x", "max_attempts": 1})
        started = time.monotonic()
        self.run_service(self.cfg(attempt_timeout=0.3, lease_seconds=3),
                         client=MockModelClient(default=lambda p: (time.sleep(1.5), '{"answer":"late"}')[1]))
        r = self.result("h")
        self.assertEqual(r["status"], "failed")
        self.assertEqual(r["failure_kind"], "timeout")
        self.assertLess(time.monotonic() - started, 5)


class TestRunTimeLimit(Base):
    def test_max_run_seconds_stops_and_requeues(self):
        self.drop("slow", {"prompt": "q", "max_attempts": 3})
        s = Service(self.cfg(max_run_seconds=0.5, exit_when_idle=False, shutdown_grace=0.2,
                             workers=1, lease_seconds=5, ownership_ttl=5),
                    client=MockModelClient(default=lambda p: (time.sleep(2), '{"answer": "x"}')[1]))
        t0 = time.monotonic()
        self.assertEqual(s.run(), "time_limit")
        self.assertLess(time.monotonic() - t0, 6)
        self.assertEqual(self.db_counts(), {"queued": 1})
        self.assertEqual(self.results(), [])
        with self.assertRaises(ConfigError):
            load_config({"base_dir": self.d, "max_run_seconds": 0})


class TestRestartAndSignals(Base):
    def test_crash_restart_resumes_without_loss_or_duplicates(self):
        n = 4
        for i in range(n):
            self.drop("t%d" % i, {"prompt": "q%d" % i})
        cfg = self.cfg(model="mock", mock_delay=1.5, workers=2, exit_when_idle=True,
                       lease_seconds=2, ownership_ttl=2)
        p = self.spawn(cfg)
        try:
            self.wait(lambda: self.db_counts().get("running", 0) >= 1, 20, "a running task")
            p.kill()  # SIGKILL: no cleanup of any kind
            p.wait(timeout=10)
        finally:
            if p.poll() is None:
                p.kill()
        self.assertLess(len(self.results()), n)
        cfg2 = dict(cfg, mock_delay=0.0)
        p2 = self.spawn(cfg2)
        out, err = p2.communicate(timeout=90)
        self.assertEqual(p2.returncode, 0, err.decode())
        self.assertEqual(self.results(), ["t%d" % i for i in range(n)])
        for i in range(n):
            self.assertEqual(self.result("t%d" % i)["status"], "completed")
            self.assertEqual(self.result("t%d" % i)["output"]["answer"], "q%d" % i)
        self.assertEqual(self.db_counts(), {"completed": n})

    def test_sigterm_finishes_inflight_and_stops_intake(self):
        for i in range(6):
            self.drop("t%d" % i, {"prompt": "q"})
        cfg = self.cfg(model="mock", mock_delay=0.8, workers=1, exit_when_idle=False,
                       shutdown_grace=10)
        p = self.spawn(cfg)
        self.wait(lambda: self.db_counts().get("running", 0) >= 1, 20, "a running task")
        p.send_signal(signal.SIGTERM)
        out, err = p.communicate(timeout=30)
        self.assertEqual(p.returncode, 0, err.decode())
        self.assertIn(b"service stopped: signal", out)
        counts = self.db_counts()
        self.assertEqual(counts.get("running", 0), 0, counts)
        self.assertGreaterEqual(counts.get("completed", 0), 1)
        # the in-flight task finished and was exported; nothing is stuck running
        self.assertEqual(len(self.results()), counts.get("completed", 0))
        # restart finishes the rest
        p2 = self.spawn(dict(cfg, mock_delay=0.0, exit_when_idle=True))
        p2.communicate(timeout=60)
        self.assertEqual(len(self.results()), 6)

    def test_sigterm_with_short_grace_requeues_inflight(self):
        self.drop("slow", {"prompt": "q", "max_attempts": 3})
        cfg = self.cfg(model="mock", mock_delay=3.0, workers=1, exit_when_idle=False,
                       shutdown_grace=0.2, lease_seconds=5, ownership_ttl=5)
        p = self.spawn(cfg)
        self.wait(lambda: self.db_counts().get("running", 0) >= 1, 20, "running")
        p.send_signal(signal.SIGTERM)
        p.communicate(timeout=30)
        self.assertEqual(p.returncode, 0)
        self.assertEqual(self.db_counts(), {"queued": 1})  # re-queued, not lost, not failed
        self.assertEqual(self.results(), [])
        p2 = self.spawn(dict(cfg, mock_delay=0.0, exit_when_idle=True))
        p2.communicate(timeout=60)
        self.assertEqual(self.result("slow")["status"], "completed")
        self.assertEqual(self.result("slow")["attempts"], 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
