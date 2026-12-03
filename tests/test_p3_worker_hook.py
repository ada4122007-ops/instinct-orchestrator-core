"""P3 slice: non-model workers and named command verifiers in the service.

A task whose payload needs real work (a CLI agent, a build, a script) must be
dispatched to a process worker, and must only complete when an independent
verifier passed. Nothing here reaches the network.
"""
import json
import os
import shutil
import sys
import tempfile
import textwrap
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)
from orchestrator.service import ConfigError, Service, load_config  # noqa: E402

WORKER_SRC = """
import json, sys
spec = json.load(open(sys.argv[1]))
payload = spec.get("payload") or {}
result = {"answer": "from-worker:" + str(payload.get("prompt")), "worker": "fake-cli"}
json.dump({"ok": True, "result": result}, open(spec["result_file"], "w"))
"""

VERIFIER_SRC = """
import json, sys
doc = json.load(open(sys.argv[1]))
answer = (doc.get("result") or {}).get("answer") or ""
sys.exit(0 if answer.startswith("from-worker:") else 1)
"""

BAD_VERIFIER_SRC = """
import sys
sys.exit(1)
"""


class Base(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp(prefix="orch-p3-")
        self.worker = self._script("worker.py", WORKER_SRC)
        self.verifier = self._script("verifier.py", VERIFIER_SRC)
        self.bad = self._script("bad.py", BAD_VERIFIER_SRC)

    def tearDown(self):
        shutil.rmtree(self.d, ignore_errors=True)

    def _script(self, name, src):
        path = os.path.join(self.d, name)
        with open(path, "w") as f:
            f.write(textwrap.dedent(src))
        return path

    def cfg(self, **kw):
        c = {"base_dir": os.path.join(self.d, "run"), "exit_when_idle": True,
             "poll_interval": 0.01, "lease_seconds": 3, "ownership_ttl": 3,
             "attempt_timeout": 20, "max_attempts": 1}
        c.update(kw)
        return c

    def drop(self, tid, doc):
        inbox = os.path.join(self.d, "run", "inbox")
        os.makedirs(inbox, exist_ok=True)
        with open(os.path.join(inbox, tid + ".json"), "w") as f:
            json.dump(doc, f)

    def result(self, tid):
        with open(os.path.join(self.d, "run", "results", tid + ".json")) as f:
            return json.load(f)

    def run_service(self, cfg):
        svc = Service(cfg)
        return svc, svc.run()


class ConfigTests(Base):
    def test_extra_worker_and_verifier_are_accepted_and_normalised(self):
        cfg = load_config(self.cfg(
            extra_workers=[{"id": "cli-1", "capabilities": ["cli"],
                            "command": [sys.executable, self.worker]}],
            verifiers=[{"name": "answer_ok", "command": [sys.executable, self.verifier],
                        "timeout": 5}]))
        self.assertEqual(cfg["extra_workers"][0]["id"], "cli-1")
        self.assertEqual(cfg["extra_workers"][0]["max_concurrency"], 1)
        self.assertEqual(cfg["verifiers"][0]["timeout"], 5.0)

    def test_unknown_key_in_worker_is_rejected(self):
        with self.assertRaises(ConfigError):
            load_config(self.cfg(extra_workers=[{"id": "cli-1", "capabilities": ["cli"],
                                                 "command": ["x"], "bogus": 1}]))

    def test_duplicate_worker_id_is_rejected(self):
        w = {"id": "cli-1", "capabilities": ["cli"], "command": ["x"]}
        with self.assertRaises(ConfigError):
            load_config(self.cfg(extra_workers=[w, dict(w)]))

    def test_worker_id_colliding_with_model_worker_is_rejected(self):
        with self.assertRaises(ConfigError):
            load_config(self.cfg(extra_workers=[{"id": "agent-0", "capabilities": ["cli"],
                                                 "command": ["x"]}]))

    def test_empty_capabilities_are_rejected(self):
        with self.assertRaises(ConfigError):
            load_config(self.cfg(extra_workers=[{"id": "cli-1", "capabilities": [],
                                                 "command": ["x"]}]))

    def test_builtin_verifier_name_cannot_be_replaced(self):
        with self.assertRaises(ConfigError):
            load_config(self.cfg(verifiers=[{"name": "command", "command": ["x"]}]))


class DispatchTests(Base):
    def test_task_requiring_a_cli_capability_runs_on_the_process_worker_and_completes(self):
        self.drop("t1", {"id": "t1", "prompt": "do real work",
                         "requires": ["cli"], "verifier": "answer_ok"})
        svc, reason = self.run_service(self.cfg(
            extra_workers=[{"id": "cli-1", "capabilities": ["cli"],
                            "command": [sys.executable, self.worker]}],
            verifiers=[{"name": "answer_ok", "command": [sys.executable, self.verifier]}]))
        self.assertEqual(reason, "idle")
        r = self.result("t1")
        self.assertEqual(r["status"], "completed")
        self.assertEqual(r["output"]["answer"], "from-worker:do real work")
        self.assertTrue(r["verification"]["passed"])

    def test_a_failing_verifier_fails_the_task_and_never_writes_completed(self):
        self.drop("t2", {"id": "t2", "prompt": "do real work",
                         "requires": ["cli"], "verifier": "always_fail"})
        svc, reason = self.run_service(self.cfg(
            extra_workers=[{"id": "cli-1", "capabilities": ["cli"],
                            "command": [sys.executable, self.worker]}],
            verifiers=[{"name": "always_fail", "command": [sys.executable, self.bad]}]))
        r = self.result("t2")
        self.assertEqual(r["status"], "failed")
        self.assertEqual(r["failure_kind"], "verification_failed")

    def test_a_task_no_worker_can_take_is_never_completed(self):
        self.drop("t3", {"id": "t3", "prompt": "nobody can run this",
                         "requires": ["nope"], "verifier": "answer_ok"})
        cfg = self.cfg(max_run_seconds=1.5, exit_when_idle=False,
                       extra_workers=[{"id": "cli-1", "capabilities": ["cli"],
                                       "command": [sys.executable, self.worker]}],
                       verifiers=[{"name": "answer_ok", "command": [sys.executable, self.verifier]}])
        svc, reason = self.run_service(cfg)
        self.assertEqual(reason, "time_limit")
        results = os.path.join(self.d, "run", "results")
        self.assertEqual(sorted(os.listdir(results)) if os.path.isdir(results) else [], [])


class CliWorkerProgramTests(unittest.TestCase):
    def test_prompt_is_substituted_into_the_template(self):
        sys.path.insert(0, ROOT)
        from examples.cli_worker import build_argv
        self.assertEqual(build_argv(["gemini", "-p", "{prompt}", "--yolo"], "hi"),
                         ["gemini", "-p", "hi", "--yolo"])

    def test_prompt_is_appended_when_the_template_has_no_placeholder(self):
        from examples.cli_worker import build_argv
        self.assertEqual(build_argv(["echo"], "hi"), ["echo", "hi"])

    def test_the_command_line_is_split_from_the_spec_path(self):
        from examples.cli_worker import split_argv
        self.assertEqual(split_argv(["w.py", "--", "gemini", "-p", "{prompt}", "/tmp/s.json"]),
                         (["gemini", "-p", "{prompt}"], "/tmp/s.json"))


if __name__ == "__main__":
    unittest.main()
