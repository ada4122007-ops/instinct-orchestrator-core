"""The Mission Control adapter: one step in, one router call out.

The router is a shell script owned by the mission-control repo, so these tests drive a
fake one: a real file that prints what the real router prints and exits the way it does.
That keeps the contract (stdout shape, exit codes) honest without needing the fleet.
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "examples"))

import mc_worker  # noqa: E402
from orchestrator.workerlib import sign  # noqa: E402


def fake_router(dirpath, body, exit_code=0):
    path = os.path.join(dirpath, "router.sh")
    with open(path, "w") as f:
        f.write("#!/usr/bin/env bash\n" + body + "\nexit %d\n" % exit_code)
    return path


class TestParsing(unittest.TestCase):
    def test_routing_line_names_the_agent(self):
        out = "route quick -> gemini (quota 3/200)\nanswer\n"
        self.assertEqual(mc_worker.routing_line(out), {"type": "quick", "agent": "gemini"})

    def test_no_routing_line_is_none(self):
        self.assertIsNone(mc_worker.routing_line("boom"))

    def test_skipped_agents_are_listed(self):
        out = "skip gemini (quota 200/200)\nroute quick -> qwen (quota 0/150)\n"
        self.assertEqual(mc_worker.skipped_agents(out), ["gemini"])

    def test_answer_drops_the_router_bookkeeping(self):
        out = ("skip gemini (quota 200/200)\nroute quick -> qwen (quota 0/150)\n"
               "+ qwen --prompt x\nTHE ANSWER\n")
        self.assertEqual(mc_worker.answer_text(out), "THE ANSWER")

    def test_parse_args(self):
        router, task_type, spec = mc_worker.parse_args(
            ["mc_worker.py", "--router", "/x/router.sh", "--type", "code", "/tmp/s.json"])
        self.assertEqual((router, task_type, spec), ("/x/router.sh", "code", "/tmp/s.json"))

    def test_parse_args_rejects_an_unknown_type(self):
        with self.assertRaises(SystemExit):
            mc_worker.parse_args(["mc_worker.py", "--router", "/x", "--type", "nope", "s.json"])


class TestWork(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="mc-test-")
        self.spec = {"result_file": os.path.join(self.dir, "r.json"),
                     "heartbeat_file": os.path.join(self.dir, "hb")}

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_the_step_text_reaches_the_router_and_the_agent_is_recorded(self):
        router = fake_router(self.dir, 'echo "route quick -> gemini (quota 0/200)"\necho "ANSWER: 42"')
        payload = {"prompt": 'reply as JSON object {"answer": ...}', "step_task": "add 40 and 2"}
        out = mc_worker.work(payload, self.spec, router, "quick")
        self.assertEqual(out["agent"], "gemini")
        self.assertEqual(out["type"], "quick")
        self.assertEqual(out["exit"], 0)
        self.assertIn("ANSWER: 42", out["answer"])
        self.assertNotIn("JSON object", out["answer"])

    def test_the_router_receives_the_step_not_the_json_contract(self):
        # The fake router echoes its own argv, so the test sees exactly what it was given.
        router = fake_router(self.dir, 'echo "route quick -> echo (quota 0/200)"\necho "ARGV:$2"')
        payload = {"prompt": 'answer with a JSON object {"answer": "x"}', "step_task": "count to three"}
        out = mc_worker.work(payload, self.spec, router, "quick")
        self.assertIn("ARGV:count to three", out["answer"])

    def test_an_exhausted_fleet_is_a_quota_failure_not_a_crash(self):
        router = fake_router(self.dir, 'echo "skip gemini (quota 200/200)"\n'
                                        'echo "no agent left for quick (daily quotas used)"', exit_code=1)
        with self.assertRaises(mc_worker.RouterRefused) as cm:
            mc_worker.work({"step_task": "x"}, self.spec, router, "quick")
        self.assertEqual(cm.exception.kind, "quota")

    def test_a_usage_error_is_permanent(self):
        router = fake_router(self.dir, 'echo "usage: $0 <type> \\"<prompt>\\"" >&2', exit_code=2)
        with self.assertRaises(mc_worker.RouterRefused) as cm:
            mc_worker.work({"step_task": "x"}, self.spec, router, "quick")
        self.assertEqual(cm.exception.kind, "permanent")

    def test_a_missing_router_is_worker_unavailable(self):
        with self.assertRaises(mc_worker.RouterRefused) as cm:
            mc_worker.work({"step_task": "x"}, self.spec, os.path.join(self.dir, "nope.sh"), "quick")
        self.assertEqual(cm.exception.kind, "worker_unavailable")

    def test_a_failing_agent_is_reported_as_retryable(self):
        router = fake_router(self.dir, 'echo "route quick -> gemini (quota 1/200)"\necho "kaboom" >&2',
                             exit_code=1)
        with self.assertRaises(mc_worker.RouterRefused) as cm:
            mc_worker.work({"step_task": "x"}, self.spec, router, "quick")
        self.assertEqual(cm.exception.kind, "retryable")


class TestWorkerProtocol(unittest.TestCase):
    """Run the program the way ProcessRunner does: a signed spec file, then read the result."""

    def test_signed_spec_runs_and_writes_a_signed_result(self):
        d = tempfile.mkdtemp(prefix="mc-proto-")
        try:
            router = fake_router(d, 'echo "route code -> claude (quota 0/100)"\necho "done"')
            spec = {"result_file": os.path.join(d, "r.json"), "heartbeat_file": os.path.join(d, "hb"),
                    "payload": {"step_task": "write the parser"}}
            key = "k" * 16
            spec_path = os.path.join(d, "spec.json")
            with open(spec_path, "w") as f:
                json.dump(sign(spec, key), f)
            env = dict(os.environ, ORCH_WORKER_KEY=key)
            p = subprocess.run([sys.executable, os.path.join(ROOT, "examples", "mc_worker.py"),
                                "--router", router, "--type", "code", spec_path],
                               capture_output=True, text=True, env=env, timeout=60)
            self.assertEqual(p.returncode, 0, p.stderr)
            with open(spec["result_file"]) as f:
                doc = json.load(f)
            self.assertTrue(doc["ok"], doc)
            self.assertEqual(doc["result"]["agent"], "claude")
            self.assertIn("done", doc["result"]["answer"])
        finally:
            shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
