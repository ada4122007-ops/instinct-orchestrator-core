"""The HTTP front: four operations, a bearer token, and the queue's own rules."""
import json
import os
import shutil
import socket
import sys
import tempfile
import textwrap
import threading
import time
import unittest
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)
from orchestrator.service import ConfigError, Service, load_config  # noqa: E402

TOKEN = "tok-for-tests-7a3c"
WORKER_SRC = """
import json, sys
spec = json.load(open(sys.argv[1]))
payload = spec.get("payload") or {}
json.dump({"ok": True, "result": {"answer": "done:" + str(payload.get("prompt"))}},
          open(spec["result_file"], "w"))
"""


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class ApiTests(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp(prefix="orch-api-")
        self.worker = os.path.join(self.d, "worker.py")
        with open(self.worker, "w") as f:
            f.write(textwrap.dedent(WORKER_SRC))
        self.port = free_port()
        os.environ["ORCH_TEST_API_TOKEN"] = TOKEN
        self.svc = Service(self.cfg())
        self.thread = threading.Thread(target=self.svc.run, daemon=True)
        self.thread.start()
        self.base = "http://127.0.0.1:%d" % self.port
        for _ in range(100):
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=0.2).close()
                break
            except OSError:
                time.sleep(0.05)

    def tearDown(self):
        self.svc.stop_event.set()
        self.thread.join(timeout=10)
        os.environ.pop("ORCH_TEST_API_TOKEN", None)
        shutil.rmtree(self.d, ignore_errors=True)

    def cfg(self, **kw):
        c = {"base_dir": os.path.join(self.d, "run"), "exit_when_idle": False,
             "max_run_seconds": 25, "poll_interval": 0.01, "lease_seconds": 3,
             "ownership_ttl": 3, "attempt_timeout": 20, "max_attempts": 1,
             "http": {"enabled": True, "port": self.port, "token_env": "ORCH_TEST_API_TOKEN"},
             "extra_workers": [{"id": "cli-1", "capabilities": ["cli"],
                                "command": [sys.executable, self.worker]}]}
        c.update(kw)
        return c

    def call(self, method, path, body=None, token=TOKEN):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, data=data, method=method)
        req.add_header("Content-Type", "application/json")
        if token:
            req.add_header("Authorization", "Bearer " + token)
        try:
            with urllib.request.urlopen(req, timeout=5) as r:
                return r.status, json.loads(r.read().decode() or "{}")
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read().decode() or "{}")

    def wait_status(self, tid, want="completed", tries=60):
        for _ in range(tries):
            status, doc = self.call("GET", "/tasks/" + tid)
            if status == 200 and doc.get("status") == want:
                return doc
            time.sleep(0.1)
        return None

    def test_a_request_without_the_token_is_refused(self):
        status, doc = self.call("GET", "/tasks/x", token=None)
        self.assertEqual(status, 401)
        self.assertIn("token", doc["error"])

    def test_submit_then_status_then_result(self):
        status, doc = self.call("POST", "/tasks", {"id": "h1", "prompt": "hello", "requires": ["cli"]})
        self.assertEqual(status, 202)
        self.assertEqual(doc["id"], "h1")
        self.assertIsNotNone(self.wait_status("h1"))
        status, res = self.call("GET", "/tasks/h1/result")
        self.assertEqual(status, 200)
        self.assertEqual(res["output"]["answer"], "done:hello")

    def test_an_unknown_task_is_404(self):
        self.assertEqual(self.call("GET", "/tasks/nope")[0], 404)
        self.assertEqual(self.call("GET", "/tasks/nope/result")[0], 404)
        self.assertEqual(self.call("DELETE", "/tasks/nope")[0], 404)

    def test_a_bad_body_is_refused(self):
        self.assertEqual(self.call("POST", "/tasks", {"prompt": ""})[0], 400)
        self.assertEqual(self.call("POST", "/tasks", {"id": "bad id", "prompt": "x"})[0], 400)

    def test_an_unauthorized_effect_is_refused_in_the_response_and_recorded(self):
        status, doc = self.call("POST", "/tasks", {"id": "h2", "prompt": "send it",
                                                   "requires": ["cli"],
                                                   "effect": {"kind": "email", "target": "a@b.c"}})
        # the caller is told it was refused, not handed a 202 for something thrown away
        self.assertEqual(status, 400)
        self.assertIn("effect not authorized", doc["error"])
        self.assertEqual(self.call("GET", "/tasks/h2")[0], 404)
        path = os.path.join(self.d, "run", "inbox", "rejected", "h2.json.reason")
        with open(path) as f:
            self.assertIn("effect not authorized", f.read())

    def test_a_bad_verifier_name_fails_the_task_rather_than_passing_it(self):
        status, doc = self.call("POST", "/tasks", {"id": "h3", "prompt": "x",
                                                   "requires": ["cli"], "verifier": "no_such"})
        self.assertEqual(status, 202)
        self.assertIsNotNone(self.wait_status("h3", want="failed"))

    def test_the_api_cannot_start_without_a_token_configured(self):
        with self.assertRaises(ConfigError):
            load_config(self.cfg(http={"enabled": True, "port": self.port}))


if __name__ == "__main__":
    unittest.main()
