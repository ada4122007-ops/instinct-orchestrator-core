"""External effects: refused unless authorized, and never delivered twice.

A task that reaches outside the system (an email, a payment, a publish, a booking)
is the one kind of work a retry must not be able to duplicate, and the one kind that
needs a recorded human authorization before it runs.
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
json.dump({"ok": True, "result": {"answer": "sent:" + json.dumps(payload.get("effect"))}},
          open(spec["result_file"], "w"))
"""


class Base(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp(prefix="orch-effect-")
        self.worker = os.path.join(self.d, "worker.py")
        with open(self.worker, "w") as f:
            f.write(textwrap.dedent(WORKER_SRC))

    def tearDown(self):
        shutil.rmtree(self.d, ignore_errors=True)

    def cfg(self, **kw):
        c = {"base_dir": os.path.join(self.d, "run"), "exit_when_idle": True,
             "poll_interval": 0.01, "lease_seconds": 3, "ownership_ttl": 3,
             "attempt_timeout": 20, "max_attempts": 1,
             "extra_workers": [{"id": "cli-1", "capabilities": ["cli"],
                                "command": [sys.executable, self.worker]}]}
        c.update(kw)
        return c

    def drop(self, name, doc):
        inbox = os.path.join(self.d, "run", "inbox")
        os.makedirs(inbox, exist_ok=True)
        with open(os.path.join(inbox, name + ".json"), "w") as f:
            json.dump(doc, f)

    def rejected_reason(self, name):
        path = os.path.join(self.d, "run", "inbox", "rejected", name + ".json.reason")
        with open(path) as f:
            return json.load(f)["reason"]

    def results(self):
        p = os.path.join(self.d, "run", "results")
        return sorted(os.listdir(p)) if os.path.isdir(p) else []


class EffectGateTests(Base):
    def test_an_unauthorized_effect_is_refused_before_any_task_is_created(self):
        self.drop("e1", {"id": "e1", "prompt": "send the invoice", "requires": ["cli"],
                         "effect": {"kind": "email", "target": "client@example.com"}})
        Service(self.cfg()).run()
        self.assertIn("effect not authorized", self.rejected_reason("e1"))
        self.assertEqual(self.results(), [])

    def test_an_authorized_effect_runs_and_carries_its_identity(self):
        self.drop("e2", {"id": "e2", "prompt": "send the invoice", "requires": ["cli"],
                         "effect": {"kind": "email", "target": "client@example.com"}})
        Service(self.cfg(effects={"authorized": [
            {"kind": "email", "target": "client@example.com", "note": "approved by owner"}]})).run()
        with open(os.path.join(self.d, "run", "results", "e2.json")) as f:
            r = json.load(f)
        self.assertEqual(r["status"], "completed")
        self.assertIn("client@example.com", r["output"]["answer"])

    def test_an_authorization_for_another_target_does_not_cover_this_one(self):
        self.drop("e3", {"id": "e3", "prompt": "pay", "requires": ["cli"],
                         "effect": {"kind": "payment", "target": "vendor-b"}})
        Service(self.cfg(effects={"authorized": [
            {"kind": "payment", "target": "vendor-a"}]})).run()
        self.assertIn("effect not authorized", self.rejected_reason("e3"))

    def test_an_effect_without_a_kind_is_refused(self):
        self.drop("e4", {"id": "e4", "prompt": "publish", "requires": ["cli"],
                         "effect": {"target": "blog"}})
        Service(self.cfg()).run()
        self.assertIn("effect.kind", self.rejected_reason("e4"))

    def test_the_same_effect_submitted_twice_is_delivered_once(self):
        auth = {"authorized": [{"kind": "email", "target": "client@example.com"}]}
        self.drop("e5", {"id": "e5", "prompt": "send it", "requires": ["cli"],
                         "effect": {"kind": "email", "target": "client@example.com"}})
        self.drop("e6", {"id": "e6", "prompt": "send it again", "requires": ["cli"],
                         "effect": {"kind": "email", "target": "client@example.com"}})
        Service(self.cfg(effects=auth)).run()
        self.assertEqual(self.results(), ["e5.json"])
        self.assertIn("already delivered", self.rejected_reason("e6"))

    def test_a_task_without_an_effect_is_unaffected(self):
        self.drop("p1", {"id": "p1", "prompt": "just compute", "requires": ["cli"]})
        Service(self.cfg()).run()
        self.assertEqual(self.results(), ["p1.json"])


class EffectConfigTests(Base):
    def test_no_effects_configured_means_nothing_is_authorized(self):
        self.assertEqual(load_config(self.cfg())["effects"], {"authorized": []})

    def test_an_unknown_effect_kind_is_rejected(self):
        with self.assertRaises(ConfigError):
            load_config(self.cfg(effects={"authorized": [{"kind": "wire-transfer", "target": "x"}]}))

    def test_an_unknown_key_is_rejected(self):
        with self.assertRaises(ConfigError):
            load_config(self.cfg(effects={"authorised": []}))


if __name__ == "__main__":
    unittest.main()
