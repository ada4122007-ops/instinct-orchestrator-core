"""The recorded-session bridge: it answers the question it was given, or it refuses.

The one thing this bridge must never do is answer a different question than the one
dispatched. Everything here is about that: an exact prompt match, no stale record, no
answer from a session that reported a warning.
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BRIDGE = os.path.join(ROOT, "examples", "chatgpt_bridge.py")


class TestBridge(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="cgpt-session-")

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def record(self, name, prompt, reply, at="2026-12-03T10:44:00+02:00", warnings=None):
        path = os.path.join(self.dir, name)
        with open(path, "w") as f:
            json.dump({"prompt": prompt, "reply": reply, "at": at,
                       "session": "chatgpt.com via cloud browser, config-a",
                       "warnings": warnings or []}, f)
        return path

    def run_bridge(self, prompt, directory=None):
        p = subprocess.run([sys.executable, BRIDGE, directory or self.dir],
                           input=json.dumps({"prompt": prompt}) + "\n",
                           capture_output=True, text=True, timeout=30)
        return p.returncode, json.loads(p.stdout.strip().splitlines()[-1])

    def test_the_recorded_answer_comes_back(self):
        self.record("a.json", "What is 12 squared?", "144")
        rc, doc = self.run_bridge("What is 12 squared?")
        self.assertEqual(rc, 0)
        self.assertEqual(doc["reply"], "144")
        self.assertIn("chatgpt.com", doc["session"])

    def test_a_different_prompt_is_refused(self):
        self.record("a.json", "What is 12 squared?", "144")
        rc, doc = self.run_bridge("What is 13 squared?")
        self.assertEqual(rc, 1)
        self.assertIn("no recorded", doc["error"])

    def test_whitespace_differences_are_a_different_prompt(self):
        self.record("a.json", "What is 12 squared?", "144")
        rc, doc = self.run_bridge("What is 12 squared? ")
        self.assertEqual(rc, 1)

    def test_a_record_with_a_warning_is_not_used(self):
        self.record("a.json", "q", "144", warnings=["rate limited"])
        rc, doc = self.run_bridge("q")
        self.assertEqual(rc, 1)
        self.assertIn("rate limited", doc["error"])

    def test_the_latest_record_for_the_same_prompt_wins(self):
        self.record("a.json", "q", "old", at="2026-12-03T09:00:00+02:00")
        self.record("b.json", "q", "new", at="2026-12-03T10:00:00+02:00")
        rc, doc = self.run_bridge("q")
        self.assertEqual(doc["reply"], "new")

    def test_a_missing_directory_is_refused(self):
        rc, doc = self.run_bridge("q", directory=os.path.join(self.dir, "nope"))
        self.assertEqual(rc, 1)

    def test_a_broken_record_does_not_stop_the_good_one(self):
        with open(os.path.join(self.dir, "bad.json"), "w") as f:
            f.write("{not json")
        self.record("a.json", "q", "144")
        rc, doc = self.run_bridge("q")
        self.assertEqual(rc, 0)
        self.assertEqual(doc["reply"], "144")


if __name__ == "__main__":
    unittest.main()
