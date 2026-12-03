"""The ChatGPT channel is opt-in, off by default, and never opens a browser itself.

These tests are deliberately about the refusals: the channel exists so that "send this
to ChatGPT" has one place to say no from, and the no has to be the default state, not a
policy someone remembers to apply.
"""
import json
import os
import shutil
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from orchestrator import chatgpt  # noqa: E402


class Recorder:
    def __init__(self, reply="the answer"):
        self.reply = reply
        self.calls = []

    def send(self, prompt):
        self.calls.append(prompt)
        return self.reply


class TestClosedByDefault(unittest.TestCase):
    def test_a_missing_block_is_closed(self):
        ch = chatgpt.ChatGPTChannel()
        self.assertFalse(ch.available())
        self.assertIn("off by default", ch.closed_reason())

    def test_dispatch_refuses_and_the_error_is_permanent(self):
        rec = Recorder()
        ch = chatgpt.ChatGPTChannel({}, session=rec)
        with self.assertRaises(chatgpt.ChannelDisabled) as cm:
            ch.dispatch("do the thing")
        self.assertEqual(cm.exception.kind, "permanent")
        self.assertEqual(rec.calls, [], "a closed channel must not touch the session")

    def test_enabled_without_a_bridge_is_still_closed(self):
        ch = chatgpt.ChatGPTChannel({"enabled": True})
        self.assertFalse(ch.available())
        self.assertIn("no ChatGPT bridge", ch.closed_reason())

    def test_the_owners_own_profile_is_refused_unless_allowed(self):
        cfg = {"enabled": True, "bridge": ["/bin/true"], "owner_profile": True}
        ch = chatgpt.ChatGPTChannel(cfg)
        self.assertFalse(ch.available())
        self.assertIn("his account", ch.closed_reason())
        with self.assertRaises(chatgpt.ChannelDisabled):
            ch.dispatch("hello")

    def test_a_bad_block_is_a_configuration_error(self):
        for bad in ({"enabled": "yes"}, {"bridge": "not-a-list"}, {"bridge": []},
                    {"timeout": 0}, {"owner_profile": "sure"}):
            with self.assertRaises(ValueError, msg=bad):
                chatgpt.normalize(bad)


class TestOpenChannel(unittest.TestCase):
    def test_an_enabled_bridge_dispatches_and_returns_the_reply(self):
        rec = Recorder("42")
        ch = chatgpt.ChatGPTChannel({"enabled": True, "bridge": ["/bin/true"]}, session=rec)
        self.assertTrue(ch.available())
        self.assertEqual(ch.dispatch("what is 6*7"), "42")
        self.assertEqual(rec.calls, ["what is 6*7"])

    def test_the_owner_profile_can_be_opened_only_by_saying_so(self):
        cfg = {"enabled": True, "bridge": ["/bin/true"], "owner_profile": True,
               "allow_real_profile": True}
        ch = chatgpt.ChatGPTChannel(cfg, session=Recorder())
        self.assertTrue(ch.available())


class TestBridgeProtocol(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="cgpt-")

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def bridge(self, body, name="bridge.py"):
        path = os.path.join(self.dir, name)
        with open(path, "w") as f:
            f.write("import json,sys\nline=sys.stdin.readline()\nreq=json.loads(line)\n" + body + "\n")
        return [sys.executable, path]

    def test_a_prompt_line_goes_in_and_a_reply_line_comes_out(self):
        b = chatgpt.BridgeSession(self.bridge(
            'print(json.dumps({"reply": "echo: " + req["prompt"]}))'))
        self.assertEqual(b.send("hello"), "echo: hello")

    def test_an_error_document_is_a_channel_error(self):
        b = chatgpt.BridgeSession(self.bridge('print(json.dumps({"error": "logged out"}))'))
        with self.assertRaises(chatgpt.ChannelError) as cm:
            b.send("hello")
        self.assertIn("logged out", str(cm.exception))

    def test_a_bridge_refusal_can_say_it_is_permanent(self):
        b = chatgpt.BridgeSession(self.bridge(
            'print(json.dumps({"error": "no session answer", "kind": "permanent"}))'))
        with self.assertRaises(chatgpt.ChannelError) as cm:
            b.send("hello")
        self.assertEqual(cm.exception.kind, "permanent")

    def test_a_non_json_answer_is_malformed(self):
        b = chatgpt.BridgeSession(self.bridge('print("not json")'))
        with self.assertRaises(chatgpt.ChannelError) as cm:
            b.send("hello")
        self.assertEqual(cm.exception.kind, "malformed_output")

    def test_silence_is_an_error_not_an_empty_answer(self):
        b = chatgpt.BridgeSession(self.bridge('pass'))
        with self.assertRaises(chatgpt.ChannelError):
            b.send("hello")

    def test_an_empty_reply_is_refused(self):
        b = chatgpt.BridgeSession(self.bridge('print(json.dumps({"reply": "  "}))'))
        with self.assertRaises(chatgpt.ChannelError) as cm:
            b.send("hello")
        self.assertEqual(cm.exception.kind, "malformed_output")


if __name__ == "__main__":
    unittest.main()


class TestWorkerIsClosedUnlessOpened(unittest.TestCase):
    """The worker is the only door: it must stay shut unless every flag is given."""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="cgpt-w-")
        self.bridge_calls = os.path.join(self.dir, "called")

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def bridge(self):
        path = os.path.join(self.dir, "bridge.py")
        with open(path, "w") as f:
            f.write("import json,sys\nopen(%r, 'w').write('called')\n"
                    "req=json.loads(sys.stdin.readline())\n"
                    "print(json.dumps({'reply': 'from chatgpt: ' + req['prompt']}))\n"
                    % self.bridge_calls)
        return path

    def run_worker(self, argv):
        import subprocess
        spec = {"result_file": os.path.join(self.dir, "r.json"),
                "heartbeat_file": os.path.join(self.dir, "hb"),
                "payload": {"step_task": "summarize the plan"}}
        spec_path = os.path.join(self.dir, "spec.json")
        with open(spec_path, "w") as f:
            json.dump(spec, f)
        p = subprocess.run([sys.executable, os.path.join(ROOT, "examples", "chatgpt_worker.py")]
                           + argv + [spec_path], capture_output=True, text=True, timeout=60)
        with open(spec["result_file"]) as f:
            return p, json.load(f)

    def test_without_the_flag_nothing_starts_and_the_failure_is_permanent(self):
        p, doc = self.run_worker(["--bridge", self.bridge()])
        self.assertFalse(doc["ok"])
        self.assertEqual(doc["kind"], "permanent")
        self.assertIn("off", doc["error"])
        self.assertFalse(os.path.exists(self.bridge_calls), "the bridge ran for a closed channel")

    def test_a_missing_bridge_is_refused(self):
        p, doc = self.run_worker(["--allow-browser-session", "--bridge",
                                  os.path.join(self.dir, "nope.py")])
        self.assertFalse(doc["ok"])
        self.assertEqual(doc["kind"], "permanent")

    def test_the_owner_profile_needs_its_own_flag(self):
        p, doc = self.run_worker(["--allow-browser-session", "--bridge", self.bridge(),
                                  "--owner-profile"])
        self.assertFalse(doc["ok"])
        self.assertIn("his account", doc["error"])
        self.assertFalse(os.path.exists(self.bridge_calls))

    def test_a_fully_opened_worker_dispatches(self):
        p, doc = self.run_worker(["--allow-browser-session", "--bridge", self.bridge()])
        self.assertTrue(doc["ok"], doc)
        self.assertIn("from chatgpt: summarize the plan", doc["result"]["answer"])
        self.assertTrue(os.path.exists(self.bridge_calls))
