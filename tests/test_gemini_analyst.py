"""The opt-in analyst: one extra free-model read, and never a silent pass.

A check that did not run, could not run, or could not be understood must never
look like a check that passed.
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
from orchestrator.analyst import (Analyst, make_verifier, parse_verdict,
                                  STATUS_DID_NOT_RUN, STATUS_NOT_VERIFIED, STATUS_OK)  # noqa: E402
from orchestrator.modelclient import (MalformedModelOutput, MockModelClient, ModelAPIError,  # noqa: E402
                                      ModelAuthError, ModelTimeout)
from orchestrator.service import ConfigError, Service, load_config  # noqa: E402

OK_REPLY = '{"verdict": "ok", "concerns": [], "summary": "the answer addresses the request"}'
CONCERNS_REPLY = ('{"verdict": "concerns", "concerns": ["the digest was never computed"], '
                  '"summary": "unsupported"}')


class Ctx:
    def __init__(self, payload, result):
        self.payload, self.result, self.task_id = payload, result, "t1"


class AnalystTests(unittest.TestCase):
    def test_disabled_analyst_reports_did_not_run_and_makes_no_call(self):
        client = MockModelClient(OK_REPLY)
        out = Analyst(client, enabled=False).analyze("req", "answer")
        self.assertEqual(out["status"], STATUS_DID_NOT_RUN)
        self.assertEqual(client.calls, [])

    def test_missing_client_reports_did_not_run(self):
        self.assertEqual(Analyst(None, enabled=True).analyze("req", "a")["status"], STATUS_DID_NOT_RUN)

    def test_quota_exhaustion_is_not_verified(self):
        err = ModelAPIError("quota")
        err.status = 429
        out = Analyst(MockModelClient(err), enabled=True).analyze("req", "answer")
        self.assertEqual(out["status"], STATUS_NOT_VERIFIED)
        self.assertIn("quota", " ".join(out["reasons"]))

    def test_auth_failure_is_did_not_run(self):
        out = Analyst(MockModelClient(ModelAuthError("no key")), enabled=True).analyze("req", "a")
        self.assertEqual(out["status"], STATUS_DID_NOT_RUN)

    def test_timeout_is_not_verified(self):
        out = Analyst(MockModelClient(ModelTimeout("slow")), enabled=True).analyze("req", "a")
        self.assertEqual(out["status"], STATUS_NOT_VERIFIED)

    def test_malformed_provider_output_is_not_verified(self):
        out = Analyst(MockModelClient(MalformedModelOutput("garbage")), enabled=True).analyze("req", "a")
        self.assertEqual(out["status"], STATUS_NOT_VERIFIED)

    def test_unparsable_verdict_is_not_verified(self):
        out = Analyst(MockModelClient("I think it is probably fine"), enabled=True).analyze("req", "a")
        self.assertEqual(out["status"], STATUS_NOT_VERIFIED)
        self.assertIn("did not parse", " ".join(out["reasons"]))

    def test_an_unknown_verdict_word_is_not_verified(self):
        out = Analyst(MockModelClient('{"verdict": "probably"}'), enabled=True).analyze("req", "a")
        self.assertEqual(out["status"], STATUS_NOT_VERIFIED)

    def test_a_clean_reply_is_ok_and_a_concerned_one_keeps_its_concerns(self):
        out = Analyst(MockModelClient(OK_REPLY), enabled=True).analyze("req", "a")
        self.assertEqual(out["status"], STATUS_OK)
        self.assertEqual(out["verdict"], "ok")
        out2 = Analyst(MockModelClient(CONCERNS_REPLY), enabled=True).analyze("req", "a")
        self.assertEqual(out2["status"], STATUS_OK)
        self.assertEqual(out2["concerns"], ["the digest was never computed"])

    def test_fenced_json_is_accepted(self):
        self.assertEqual(parse_verdict("```json\n" + OK_REPLY + "\n```")[0], "ok")


class VerifierTests(unittest.TestCase):
    def test_verifier_passes_only_on_a_clean_ok(self):
        ok, reasons = make_verifier(Analyst(MockModelClient(OK_REPLY), enabled=True))(
            Ctx({"prompt": "req"}, {"answer": "answer"}))
        self.assertTrue(ok, reasons)

    def test_verifier_fails_on_concerns(self):
        ok, reasons = make_verifier(Analyst(MockModelClient(CONCERNS_REPLY), enabled=True))(
            Ctx({"prompt": "req"}, {"answer": "answer"}))
        self.assertFalse(ok)
        self.assertIn("digest", " ".join(reasons))

    def test_verifier_fails_when_the_analyst_did_not_run(self):
        ok, reasons = make_verifier(Analyst(MockModelClient(OK_REPLY), enabled=False))(
            Ctx({"prompt": "req"}, {"answer": "answer"}))
        self.assertFalse(ok)
        self.assertIn("did_not_run", " ".join(reasons))

    def test_verifier_fails_on_a_quota_error(self):
        err = ModelAPIError("quota")
        err.status = 429
        ok, reasons = make_verifier(Analyst(MockModelClient(err), enabled=True))(
            Ctx({"prompt": "req"}, {"answer": "answer"}))
        self.assertFalse(ok)
        self.assertIn("not_verified", " ".join(reasons))


WORKER_SRC = """
import json, sys
spec = json.load(open(sys.argv[1]))
payload = spec.get("payload") or {}
json.dump({"ok": True, "result": {"answer": "from-worker:" + str(payload.get("prompt"))}},
          open(spec["result_file"], "w"))
"""


class ServiceWiringTests(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp(prefix="orch-analyst-")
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

    def drop(self, tid, doc):
        inbox = os.path.join(self.d, "run", "inbox")
        os.makedirs(inbox, exist_ok=True)
        with open(os.path.join(inbox, tid + ".json"), "w") as f:
            json.dump(doc, f)

    def result(self, tid):
        with open(os.path.join(self.d, "run", "results", tid + ".json")) as f:
            return json.load(f)

    def test_analyst_is_off_by_default_and_a_task_naming_it_fails(self):
        self.assertFalse(load_config(self.cfg())["analyst"]["enabled"])
        self.drop("t1", {"id": "t1", "prompt": "do work", "requires": ["cli"], "verifier": "analyst"})
        Service(self.cfg(), client=MockModelClient(OK_REPLY)).run()
        r = self.result("t1")
        self.assertEqual(r["status"], "failed")
        self.assertIn("unknown verifier", r["error"])

    def test_enabled_analyst_verifies_a_cli_task(self):
        self.drop("t2", {"id": "t2", "prompt": "do work", "requires": ["cli"], "verifier": "analyst"})
        Service(self.cfg(analyst={"enabled": True}), client=MockModelClient(OK_REPLY)).run()
        r = self.result("t2")
        self.assertEqual(r["status"], "completed")
        self.assertEqual(r["verification"]["verifier"], "analyst")

    def test_analyst_concerns_fail_the_task(self):
        self.drop("t3", {"id": "t3", "prompt": "do work", "requires": ["cli"], "verifier": "analyst"})
        Service(self.cfg(analyst={"enabled": True}), client=MockModelClient(CONCERNS_REPLY)).run()
        r = self.result("t3")
        self.assertEqual(r["status"], "failed")
        self.assertEqual(r["failure_kind"], "verification_failed")
        self.assertIn("concerns", r["error"])

    def test_a_quota_error_never_completes_the_task(self):
        err = ModelAPIError("quota")
        err.status = 429
        self.drop("t4", {"id": "t4", "prompt": "do work", "requires": ["cli"], "verifier": "analyst"})
        Service(self.cfg(analyst={"enabled": True}), client=MockModelClient(err)).run()
        r = self.result("t4")
        self.assertEqual(r["status"], "failed")
        self.assertIn("not_verified", r["error"])

    def test_bad_analyst_config_is_rejected(self):
        with self.assertRaises(ConfigError):
            load_config(self.cfg(analyst={"enabled": "yes"}))
        with self.assertRaises(ConfigError):
            load_config(self.cfg(analyst={"bogus": 1}))


if __name__ == "__main__":
    unittest.main()
