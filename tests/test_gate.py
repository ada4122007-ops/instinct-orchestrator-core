"""The completion gate: deterministic checks, the independent reviewer, honest results.

Live finding 2026-12-03: a task with no expected_answer reached `completed` on a shape check
alone. An ad that had to be exactly 120 words had 112 and was recorded as a success. These
tests pin the fix: nothing completes unless real checks passed, and the record says what ran.
"""
import json
import os
import shutil
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from orchestrator import gate  # noqa: E402
from orchestrator.modelclient import MockModelClient, ModelAPIError, FallbackChain  # noqa: E402
from orchestrator.service import Service, load_config  # noqa: E402

PASS = json.dumps({"verdict": "pass", "reason": "does what was asked"})


def words(n, w="كلمة"):
    return " ".join([w] * n)


def ad(n_body):
    """Three headed sections; total word count = 3 headings + n_body body words."""
    return "المكان\n%s\n\nالمشروبات\n%s\n\nالمواعيد\n%s" % (
        words(n_body // 3), words(n_body // 3), words(n_body - 2 * (n_body // 3)))


class Script:
    """A client that answers generation and review prompts from two separate scripts."""

    name = "script"

    def __init__(self, answers, reviews):
        self.answers = list(answers)
        self.reviews = list(reviews)
        self.gen_prompts, self.review_prompts = [], []

    def generate(self, prompt, *, timeout=None):
        if "independent reviewer" in prompt:
            self.review_prompts.append(prompt)
            item = self.reviews.pop(0) if self.reviews else PASS
        else:
            self.gen_prompts.append(prompt)
            item = self.answers.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


def reply(answer):
    return json.dumps({"answer": answer}, ensure_ascii=False)


class TestDeterministicChecks(unittest.TestCase):
    def test_word_count_112_is_not_120(self):
        res = {"answer": words(112)}
        out = gate.run_checks({"word_count": {"exact": 120}}, res)
        self.assertFalse(out[0]["passed"])
        self.assertIn("112 words", out[0]["detail"])
        self.assertTrue(gate.run_checks({"word_count": {"exact": 120}}, {"answer": words(120)})[0]["passed"])

    def test_word_count_range(self):
        c = gate.parse_checks({"word_count": {"min": 5, "max": 7}})
        self.assertTrue(gate.run_checks(c, {"answer": words(6)})[0]["passed"])
        self.assertFalse(gate.run_checks(c, {"answer": words(8)})[0]["passed"])
        self.assertFalse(gate.run_checks(c, {"answer": words(4)})[0]["passed"])

    def test_required_sections_in_order_on_their_own_line(self):
        c = {"required_sections": ["المكان", "المشروبات", "المواعيد"]}
        self.assertTrue(gate.run_checks(c, {"answer": ad(30)})[0]["passed"])
        missing = gate.run_checks(c, {"answer": "المكان\nنص\nالمشروبات\nنص"})[0]
        self.assertFalse(missing["passed"])
        self.assertIn("المواعيد", missing["detail"])
        wrong = gate.run_checks(c, {"answer": "المشروبات\nأ\nالمكان\nب\nالمواعيد\nج"})[0]
        self.assertFalse(wrong["passed"])
        self.assertIn("order", wrong["detail"])
        inline = gate.run_checks({"required_sections": ["المكان"]}, {"answer": "في المكان نص طويل"})[0]
        self.assertFalse(inline["passed"], "a heading must stand alone on its line")

    def test_forbidden_phrases_arabic_variants(self):
        c = {"forbidden_phrases": ["الأفضل", "لا مثيل"]}
        self.assertFalse(gate.run_checks(c, {"answer": "قهوتنا الافضل في الحي"})[0]["passed"])
        self.assertFalse(gate.run_checks(c, {"answer": "الْأَفْضَلُ"})[0]["passed"])
        self.assertTrue(gate.run_checks(c, {"answer": "قهوة جيدة وسعر معقول"})[0]["passed"])

    def test_expected_answer_by_value(self):
        c = {"expected_answer": 176}
        self.assertTrue(gate.run_checks(c, {"answer": "176"})[0]["passed"])
        self.assertTrue(gate.run_checks(c, {"answer": 176})[0]["passed"])
        bad = gate.run_checks(c, {"answer": 164})[0]
        self.assertFalse(bad["passed"])
        self.assertIn("176", bad["detail"])

    def test_python_function_is_parsed_never_run(self):
        c = {"python_function": {"name": "is_balanced", "args": 1}}
        ok = "def is_balanced(text):\n    return True"
        self.assertTrue(gate.run_checks(c, {"answer": ok})[0]["passed"])
        self.assertFalse(gate.run_checks(c, {"answer": "def other(text): pass"})[0]["passed"])
        self.assertFalse(gate.run_checks(c, {"answer": "def is_balanced(a, b): pass"})[0]["passed"])
        self.assertFalse(gate.run_checks(c, {"answer": "def is_balanced(text) return"})[0]["passed"])
        boom = "import os\nos.system('echo never-runs')\ndef is_balanced(t): return 1"
        self.assertTrue(gate.run_checks(c, {"answer": boom})[0]["passed"])  # parsed only

    def test_must_contain(self):
        c = {"must_contain": ["def is_balanced(text):"]}
        self.assertTrue(gate.run_checks(c, {"answer": "def is_balanced(text):\n  pass"})[0]["passed"])
        self.assertFalse(gate.run_checks(c, {"answer": "def f(x): pass"})[0]["passed"])

    def test_bad_spec_is_refused_not_ignored(self):
        for doc in ({"word_count": "120"}, {"word_count": {"exact": 5, "max": 9}},
                    {"required_sections": []}, {"forbidden_phrases": "x"},
                    {"word_count": {"min": 9, "max": 5}}, {"python_function": 5},
                    {"word_count": True}):
            with self.assertRaises(ValueError, msg=repr(doc)):
                gate.parse_checks(doc)
        self.assertEqual(gate.parse_checks({"prompt": "x"}), {})


class TestReviewerVerdict(unittest.TestCase):
    def test_only_an_explicit_pass_passes(self):
        self.assertEqual(gate.parse_review(PASS)[0], "pass")
        self.assertEqual(gate.parse_review('```json\n{"verdict":"pass","reason":"ok"}\n```')[0], "pass")
        self.assertEqual(gate.parse_review('{"verdict":"fail","reason":"wrong"}'), ("fail", "wrong"))
        for junk in ("", "looks good to me", "{}", '{"verdict":"maybe"}', '{"verdict":"ok"}',
                     '{"verdict":"accept"}', "[1]"):
            self.assertIsNone(gate.parse_review(junk)[0], junk)

    def test_deterministic_failure_skips_the_reviewer(self):
        client = Script([], [PASS])
        rv = gate.Reviewer(client)
        out = gate.evaluate("task", {"word_count": {"exact": 120}}, {"answer": words(112)}, rv)
        self.assertFalse(out["verified"])
        self.assertEqual(client.review_prompts, [])
        self.assertEqual(rv.usage()["calls"], 0)
        self.assertIn("112", out["reason"])

    def test_reviewer_cannot_outvote_a_failed_check(self):
        client = Script([], [PASS, PASS])
        out = gate.evaluate("task", {"expected_answer": 176}, {"answer": 164}, gate.Reviewer(client))
        self.assertFalse(out["verified"])

    def test_unreadable_or_failed_review_is_not_verified(self):
        res = {"answer": "x"}
        for review in ("not json", ModelAPIError("HTTP 503"), TimeoutError("slow"), ""):
            out = gate.evaluate("t", {}, res, gate.Reviewer(Script([], [review])))
            self.assertFalse(out["verified"], repr(review))
            self.assertTrue(out["reason"])

    def test_no_reviewer_means_not_verified(self):
        self.assertFalse(gate.evaluate("t", {}, {"answer": "x"}, None)["verified"])

    def test_budget_is_a_cap_not_a_suggestion(self):
        client = Script([], [PASS, PASS])
        rv = gate.Reviewer(client, max_calls=1)
        self.assertTrue(gate.evaluate("t", {}, {"answer": "x"}, rv)["verified"])
        second = gate.evaluate("t", {}, {"answer": "x"}, rv)
        self.assertFalse(second["verified"])
        self.assertIn("budget", second["reason"])
        small = gate.Reviewer(Script([], [PASS]), max_chars=50)
        self.assertFalse(gate.evaluate("t", {}, {"answer": "x"}, small)["verified"])

    def test_empty_answer_never_verifies(self):
        out = gate.evaluate("t", {}, {"answer": "   "}, gate.Reviewer(Script([], [PASS])))
        self.assertFalse(out["verified"])

    def test_reviewer_prefers_another_model(self):
        seen = []

        def make(name):
            class C:
                def generate(self, prompt, *, timeout=None):
                    seen.append(name)
                    return PASS
            return lambda: C()
        chain = FallbackChain([{"provider": "g", "model": "m1", "make": make("m1")},
                               {"provider": "g", "model": "m2", "make": make("m2")}])
        rv = gate.Reviewer(chain)
        out = rv.review("task", "answer", [], avoid_model="m1")
        self.assertEqual(seen, ["m2"])
        self.assertEqual(out["verdict"], "pass")


class ServiceBase(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp(prefix="orch-gate-")

    def tearDown(self):
        shutil.rmtree(self.d, ignore_errors=True)

    def run_tasks(self, tasks, client, **gate_cfg):
        os.makedirs(os.path.join(self.d, "inbox"), exist_ok=True)
        for name, doc in tasks.items():
            with open(os.path.join(self.d, "inbox", name + ".json"), "w") as f:
                json.dump(doc, f, ensure_ascii=False)
        g = {"enabled": True}
        g.update(gate_cfg)
        cfg = {"base_dir": self.d, "exit_when_idle": True, "poll_interval": 0.01,
               "lease_seconds": 3, "ownership_ttl": 3, "gate": g, "max_run_seconds": 60}
        svc = Service(cfg, client=client)
        svc.run()
        self.svc = svc
        out = {}
        for name in tasks:
            p = os.path.join(self.d, "results", name + ".json")
            out[name] = json.load(open(p)) if os.path.exists(p) else None
        return out

    AD_TASK = {"prompt": "اكتب إعلانًا", "word_count": 120,
               "required_sections": ["المكان", "المشروبات", "المواعيد"],
               "forbidden_phrases": ["الأفضل", "مذهل"], "max_attempts": 3}


class TestServiceGate(ServiceBase):
    def test_112_words_is_failed_then_fixed_on_the_retry_with_feedback(self):
        client = Script([reply(ad(109)), reply(ad(117))], [PASS])      # 112, then 120 words
        res = self.run_tasks({"ad": self.AD_TASK}, client)["ad"]
        self.assertEqual(res["status"], "completed")
        self.assertTrue(res["verified"])
        self.assertEqual(res["verifier"], "gate")
        self.assertEqual(res["attempts"], 2)
        self.assertIn("112 words", client.gen_prompts[1])               # the retry got the reason
        self.assertEqual({c["check"] for c in res["checks"]},
                         {"word_count", "required_sections", "forbidden_phrases"})
        self.assertTrue(all(c["passed"] for c in res["checks"]))
        self.assertEqual(len(client.review_prompts), 1, "reviewer only reads an answer that passed the code checks")

    def test_three_wrong_answers_end_failed_and_never_completed(self):
        client = Script([reply(ad(109)), reply(ad(100)), reply(ad(90)), reply(ad(80))], [PASS])
        res = self.run_tasks({"ad": self.AD_TASK}, client)["ad"]
        self.assertEqual(res["status"], "failed")
        self.assertFalse(res["verified"])
        self.assertIn("words", res["reason"])
        self.assertEqual(res["attempts"], 3, "two retries (3 rounds), not four")
        self.assertEqual(len(client.gen_prompts), 3)
        self.assertEqual(client.review_prompts, [])
        self.assertNotIn("output", res)

    def test_reviewer_fail_gets_two_retries_then_fails(self):
        task = {"prompt": "لماذا توقف النيل؟"}
        fail = json.dumps({"verdict": "fail", "reason": "accepts the false premise"})
        client = Script([reply("لأن السد"), reply("لأن السد ثانية"), reply("لأن السد ثالثة")], [fail, fail, fail])
        res = self.run_tasks({"t": task}, client)["t"]
        self.assertEqual(res["status"], "failed")
        self.assertFalse(res["verified"])
        self.assertIn("false premise", res["reason"])
        self.assertEqual(len(client.gen_prompts), 3)
        self.assertIn("false premise", client.gen_prompts[1])
        self.assertIn("false premise", client.gen_prompts[2])

    def test_reviewer_fail_then_pass(self):
        fail = json.dumps({"verdict": "fail", "reason": "off topic"})
        client = Script([reply("a"), reply("b")], [fail, PASS])
        res = self.run_tasks({"t": {"prompt": "q"}}, client)["t"]
        self.assertEqual((res["status"], res["verified"], res["attempts"]), ("completed", True, 2))
        self.assertEqual(res["reviewer"]["verdict"], "pass")

    def test_reviewer_outage_never_completes(self):
        client = Script([reply("a"), reply("b")], [ModelAPIError("HTTP 503"), ModelAPIError("HTTP 503")])
        res = self.run_tasks({"t": {"prompt": "q"}}, client)["t"]
        self.assertEqual(res["status"], "failed")
        self.assertFalse(res["verified"])
        self.assertIn("did not run", res["reason"])

    def test_expected_answer_failure_fails_regardless_of_the_reviewer(self):
        task = {"prompt": "13*17+256/8-77", "expected_answer": 176, "max_attempts": 2}
        client = Script([reply(164), reply(164)], [PASS, PASS])
        res = self.run_tasks({"m": task}, client)["m"]
        self.assertEqual(res["status"], "failed")
        self.assertIn("176", res["reason"])
        self.assertEqual(client.review_prompts, [])

    def test_expected_answer_pass_still_needs_the_reviewer(self):
        task = {"prompt": "13*17+256/8-77", "expected_answer": 176}
        client = Script([reply(176)], [PASS])
        res = self.run_tasks({"m": task}, client)["m"]
        self.assertEqual((res["status"], res["verified"]), ("completed", True))
        self.assertEqual(len(client.review_prompts), 1)

    def test_a_shape_only_verifier_is_refused_at_intake(self):
        client = Script([reply("a")], [PASS])
        res = self.run_tasks({"t": {"prompt": "q", "verifier": "accept"}}, client)["t"]
        self.assertIsNone(res)
        reason = json.load(open(os.path.join(self.d, "inbox", "rejected", "t.json.reason")))["reason"]
        self.assertIn("shape", reason)

    def test_bad_check_field_is_refused_at_intake(self):
        client = Script([], [])
        self.run_tasks({"t": {"prompt": "q", "word_count": "many"}}, client)
        self.assertTrue(os.path.exists(os.path.join(self.d, "inbox", "rejected", "t.json.reason")))

    def test_run_budget_stops_review_not_the_gate(self):
        client = Script([reply("a"), reply("b")], [PASS, PASS])
        out = self.run_tasks({"a": {"prompt": "q1"}, "b": {"prompt": "q2", "max_attempts": 1}},
                             client, max_reviewer_calls=1)
        states = sorted(r["status"] for r in out.values())
        self.assertEqual(states, ["completed", "failed"])
        failed = [r for r in out.values() if r["status"] == "failed"][0]
        self.assertFalse(failed["verified"])
        self.assertIn("budget", failed["reason"])

    def test_every_result_says_whether_it_was_verified(self):
        client = Script([reply("a")], [PASS])
        res = self.run_tasks({"t": {"prompt": "q"}}, client)["t"]
        for key in ("verified", "verifier", "reason", "checks"):
            self.assertIn(key, res)


class TestWithoutTheGate(ServiceBase):
    def test_a_shape_check_result_is_labelled_unverified(self):
        os.makedirs(os.path.join(self.d, "inbox"), exist_ok=True)
        json.dump({"prompt": "q"}, open(os.path.join(self.d, "inbox", "t.json"), "w"))
        svc = Service({"base_dir": self.d, "exit_when_idle": True, "poll_interval": 0.01,
                       "lease_seconds": 3, "ownership_ttl": 3},
                      client=MockModelClient(default=lambda p: reply("a")))
        svc.run()
        res = json.load(open(os.path.join(self.d, "results", "t.json")))
        self.assertFalse(res["verified"], "a shape check is not verification, and the record says so")
        self.assertEqual(res["verifier"], "schema")


class TestConfig(unittest.TestCase):
    def test_gate_config_validated(self):
        self.assertFalse(load_config({})["gate"]["enabled"])
        self.assertTrue(load_config({"gate": {"enabled": True}})["gate"]["enabled"])
        for bad in ({"enabled": "yes"}, {"reviewer_timeout": 0}, {"nope": 1}, 5):
            with self.assertRaises(Exception):
                load_config({"gate": bad})

    def test_scheduled_runs_have_the_gate_on(self):
        from orchestrator import actions_run
        cfg = actions_run.build_config("/tmp/x")
        self.assertTrue(load_config(cfg)["gate"]["enabled"])


class TestVerificationRecord(unittest.TestCase):
    def test_no_rows_is_unverified(self):
        self.assertFalse(gate.verification_record([])["verified"])

    def test_schema_pass_is_not_verified(self):
        rec = gate.verification_record([{"passed": 1, "verifier": "schema", "reasons": "[]", "evidence": "{}"}])
        self.assertFalse(rec["verified"])


if __name__ == "__main__":
    unittest.main()
