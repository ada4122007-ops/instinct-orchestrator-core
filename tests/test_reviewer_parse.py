"""Stage 8: the reviewer must return a structured verdict; one repair call; counted paths."""
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from orchestrator import github_runner as gr  # noqa: E402
from orchestrator.agent import ModelWorker, lenient_verdict  # noqa: E402
from orchestrator.modelclient import GeminiModelClient, MockModelClient, ModelAPIError  # noqa: E402
from orchestrator.pipeline import Pipeline  # noqa: E402
from orchestrator.roles import REVIEW_PATHS, REVIEWER, interpret_review  # noqa: E402
from tests.test_github_runner import FakeAPI, env  # noqa: E402


def plan(*t):
    return json.dumps({"answer": {"steps": [{"id": "s%d" % (i + 1), "task": x} for i, x in enumerate(t)]}})


def w(t):
    return json.dumps({"answer": t})


ACCEPT_BARE = json.dumps({"verdict": "accept", "defects": []})
ACCEPT_WRAPPED = json.dumps({"answer": {"verdict": "accept"}})


def reject_bare(quote, reason="the value is wrong"):
    return json.dumps({"verdict": "reject", "defects": [{"code": "wrong_result", "quote": quote, "reason": reason}]})


def P(c, **kw):
    kw.setdefault("retry_base", 0.01)
    return Pipeline(c, **kw)


class TestLenientVerdict(unittest.TestCase):
    def test_shapes_that_parse(self):
        v = {"verdict": "accept", "defects": []}
        for text in (json.dumps(v), json.dumps({"answer": v}), "```json\n%s\n```" % json.dumps(v),
                     "Here is my review: %s Thanks." % json.dumps(v),
                     json.dumps({"answer": json.dumps(v)}), "  \n" + json.dumps(v)):
            ans, ok = lenient_verdict(text)
            self.assertTrue(ok, text)
            self.assertEqual(ans["verdict"], "accept")

    def test_shapes_that_do_not_parse(self):
        for text in ("", "I think it is fine.", "{}", json.dumps({"verdict": "maybe"}),
                     json.dumps({"answer": "accept"}), json.dumps({"answer": {"verdict": "yes"}}),
                     "[1, 2]", "{not json", None, 5):
            ans, ok = lenient_verdict(text)
            self.assertFalse(ok, text)
            self.assertIsNone(ans)

    def test_worker_lenient_mode_never_raises_on_shape(self):
        r = ModelWorker(MockModelClient("totally not json")).run({"prompt": "p", "lenient_reply": True})
        self.assertFalse(r["parsed"])
        self.assertEqual(r["raw_text"], "totally not json")
        r = ModelWorker(MockModelClient(ACCEPT_BARE)).run({"prompt": "p", "lenient_reply": True})
        self.assertTrue(r["parsed"])
        # strict mode still refuses a bare verdict. The mock carries two replies because a
        # wrong-shape object now costs one repair call before the refusal (see
        # tests/test_p3_model_repair.py); the refusal itself is unchanged.
        from orchestrator.modelclient import MalformedModelOutput
        with self.assertRaises(MalformedModelOutput):
            ModelWorker(MockModelClient(ACCEPT_BARE, ACCEPT_BARE)).run({"prompt": "p"})


class TestReviewPaths(unittest.TestCase):
    def setUp(self):
        self.before = dict(REVIEW_PATHS)

    def delta(self, k):
        return REVIEW_PATHS[k] - self.before.get(k, 0)

    def test_bare_verdict_parses_on_first_call_no_repair(self):
        c = MockModelClient(plan("a"), w("42"), ACCEPT_BARE)
        r = P(c).run("x")
        self.assertEqual(r["status"], "completed")
        self.assertEqual(r["reviews"][0]["parse_path"], "first")
        self.assertEqual(r["model_calls"], 3)
        self.assertEqual(self.delta("first"), 1)

    def test_wrapped_verdict_parses_on_first_call(self):
        r = P(MockModelClient(plan("a"), w("42"), ACCEPT_WRAPPED)).run("x")
        self.assertEqual(r["reviews"][0]["parse_path"], "first")

    def test_repair_succeeds_after_prose(self):
        prose = "The answer looks right to me, so I would approve it."
        c = MockModelClient(plan("a"), w("42"), prose, ACCEPT_BARE)
        r = P(c).run("x")
        self.assertEqual(r["status"], "completed")
        self.assertEqual(r["reviews"][0]["parse_path"], "repair")
        self.assertEqual(r["model_calls"], 4)
        repair_prompt = c.calls[3]["prompt"]
        self.assertIn("YOUR PREVIOUS REPLY", repair_prompt)
        self.assertIn(prose, repair_prompt)              # the invalid output goes back
        self.assertIn('"verdict"', repair_prompt)         # and the required shape
        self.assertIn("EXAMPLE", repair_prompt)
        self.assertEqual(self.delta("repair"), 1)

    def test_exactly_one_repair_then_unstructured_is_not_accepted(self):
        # Audit defect 4: one repair call, and if the verdict still cannot be read the
        # answer is not verified and is not published.
        c = MockModelClient(plan("a"), w("42"), "nope", "still nope", "never used")
        r = P(c).run("x")
        self.assertEqual(r["status"], "failed")
        self.assertEqual(r["failure_kind"], "review_unverified")
        self.assertEqual(r["reviews"][0]["parse_path"], "unstructured")
        self.assertIn("nothing was checked", r["reviews"][0]["reasons"][0])
        self.assertEqual(r["model_calls"], 4)             # plan, step, review, ONE repair
        self.assertEqual(len(c.calls), 4)
        self.assertEqual(self.delta("unstructured"), 1)

    def test_unknown_verdict_word_is_repaired_once(self):
        bad = json.dumps({"verdict": "maybe"})
        r = P(MockModelClient(plan("a"), w("42"), bad, bad)).run("x")
        self.assertEqual(r["reviews"][0]["parse_path"], "unstructured")
        self.assertEqual(r["model_calls"], 4)

    def test_repair_can_produce_a_real_rejection_that_still_counts(self):
        c = MockModelClient(plan("a"), w("48"), "garbage", reject_bare("48", "6*7 is 42"),
                            w("42"), ACCEPT_BARE)
        r = P(c).run("6 times 7")
        self.assertEqual(r["status"], "completed", r)
        self.assertEqual(r["answer"], "42")
        self.assertEqual([x["verdict"] for x in r["reviews"]], ["reject", "accept"])
        self.assertEqual(r["reviews"][0]["parse_path"], "repair")
        self.assertEqual(r["reviews"][0]["defects"][0]["quote"], "48")

    def test_first_call_rejection_with_real_defect_fails_after_two_rejections(self):
        c = MockModelClient(plan("a"), w("48"), reject_bare("48"), w("49"), reject_bare("49"))
        r = P(c).run("x")
        self.assertEqual(r["failure_kind"], "review_rejected")
        self.assertEqual([x["parse_path"] for x in r["reviews"]], ["first", "first"])

    def test_stage6_rule_kept_unquoted_rejection_is_still_accepted(self):
        c = MockModelClient(plan("a"), w("42"), reject_bare("something not in the answer"))
        r = P(c).run("x")
        self.assertEqual(r["status"], "completed")
        self.assertEqual(r["reviews"][0]["parse_path"], "first")     # structured, but not a valid defect
        self.assertIn("treated as accept", r["reviews"][0]["note"])

    def test_api_error_on_repair_fails_instead_of_silently_accepting(self):
        c = MockModelClient(plan("a"), w("42"), "garbage", ModelAPIError("503"), ModelAPIError("503"))
        r = P(c, max_attempts=2).run("x")
        self.assertEqual(r["status"], "failed")
        self.assertEqual(r["failed_stage"], "reviewer")
        self.assertEqual(r["failure_kind"], "retryable")

    def test_repair_calls_count_against_call_cap(self):
        c = MockModelClient(plan("a"), w("42"), "garbage", ACCEPT_BARE)
        r = P(c, max_calls=3).run("x")
        self.assertEqual(r["failure_kind"], "limit_exceeded")

    def test_reviewer_prompt_has_exact_shape_and_worked_examples(self):
        p = REVIEWER.prompt("body")
        self.assertIn("ONE JSON object", p)
        self.assertIn('"verdict": "reject"', p)
        self.assertIn("EXAMPLE, correct answer", p)
        self.assertIn("EXAMPLE, wrong answer", p)
        self.assertIn("Do NOT reject for formatting", p)

    def test_worked_examples_themselves_pass_interpret_review(self):
        self.assertEqual(interpret_review(json.loads(ACCEPT_BARE), "42")["verdict"], "accept")
        self.assertEqual(interpret_review(json.loads(reject_bare("48")), "the final answer is 48")["verdict"], "reject")

    def test_client_requests_json_mime_type(self):
        seen = {}

        class R:
            def read(self):
                return json.dumps({"candidates": [{"content": {"parts": [{"text": "{}"}]}}]}).encode()

        def opener(req, timeout=None):
            seen["body"] = json.loads(req.data)
            return R()
        GeminiModelClient(api_key="k", opener=opener).generate("p")
        self.assertEqual(seen["body"]["generationConfig"]["responseMimeType"], "application/json")


class TestRunnerReporting(unittest.TestCase):
    def go(self, api, c):
        lines = []
        rc = gr.run(env(), api=api, client=c, out=lines.append)
        return rc, "\n".join(lines)

    def test_comment_and_log_show_parse_path(self):
        api = FakeAPI()
        api.add(1, labels=("pipeline",))
        api.add(2, labels=("pipeline",))
        c = MockModelClient(plan("a"), w("42"), "garbage", ACCEPT_BARE,       # issue 1: repaired
                            plan("a"), w("43"), ACCEPT_BARE)                  # issue 2: first call
        rc, log = self.go(api, c)
        self.assertEqual(rc, 0, log)
        self.assertIn("review 1: **accept** [verdict parsed: after repair call]", api.comments_by[1][0]["body"])
        self.assertIn("review 1: **accept** [verdict parsed: first call]", api.comments_by[2][0]["body"])
        self.assertIn("reviewer verdict parse paths this run: first=1 repair=1 unstructured=0", log)
        self.assertIn("reviewer verdict parse: repair", log)

    def test_unstructured_is_flagged_in_the_comment(self):
        api = FakeAPI()
        api.add(1, labels=("pipeline",))
        c = MockModelClient(plan("a"), w("42"), "x", "y")
        self.go(api, c)
        self.assertIn("NOT PARSED, not accepted", api.comments_by[1][0]["body"])


if __name__ == "__main__":
    unittest.main()
