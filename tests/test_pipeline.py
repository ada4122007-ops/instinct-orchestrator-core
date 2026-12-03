"""Pipeline tests. Offline, mock client only."""
import json
import os
import sys
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from orchestrator.pipeline import Pipeline  # noqa: E402
from orchestrator.modelclient import MockModelClient, ModelAPIError, ModelAuthError  # noqa: E402
from orchestrator import github_runner as gr  # noqa: E402
from tests.test_github_runner import FakeAPI, env, good  # noqa: E402


def plan(*tasks):
    return json.dumps({"answer": {"steps": [{"id": "s%d" % (i + 1), "task": t} for i, t in enumerate(tasks)]}})


def w(text):
    return json.dumps({"answer": text})


def accept():
    return json.dumps({"answer": {"verdict": "accept", "reasons": []}})


def accept_v():
    return json.dumps({"answer": {"verdict": "accept"}})


def reject(quote, reason="the value is wrong", code="wrong_result"):
    return json.dumps({"answer": {"verdict": "reject",
                                  "defects": [{"code": code, "quote": quote, "reason": reason}]}})


def P(client, **kw):
    kw.setdefault("retry_base", 0.01)
    return Pipeline(client, **kw)


class TestPipeline(unittest.TestCase):
    def test_happy_path(self):
        c = MockModelClient(plan("a", "b"), w("one"), w("final"), accept())
        r = P(c).run("do it")
        self.assertEqual(r["status"], "completed", r)
        self.assertEqual(r["answer"], "final")
        self.assertEqual(r["model_calls"], 4)
        self.assertEqual([s["status"] for s in r["steps"]], ["completed", "completed"])
        self.assertTrue(all(s["verification"]["passed"] for s in r["steps"]))
        # step 2 saw step 1's result; roles are named in prompts
        self.assertIn("one", c.calls[2]["prompt"])
        self.assertIn("ROLE: planner", c.calls[0]["prompt"])
        self.assertIn("ROLE: reviewer", c.calls[3]["prompt"])

    def test_planner_invalid_json(self):
        c = MockModelClient("not json", "still not json")
        r = P(c, max_attempts=2).run("x")
        self.assertEqual(r["status"], "failed")
        self.assertEqual(r["failed_stage"], "planner")
        self.assertIn(r["failure_kind"], ("malformed_output", "verification_failed", "retryable"))
        self.assertEqual(r["steps"], [])
        self.assertEqual(r["model_calls"], 2)

    def test_planner_bad_plan_shape(self):
        for bad in (json.dumps({"answer": {"steps": []}}),
                    json.dumps({"answer": {"steps": [{"id": "s1"}]}}),
                    json.dumps({"answer": "just text"})):
            r = P(MockModelClient(bad, bad), max_attempts=2).run("x")
            self.assertEqual(r["status"], "failed", bad)
            self.assertEqual(r["failed_stage"], "planner")
            self.assertFalse(r["planner"]["verification"]["passed"])

    def test_step_fails_permanent(self):
        c = MockModelClient(plan("a", "b"), ModelAuthError("bad key"))
        r = P(c).run("x")
        self.assertEqual(r["status"], "failed")
        self.assertEqual(r["failed_stage"], "step:s1")
        self.assertEqual(r["failure_kind"], "permanent")
        self.assertEqual(len(r["steps"]), 1)
        self.assertEqual(r["steps"][0]["status"], "failed")
        self.assertEqual(r["model_calls"], 2)  # no reviewer, no step 2

    def test_step_fails_verification_then_pipeline_fails(self):
        bad = json.dumps({"answer": "  "})
        c = MockModelClient(plan("a"), bad, bad)
        r = P(c, max_attempts=2).run("x")
        self.assertEqual(r["status"], "failed")
        self.assertEqual(r["failed_stage"], "step:s1")
        self.assertFalse(r["steps"][0]["verification"]["passed"])

    def test_step_retried_after_transient_error(self):
        c = MockModelClient(plan("a"), ModelAPIError("503", retryable=True) if False else ModelAPIError("503"),
                            w("ok"), accept())
        r = P(c, max_attempts=2).run("x")
        self.assertEqual(r["status"], "completed", r)
        self.assertEqual(r["steps"][0]["attempts"], 2)
        self.assertEqual(r["model_calls"], 4)

    def test_reviewer_rejects_once_with_real_defect_then_accepts(self):
        c = MockModelClient(plan("a", "b"), w("one"), w("draft answer"), reject("draft answer", "too vague"),
                            w("better"), accept())
        r = P(c).run("x")
        self.assertEqual(r["status"], "completed", r)
        self.assertEqual(r["answer"], "better")
        self.assertEqual([v["verdict"] for v in r["reviews"]], ["reject", "accept"])
        self.assertEqual(r["model_calls"], 6)
        self.assertIn("too vague", c.calls[4]["prompt"])      # retry saw the defect
        self.assertEqual(len(r["steps"]), 3)
        self.assertIn("retry after review", r["steps"][2]["id"])
        self.assertEqual(r["reviews"][0]["defects"][0]["code"], "wrong_result")

    def test_reviewer_rejects_twice_with_real_defects(self):
        c = MockModelClient(plan("a"), w("draft"), reject("draft", "wrong"), w("again"),
                            reject("again", "still wrong"))
        r = P(c).run("x")
        self.assertEqual(r["status"], "failed")
        self.assertEqual(r["failure_kind"], "review_rejected")
        self.assertIsNone(r["answer"])
        self.assertEqual(r["model_calls"], 5)
        self.assertEqual(len(r["reviews"]), 2)
        self.assertIn("still wrong", r["error"])

    def test_issue2_correct_steps_self_contradicting_reviewer_is_accepted(self):
        """Exact fault: steps were right (391, 551, 942); the reviewer rejected, said it would
        accept in the same message, then complained about a raw integer instead of JSON."""
        contradict = json.dumps({"answer": {"verdict": "reject", "defects": [
            {"code": "wrong_result", "quote": "942", "reason": "942 is wrong. Actually, on reflection I would accept it."}]}})
        fmt = json.dumps({"answer": {"verdict": "reject", "defects": [
            {"code": "contradicts_request", "quote": "942", "reason": "The answer is a raw integer rather than JSON."}]}})
        for rv in (contradict, fmt):
            c = MockModelClient(plan("17*23", "29*19", "391+551"), w("391"), w("551"), w("942"), rv)
            r = P(c).run("Compute 17*23, 29*19 and their sum")
            self.assertEqual(r["status"], "completed", r)
            self.assertEqual(r["answer"], "942")
            self.assertEqual(r["model_calls"], 5)             # no re-run of the step
            self.assertEqual(r["reviews"][0]["verdict"], "accept")
            self.assertTrue(r["reviews"][0]["note"])

    def test_rejection_without_quote_in_answer_is_accepted(self):
        c = MockModelClient(plan("a"), w("942"), reject("a sentence that is not in the answer"))
        r = P(c).run("x")
        self.assertEqual(r["status"], "completed")
        self.assertIn("treated as accept", r["reviews"][0]["note"])

    def test_unknown_defect_code_and_empty_defects_are_accepted(self):
        for rv in (reject("942", "bad", code="style"),
                   json.dumps({"answer": {"verdict": "reject", "defects": []}}),
                   json.dumps({"answer": {"verdict": "reject", "reasons": ["no"]}})):
            r = P(MockModelClient(plan("a"), w("942"), rv)).run("x")
            self.assertEqual(r["status"], "completed", rv)

    def test_unparseable_reviewer_output_is_not_accepted(self):
        # Audit defect 4: this used to publish the answer as verified even though the
        # reviewer's verdict could not be read. Nothing was checked, so nothing is
        # published: the pipeline fails and the issue stays open.
        for bad in ("not json at all", json.dumps({"answer": "maybe"}), json.dumps({"answer": {"verdict": "maybe"}})):
            r = P(MockModelClient(plan("a"), w("good"), bad, bad), max_attempts=2).run("x")
            self.assertEqual(r["status"], "failed", (bad, r))
            self.assertEqual(r["failure_kind"], "review_unverified")
            self.assertIsNone(r.get("answer"))
            self.assertEqual(r["reviews"][0]["verdict"], "unverified")

    def test_reviewer_api_failure_is_not_silently_accepted(self):
        c = MockModelClient(plan("a"), w("good"), ModelAuthError("bad key"))
        r = P(c).run("x")
        self.assertEqual(r["status"], "failed")
        self.assertEqual(r["failed_stage"], "reviewer")

    def test_formatting_is_normalized_not_rejected(self):
        c = MockModelClient(plan("a"), w("```\n942   \n```"), accept())
        r = P(c).run("x")
        self.assertEqual(r["answer"], "942")

    def test_numeric_step_answer_accepted(self):
        c = MockModelClient(plan("a"), json.dumps({"answer": 942}), accept())
        r = P(c).run("x")
        self.assertEqual(r["status"], "completed", r)
        self.assertEqual(r["answer"], "942")

    def test_separate_reviewer_client(self):
        main = MockModelClient(plan("a", "b"), w("one"), w("two"))
        rev = MockModelClient(accept())
        r = P(main, reviewer_client=rev).run("x")
        self.assertEqual(r["status"], "completed", r)
        self.assertEqual(len(main.calls), 3)
        self.assertEqual(len(rev.calls), 1)
        self.assertIn("ROLE: reviewer", rev.calls[0]["prompt"])
        self.assertEqual(r["model_calls"], 4)                  # one shared budget

    def test_separate_reviewer_counts_against_call_cap(self):
        main = MockModelClient(plan("a"), w("one"))
        rev = MockModelClient(accept())
        r = P(main, reviewer_client=rev, max_calls=2).run("x")
        self.assertEqual(r["failure_kind"], "limit_exceeded")
        self.assertEqual(rev.calls, [])

    def test_step_cap_enforced(self):
        c = MockModelClient(plan("1", "2", "3", "4"), plan("1", "2", "3", "4"))
        r = P(c, max_steps=3, max_attempts=2).run("x")
        self.assertEqual(r["status"], "failed")
        self.assertEqual(r["failed_stage"], "planner")
        self.assertIn("limit is 3", json.dumps(r["planner"]["verification"]))
        self.assertEqual(r["steps"], [])
        self.assertIn("at most 3 steps", c.calls[0]["prompt"])

    def test_step_cap_validated(self):
        with self.assertRaises(ValueError):
            Pipeline(good(), max_steps=0)
        with self.assertRaises(ValueError):
            Pipeline(good(), max_steps=99)

    def test_call_cap_enforced(self):
        c = MockModelClient(plan("a", "b"), w("one"), w("two"), accept())
        r = P(c, max_calls=2).run("x")
        self.assertEqual(r["status"], "failed")
        self.assertEqual(r["failure_kind"], "limit_exceeded")
        self.assertIn("model_calls", r["error"])
        self.assertEqual(r["model_calls"], 2)
        self.assertEqual(len(c.calls), 2)

    def test_time_cap_enforced(self):
        def slow(prompt):
            time.sleep(0.4)
            if "ROLE: planner" in prompt:
                return plan("a", "b", "c")
            return accept() if "ROLE: reviewer" in prompt else w("x")
        c = MockModelClient(default=slow)
        t0 = time.monotonic()
        r = P(c, max_seconds=0.5).run("x")
        self.assertEqual(r["status"], "failed", r)
        self.assertEqual(r["failure_kind"], "limit_exceeded")
        self.assertIn("time", r["error"])
        self.assertLess(time.monotonic() - t0, 5)
        self.assertLessEqual(r["model_calls"], 3)

    def test_empty_request(self):
        r = P(good()).run("   ")
        self.assertEqual(r["failure_kind"], "invalid_input")
        self.assertEqual(r["model_calls"], 0)


class TestRunnerModes(unittest.TestCase):
    def go(self, api, client, **kw):
        lines = []
        rc = gr.run(env(**kw), api=api, client=client, out=lines.append)
        self.log = "\n".join(lines)
        return rc

    def test_single_call_path_unchanged(self):
        api = FakeAPI()
        api.add(1, labels=("task",))
        c = good("42")
        self.assertEqual(self.go(api, c), 0, self.log)
        self.assertEqual(len(c.calls), 1)
        body = api.comments_by[1][0]["body"]
        self.assertIn("**Answer** (verified)", body)
        self.assertNotIn("pipeline", body.lower())
        self.assertEqual(api.issues[1]["state"], "closed")

    def test_pipeline_label_runs_pipeline_and_comment_shows_steps(self):
        for label in ("pipeline", "deep"):
            api = FakeAPI()
            api.add(7, labels=(label,))
            c = MockModelClient(plan("a", "b"), w("one"), w("final"), accept())
            self.assertEqual(self.go(api, c), 0, self.log)
            body = api.comments_by[7][0]["body"]
            self.assertIn("status=completed", body)
            self.assertIn("Mode: pipeline", body)
            self.assertIn("planner: completed", body)
            self.assertIn("step 1 `s1`", body)
            self.assertIn("step 2 `s2`", body)
            self.assertIn("verifier `role:worker` passed", body)
            self.assertIn("review 1: **accept**", body)
            self.assertIn("model calls 4", body)
            self.assertIn("final", body)
            self.assertEqual(api.issues[7]["state"], "closed")

    def test_mixed_issues_each_get_their_mode(self):
        api = FakeAPI()
        api.add(1, labels=("task",))
        api.add(2, labels=("pipeline",))
        c = MockModelClient(
            default=lambda p: (plan("only") if "ROLE: planner" in p else
                               accept() if "ROLE: reviewer" in p else w("ans")))
        self.assertEqual(self.go(api, c), 0, self.log)
        self.assertNotIn("Mode: pipeline", api.comments_by[1][0]["body"])
        self.assertIn("Mode: pipeline", api.comments_by[2][0]["body"])
        self.assertTrue(all(i["state"] == "closed" for i in api.issues.values()))

    def test_both_labels_prefers_pipeline_and_is_listed_once(self):
        api = FakeAPI()
        api.add(3, labels=("task", "deep"))
        c = MockModelClient(plan("a"), w("x"), accept())
        self.assertEqual(self.go(api, c), 0, self.log)
        self.assertEqual(len(api.comments_by[3]), 1)
        self.assertIn("Mode: pipeline", api.comments_by[3][0]["body"])

    def test_pipeline_failure_comment_shows_kind_and_steps_and_stays_open(self):
        api = FakeAPI()
        api.add(4, labels=("pipeline",))
        c = MockModelClient(plan("a", "b"), w("one"), ModelAuthError("nope"))
        # the only issue failed, so the run is red (a total failure is not green)
        self.assertEqual(self.go(api, c), 1, self.log)
        body = api.comments_by[4][0]["body"]
        self.assertIn("status=failed", body)
        self.assertIn("failure_kind: `permanent` (terminal)", body)
        self.assertIn("failed at: `step:s2`", body)
        self.assertIn("step 1 `s1`", body)
        self.assertIn("verifier `role:worker` passed", body)
        self.assertEqual(api.issues[4]["state"], "open")

    def test_pipeline_rejected_twice_comment(self):
        api = FakeAPI()
        api.add(5, labels=("pipeline",))
        c = MockModelClient(plan("a"), w("d"), reject("d", "bad"), w("e"), reject("e", "worse"))
        self.assertEqual(self.go(api, c), 1, self.log)   # nothing answered: red
        body = api.comments_by[5][0]["body"]
        self.assertIn("review_rejected", body)
        self.assertIn("Terminal failure", body)
        self.assertIn("class=terminal attempt=1", body)
        self.assertIn("review 2: **reject**", body)
        self.assertEqual(api.issues[5]["state"], "open")

    def test_pipeline_mentions_neutralized(self):
        api = FakeAPI()
        api.add(6, labels=("pipeline",))
        c = MockModelClient(plan("ping @someone"), w("hi @team"), accept())
        self.go(api, c)
        body = api.comments_by[6][0]["body"]
        self.assertNotIn("@team", body)
        self.assertNotIn("@someone", body)

    def test_already_answered_pipeline_issue_not_rerun(self):
        api = FakeAPI()
        api.add(8, labels=("pipeline",), comments=(gr.marker(8, "completed"),))
        c = MockModelClient()
        self.assertEqual(self.go(api, c), 0, self.log)
        self.assertEqual(c.calls, [])
        self.assertEqual(api.issues[8]["state"], "closed")

    def test_untrusted_author_pipeline_issue_skipped(self):
        api = FakeAPI()
        api.add(9, labels=("pipeline",), assoc="NONE")
        c = MockModelClient()
        self.go(api, c)
        self.assertEqual(c.calls, [])
        self.assertEqual(api.comments_by[9], [])


class TestRetries(unittest.TestCase):
    def go(self, api, client, **kw):
        lines = []
        rc = gr.run(env(**kw), api=api, client=client, out=lines.append)
        self.log = "\n".join(lines)
        return rc

    def test_503_then_success_across_two_runs_pipeline(self):
        api = FakeAPI()
        api.add(2, labels=("pipeline",))
        down = MockModelClient(ModelAPIError("HTTP 503"), ModelAPIError("HTTP 503"))
        self.assertEqual(self.go(api, down), 1, self.log)   # the only issue failed: red
        self.assertEqual(len(api.comments_by[2]), 1)
        b1 = api.comments_by[2][0]["body"]
        self.assertIn("status=failed class=retryable attempt=1", b1)
        self.assertIn("Temporary failure", b1)
        self.assertIn("attempt 1 of 3", b1)
        self.assertIn("retried", b1)
        self.assertEqual(api.issues[2]["state"], "open")
        up = MockModelClient(plan("a"), w("942"), accept())
        self.assertEqual(self.go(api, up), 0, self.log)
        self.assertIn("retrying after 1 temporary failure", self.log)
        self.assertEqual(len(api.comments_by[2]), 2)
        self.assertIn("status=completed", api.comments_by[2][1]["body"])
        self.assertEqual(api.issues[2]["state"], "closed")
        # and a third run does nothing
        c = MockModelClient()
        self.go(api, c)
        self.assertEqual(c.calls, [])

    def test_503_then_success_single_call_path(self):
        api = FakeAPI()
        api.add(1)
        # the only issue failed this run, so the run is red; the issue stays open
        self.assertEqual(self.go(api, MockModelClient(ModelAPIError("503"), ModelAPIError("503"))), 1, self.log)
        self.assertIn("class=retryable attempt=1", api.comments_by[1][0]["body"])
        self.assertEqual(api.issues[1]["state"], "open")
        self.assertEqual(self.go(api, good("42")), 0, self.log)
        self.assertEqual(api.issues[1]["state"], "closed")
        self.assertIn("**Answer** (verified)", api.comments_by[1][1]["body"])

    def test_retryable_gives_up_after_max_runs_and_says_so(self):
        api = FakeAPI()
        api.add(1, labels=("pipeline",))
        for _ in range(2):
            self.go(api, MockModelClient(ModelAPIError("503"), ModelAPIError("503")), ISSUE_MAX_RUNS="2")
        bodies = [c["body"] for c in api.comments_by[1]]
        self.assertEqual(len(bodies), 2)
        self.assertIn("class=retryable attempt=1", bodies[0])
        self.assertIn("class=terminal attempt=2", bodies[1])
        self.assertIn("Gave up after 2 of 2 attempts", bodies[1])
        c = MockModelClient(plan("a"), w("x"), accept())
        self.go(api, c, ISSUE_MAX_RUNS="2")
        self.assertEqual(c.calls, [])                      # terminal: no third run
        self.assertEqual(api.issues[1]["state"], "open")

    def test_terminal_kinds_stop_immediately(self):
        for script in ([ModelAuthError("bad key")],                     # permanent
                       ["garbage", "garbage"],                          # planner output unusable
                       ):
            api = FakeAPI()
            api.add(1, labels=("pipeline",))
            self.go(api, MockModelClient(*script))
            body = api.comments_by[1][0]["body"]
            self.assertIn("class=terminal attempt=1", body, script)
            self.assertIn("Terminal failure", body)
            self.assertIn("will not be retried", body)
            c = MockModelClient(plan("a"), w("x"), accept())
            self.go(api, c)
            self.assertEqual(c.calls, [])

    def test_limit_exceeded_is_terminal(self):
        api = FakeAPI()
        api.add(1, labels=("pipeline",))
        self.go(api, MockModelClient(plan("a", "b"), w("x"), w("y"), accept()), PIPELINE_MAX_CALLS="2")
        body = api.comments_by[1][0]["body"]
        self.assertIn("limit_exceeded", body)
        self.assertIn("class=terminal", body)

    def test_legacy_failure_marker_is_terminal(self):
        api = FakeAPI()
        api.add(1, comments=[gr.marker(1, "failed")])
        c = good()
        self.go(api, c)
        self.assertEqual(c.calls, [])

    def test_retry_attempt_mismatch_is_not_double_posted(self):
        api = FakeAPI()
        api.add(1)
        real = api.comments
        state = {"n": 0}

        def sneaky(number):
            state["n"] += 1
            if state["n"] == 3:        # between listing and publishing someone else records attempt 1
                api.comments_by[1].append({"body": gr.marker(1, "failed", "retryable", 1)})
            return real(number)
        api.comments = sneaky
        self.go(api, MockModelClient(ModelAPIError("503"), ModelAPIError("503")))
        self.assertEqual(len(api.comments_by[1]), 1)
        self.assertIn("concurrently", self.log)

    def test_issue2_end_to_end_through_runner(self):
        api = FakeAPI()
        api.add(2, labels=("pipeline",), title="Compute", body="17*23, 29*19, sum")
        contradict = json.dumps({"answer": {"verdict": "reject", "defects": [
            {"code": "wrong_result", "quote": "942", "reason": "942 is wrong; I would accept it though."}]}})
        c = MockModelClient(plan("17*23", "29*19", "sum"), w("391"), w("551"), w("942"), contradict)
        self.assertEqual(self.go(api, c), 0, self.log)
        body = api.comments_by[2][0]["body"]
        self.assertIn("status=completed", body)
        self.assertIn("942", body)
        self.assertIn("review 1: **accept**", body)
        self.assertIn("treated as accept", body)
        self.assertEqual(api.issues[2]["state"], "closed")

    def test_reviewer_model_setting_uses_separate_client(self):
        api = FakeAPI()
        api.add(1, labels=("pipeline",))
        main = MockModelClient(plan("a"), w("x"))
        rev = MockModelClient(accept())
        lines = []
        gr.run(env(), api=api, client=main, out=lines.append, reviewer_client=rev)
        self.assertEqual(len(rev.calls), 1)
        self.assertEqual(len(main.calls), 2)
        self.assertEqual(api.issues[1]["state"], "closed")

    def test_max_runs_setting_validated_and_defaults(self):
        self.assertEqual(gr.settings(env())["max_runs"], 3)
        self.assertEqual(gr.settings(env(ISSUE_MAX_RUNS="5"))["max_runs"], 5)
        self.assertEqual(gr.settings(env(REVIEWER_MODEL="gemini-x"))["reviewer_model"], "gemini-x")


if __name__ == "__main__":
    unittest.main()
