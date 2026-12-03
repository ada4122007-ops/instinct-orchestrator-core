"""Stage 7: model fallback chain and in-progress claims. Offline."""
import io
import json
import os
import sys
import threading
import time
import unittest
import urllib.error

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from orchestrator import github_runner as gr  # noqa: E402
from orchestrator.agent import ModelWorker  # noqa: E402
from orchestrator.modelclient import (GeminiFallbackClient, GeminiModelClient, MockModelClient,  # noqa: E402
                                      ModelAPIError, ModelAuthError, ModelError, DEFAULT_MODEL_CHAIN,
                                      parse_model_list)
from orchestrator.service import build_client, gemini_model_list, load_config  # noqa: E402
from tests.test_github_runner import FakeAPI, env, good  # noqa: E402

OK = json.dumps({"answer": "ok"})


def http_error(code):
    return urllib.error.HTTPError("http://x", code, "m", {}, io.BytesIO(b'{"error": {"message": "boom"}}'))


class Resp:
    def __init__(self, text):
        self.raw = json.dumps({"candidates": [{"content": {"parts": [{"text": text}]}}]}).encode()

    def read(self):
        return self.raw


def fake_opener(script):
    """script: model name -> list of outcomes (int HTTP code, Exception, or reply text)."""
    calls = []

    def opener(req, timeout=None):
        model = req.full_url.split("/models/")[1].split(":")[0]
        calls.append((model, timeout))
        item = script[model].pop(0)
        if isinstance(item, int):
            raise http_error(item)
        if isinstance(item, BaseException):
            raise item
        return Resp(item)
    opener.calls = calls
    return opener


def chain(models, script):
    op = fake_opener(script)
    return GeminiFallbackClient(models, api_key="k", opener=op), op


class TestFallback(unittest.TestCase):
    def test_503_then_second_model_answers(self):
        c, op = chain(["a", "b", "c"], {"a": [503], "b": [OK], "c": [OK]})
        self.assertEqual(c.generate("p", timeout=60), OK)
        self.assertEqual([m for m, _ in op.calls], ["a", "b"])
        info = c.last_call()
        self.assertEqual(info["model"], "b")
        self.assertEqual(info["skipped"][0]["model"], "a")
        self.assertEqual(info["skipped"][0]["kind"], "retryable")

    def test_429_network_and_timeout_walk(self):
        for first in (429, 500, urllib.error.URLError("down"), TimeoutError("slow")):
            c, op = chain(["a", "b"], {"a": [first], "b": [OK]})
            self.assertEqual(c.generate("p", timeout=30), OK, first)
            self.assertEqual(c.last_call()["model"], "b")

    def test_model_not_found_404_walks(self):
        c, op = chain(["gone", "b"], {"gone": [404], "b": [OK]})
        self.assertEqual(c.generate("p"), OK)
        self.assertEqual(c.last_call()["model"], "b")

    def test_missing_model_is_skipped_on_later_calls(self):
        c, op = chain(["gone", "b"], {"gone": [404], "b": [OK, OK]})
        c.generate("p")
        c.generate("p")
        self.assertEqual([m for m, _ in op.calls], ["gone", "b", "b"])
        self.assertEqual(c.last_call()["skipped"], [])

    def test_all_models_fail_is_retryable_and_lists_each(self):
        c, op = chain(["a", "b", "c"], {"a": [503], "b": [429], "c": [503]})
        with self.assertRaises(ModelAPIError) as cm:
            c.generate("p")
        self.assertEqual(cm.exception.kind, "retryable")
        for m in "abc":
            self.assertIn("%s:" % m, str(cm.exception))
        self.assertEqual([m for m, _ in op.calls], ["a", "b", "c"])
        self.assertIsNone(c.last_call()["model"])
        self.assertEqual(len(c.last_call()["skipped"]), 3)

    def test_all_models_missing_is_permanent(self):
        c, _ = chain(["a", "b"], {"a": [404], "b": [404]})
        with self.assertRaises(ModelAPIError) as cm:
            c.generate("p")
        self.assertEqual(cm.exception.kind, "permanent")

    def test_auth_error_does_not_walk(self):
        for code in (401, 403):
            c, op = chain(["a", "b"], {"a": [code], "b": [OK]})
            with self.assertRaises(ModelAuthError):
                c.generate("p")
            self.assertEqual([m for m, _ in op.calls], ["a"])

    def test_bad_request_does_not_walk(self):
        c, op = chain(["a", "b"], {"a": [400], "b": [OK]})
        with self.assertRaises(ModelAPIError) as cm:
            c.generate("p")
        self.assertEqual(cm.exception.kind, "permanent")
        self.assertEqual([m for m, _ in op.calls], ["a"])

    def test_error_after_a_skip_still_stops_at_non_walkable(self):
        c, op = chain(["a", "b", "c"], {"a": [503], "b": [403], "c": [OK]})
        with self.assertRaises(ModelAuthError):
            c.generate("p")
        self.assertEqual([m for m, _ in op.calls], ["a", "b"])
        self.assertEqual(len(c.last_call()["skipped"]), 2)

    def test_malformed_reply_walks_to_the_next_provider(self):
        # An HTTP 200 this client cannot read is the provider's fault, so it walks
        # instead of taking the rest of the chain down with it.
        c, op = chain(["a", "b"], {"a": [""], "b": [OK]})
        self.assertEqual(c.generate("p"), OK)
        self.assertEqual([m for m, _ in op.calls], ["a", "b"])
        self.assertEqual(c.last_call()["model"], "b")
        self.assertEqual(len(c.last_call()["skipped"]), 1)

    def test_time_budget_is_shared_so_last_model_still_gets_time(self):
        c, op = chain(["a", "b", "c"], {"a": [503], "b": [503], "c": [OK]})
        c.generate("p", timeout=60)
        t = [x for _, x in op.calls]
        self.assertAlmostEqual(t[0], 30, delta=1)
        self.assertGreater(t[2], 10)
        self.assertLess(t[0] + 0, 60)

    def test_single_model_list_is_a_plain_client(self):
        cfg = load_config({"base_dir": "/tmp/x-p2"})
        self.assertIsInstance(build_client(cfg, {"GEMINI_API_KEY": "k", "GEMINI_MODELS": "only"}),
                              GeminiModelClient)
        self.assertEqual(build_client(cfg, {"GEMINI_API_KEY": "k", "GEMINI_MODELS": "only"}).model, "only")

    def test_model_list_config_and_precedence(self):
        base = load_config({"base_dir": "/tmp/x-p2"})
        self.assertEqual(gemini_model_list(base, {}), list(DEFAULT_MODEL_CHAIN))
        self.assertEqual(gemini_model_list(base, {"GEMINI_MODEL": "m"}), ["m"])
        self.assertEqual(gemini_model_list(base, {"GEMINI_MODELS": " a, b ,a,, c", "GEMINI_MODEL": "m"}),
                         ["a", "b", "c"])
        cfg = load_config({"base_dir": "/tmp/x-p2", "gemini_models": ["x", "y"]})
        self.assertEqual(gemini_model_list(cfg, {"GEMINI_MODELS": "a"}), ["x", "y"])
        c = build_client(base, {"GEMINI_API_KEY": "k", "GEMINI_MODELS": "a,b"})
        self.assertIsInstance(c, GeminiFallbackClient)
        self.assertEqual(c.models, ["a", "b"])
        self.assertEqual(parse_model_list(None), [])
        with self.assertRaises(ValueError):
            GeminiFallbackClient([])

    def test_default_chain_is_non_trivial_and_unique(self):
        self.assertGreaterEqual(len(DEFAULT_MODEL_CHAIN), 3)
        self.assertEqual(len(set(DEFAULT_MODEL_CHAIN)), len(DEFAULT_MODEL_CHAIN))

    def test_worker_records_model_used_and_fallbacks(self):
        c, _ = chain(["a", "b"], {"a": [503], "b": [OK]})
        r = ModelWorker(c).run({"prompt": "hi"})
        self.assertEqual(r["answer"], "ok")
        self.assertEqual(r["model_used"], "b")
        self.assertEqual(r["fallbacks"][0]["model"], "a")
        c2, _ = chain(["a", "b"], {"a": [OK], "b": [OK]})
        r2 = ModelWorker(c2).run({"prompt": "hi"})
        self.assertEqual(r2["model_used"], "a")
        self.assertNotIn("fallbacks", r2)

    def test_plain_clients_unchanged(self):
        r = ModelWorker(MockModelClient(OK)).run({"prompt": "hi"})
        self.assertNotIn("model_used", r)

    def test_thread_local_last_call(self):
        c, _ = chain(["a", "b"], {"a": [503, OK], "b": [OK, OK]})
        seen = {}

        def go(name, delay):
            time.sleep(delay)
            c.generate("p")
            seen[name] = c.last_call()["model"]
        t1 = threading.Thread(target=go, args=("t1", 0))
        t1.start()
        t1.join()
        go("t2", 0)
        self.assertEqual(seen, {"t1": "b", "t2": "a"})


class FallbackInRunner(unittest.TestCase):
    def go(self, api, client, **kw):
        lines = []
        rc = gr.run(env(**kw), api=api, client=client, out=lines.append)
        self.log = "\n".join(lines)
        return rc

    def make(self, script_a, script_b):
        clients = {"a": MockModelClient(*script_a, default=OK), "b": MockModelClient(*script_b, default=OK)}
        return GeminiFallbackClient(["a", "b"], client_factory=lambda m: clients[m]), clients

    def test_single_call_comment_shows_model_actually_used(self):
        api = FakeAPI()
        api.add(1)
        client, cl = self.make([ModelAPIError("HTTP 503")], [json.dumps({"answer": "42"})])
        self.assertEqual(self.go(api, client), 0, self.log)
        body = api.comments_by[1][0]["body"]
        self.assertIn("status=completed", body)
        self.assertIn("model `b`", body)
        self.assertIn("fell back", body)
        self.assertIn("`a` skipped (retryable)", body)

    def test_no_fallback_shows_first_model_without_note(self):
        api = FakeAPI()
        api.add(1)
        client, _ = self.make([json.dumps({"answer": "42"})], [])
        self.go(api, client)
        body = api.comments_by[1][0]["body"]
        self.assertIn("model `a`", body)
        self.assertNotIn("fell back", body)

    def test_pipeline_comment_lists_models_and_fallbacks(self):
        def plan(p):
            return json.dumps({"answer": {"steps": [{"id": "s1", "task": "t"}]}})
        api = FakeAPI()
        api.add(2, labels=("pipeline",))
        a = MockModelClient(
            ModelAPIError("503"),
            default=lambda p: (json.dumps({"answer": {"verdict": "accept", "defects": []}})
                               if "verdict" in p else json.dumps({"answer": "x"})))
        b = MockModelClient(plan, json.dumps({"answer": "final"}),
                            json.dumps({"answer": {"verdict": "accept"}}), default=OK)
        client = GeminiFallbackClient(["a", "b"], client_factory=lambda m: {"a": a, "b": b}[m])
        self.assertEqual(self.go(api, client), 0, self.log)
        body = api.comments_by[2][0]["body"]
        self.assertIn("status=completed", body)
        self.assertIn("models used:", body)
        self.assertIn("`b`", body)
        self.assertIn("fallbacks: planner: `a` skipped (retryable)", body)

    def test_all_models_503_is_a_retryable_failure_comment(self):
        api = FakeAPI()
        api.add(1)
        client, _ = self.make([ModelAPIError("503")] * 3, [ModelAPIError("503")] * 3)
        self.go(api, client)
        body = api.comments_by[1][0]["body"]
        self.assertIn("class=retryable attempt=1", body)
        self.assertIn("all 2 model(s) failed", body)

    def test_auth_failure_through_runner_is_terminal_and_does_not_walk(self):
        api = FakeAPI()
        api.add(1)
        client, cl = self.make([ModelAuthError("bad key")], [])
        self.go(api, client)
        self.assertIn("class=terminal", api.comments_by[1][0]["body"])
        self.assertEqual(len(cl["b"].calls), 0)


def claim(number, token, age=0, now=None):
    return {"body": gr.claim_marker(number, token, (now or time.time()) - age), "id": hash(token) % 100000}


class TestClaims(unittest.TestCase):
    def go(self, api, client, **kw):
        lines = []
        rc = gr.run(env(**kw), api=api, client=client, out=lines.append)
        self.log = "\n".join(lines)
        return rc

    def test_claim_posted_then_removed_and_result_is_only_comment(self):
        api = FakeAPI()
        api.add(1)
        self.assertEqual(self.go(api, good("42")), 0, self.log)
        kinds = [c[0] for c in api.calls if c[0] in ("claim", "post", "delete")]
        self.assertEqual(kinds, ["claim", "post", "delete"])
        self.assertEqual(len(api.comments_by[1]), 1)
        self.assertIn("status=completed", api.comments_by[1][0]["body"])

    def test_concurrent_run_skips_and_consumes_no_attempt(self):
        api = FakeAPI()
        api.add(1, comments=[claim(1, "other-run")["body"]])
        c = good()
        self.assertEqual(self.go(api, c), 0, self.log)
        self.assertEqual(c.calls, [])
        self.assertIn("another run (other-run) is working on it", self.log)
        self.assertEqual(api.posts(), [])
        self.assertEqual(api.issues[1]["state"], "open")
        self.assertEqual(len(api.comments_by[1]), 1)               # their claim untouched
        self.assertFalse([x for x in api.calls if x[0] == "claim"])  # we did not even claim

    def test_skipping_run_does_not_use_up_a_retry_attempt(self):
        api = FakeAPI()
        api.add(1, comments=[gr.marker(1, "failed", "retryable", 1), claim(1, "other-run")["body"]])
        self.go(api, MockModelClient(ModelAPIError("503")))
        self.assertEqual(len(api.comments_by[1]), 2)                # no new failure comment

    def test_stale_claim_is_released(self):
        api = FakeAPI()
        api.add(1, comments=[claim(1, "crashed", age=3600)["body"]])
        c = good("42")
        self.assertEqual(self.go(api, c), 0, self.log)
        self.assertEqual(len(c.calls), 1)
        self.assertEqual(api.issues[1]["state"], "closed")

    def test_claim_age_limit_is_configurable_and_exact(self):
        now = time.time()
        cm = [{"body": gr.claim_marker(1, "x", now - 100)}]
        self.assertEqual(gr.active_claim_owner(cm, 1, now, 200), "x")
        self.assertIsNone(gr.active_claim_owner(cm, 1, now, 100))
        self.assertEqual(gr.settings(env())["claim_ttl_minutes"], 20)
        self.assertEqual(gr.settings(env(CLAIM_TTL_MINUTES="5"))["claim_ttl_minutes"], 5)
        api = FakeAPI()
        api.add(1, comments=[claim(1, "other", age=120)["body"]])
        c = good()
        self.go(api, c, CLAIM_TTL_MINUTES="1")                      # 2 min old, ttl 1 min: stale
        self.assertEqual(len(c.calls), 1)

    def test_result_comment_supersedes_older_claim(self):
        now = time.time()
        cms = [{"body": gr.claim_marker(1, "x", now)}, {"body": gr.marker(1, "failed", "retryable", 1)}]
        self.assertIsNone(gr.active_claim_owner(cms, 1, now, 1000))
        cms.append({"body": gr.claim_marker(1, "y", now)})
        self.assertEqual(gr.active_claim_owner(cms, 1, now, 1000), "y")

    def test_oldest_claim_wins_a_race(self):
        """Two runs both posted claims; the one posted first owns the issue, ours is withdrawn."""
        api = FakeAPI()
        api.add(1)
        real = api.post_comment

        def post(number, body):
            if "orchestrator-claim" in body and not getattr(post, "done", False):
                post.done = True
                real(number, gr.claim_comment(number, "earlier-run", time.time(), 20))
            return real(number, body)
        api.post_comment = post
        c = good()
        self.assertEqual(self.go(api, c), 0, self.log)
        self.assertEqual(c.calls, [])
        self.assertIn("another run claimed it first", self.log)
        remaining = [x["body"] for x in api.comments_by[1]]
        self.assertEqual(len(remaining), 1)                         # ours was deleted, theirs kept
        self.assertIn("earlier-run", remaining[0])

    def test_two_real_runs_at_once_answer_once(self):
        api = FakeAPI()
        api.add(1)
        results = []

        def slow(prompt):
            time.sleep(0.3)
            return json.dumps({"answer": "42"})
        clients = [MockModelClient(default=slow), MockModelClient(default=slow)]
        lock = threading.Barrier(2)

        def go(i):
            lock.wait()
            lines = []
            rc = gr.run(env(GITHUB_RUN_ID=str(100 + i)), api=api, client=clients[i], out=lines.append)
            results.append((rc, lines))
        ts = [threading.Thread(target=go, args=(i,)) for i in range(2)]
        [t.start() for t in ts]
        [t.join() for t in ts]
        total_calls = sum(len(c.calls) for c in clients)
        self.assertEqual(total_calls, 1, results)
        answers = [c for c in api.comments_by[1] if "status=completed" in c["body"]]
        self.assertEqual(len(answers), 1)
        self.assertEqual(len(api.comments_by[1]), 1)               # no claim leftovers

    def test_claim_post_failure_skips_the_issue_and_reports_error(self):
        api = FakeAPI()
        api.add(1)

        def boom(number, body):
            raise gr.GitHubError("down", status=500)
        api.post_comment = boom
        c = good()
        self.assertEqual(self.go(api, c), 1, self.log)
        self.assertEqual(c.calls, [])

    def test_claim_removed_even_when_run_leaves_issue_untouched(self):
        api = FakeAPI()
        api.add(1)

        def hang(prompt):
            raise ModelAPIError("503")
        self.go(api, MockModelClient(default=hang))
        self.assertFalse([c for c in api.comments_by[1] if "orchestrator-claim" in c["body"]])

    def test_delete_failure_is_reported_not_fatal(self):
        api = FakeAPI()
        api.add(1)

        def nodelete(cid):
            raise gr.GitHubError("nope", status=500)
        api.delete_comment = nodelete
        self.assertEqual(self.go(api, good("42")), 0, self.log)
        self.assertIn("could not remove the in-progress note", self.log)
        self.assertEqual(api.issues[1]["state"], "closed")
        # leftover claim is superseded by the result comment, so a later run is not blocked
        cms = api.comments_by[1]
        self.assertIsNone(gr.active_claim_owner(cms, 1, time.time(), 1200))

    def test_claim_marker_roundtrip(self):
        m = gr.claim_marker(7, "123-abc", 1700000000)
        mm = gr.CLAIM_RE.search(m)
        self.assertEqual((mm.group(1), mm.group(2), mm.group(3)), ("7", "123-abc", "1700000000"))


class TestCooldown(unittest.TestCase):
    def go(self, api, client, **kw):
        lines = []
        rc = gr.run(env(**kw), api=api, client=client, out=lines.append)
        self.log = "\n".join(lines)
        return rc

    def test_setting_default_and_disable(self):
        base = {k: v for k, v in env().items() if k != "RETRY_COOLDOWN_MINUTES"}
        self.assertEqual(gr.settings(base)["retry_cooldown_minutes"], 10)
        self.assertEqual(gr.settings(env(RETRY_COOLDOWN_MINUTES="0"))["retry_cooldown_minutes"], 0)
        self.assertEqual(gr.settings(env(RETRY_COOLDOWN_MINUTES="30"))["retry_cooldown_minutes"], 30)

    def test_failure_marker_records_time_and_comment_states_gap(self):
        api = FakeAPI()
        api.add(1)
        before = int(time.time())
        self.go(api, MockModelClient(ModelAPIError("503")), RETRY_COOLDOWN_MINUTES="10")
        body = api.comments_by[1][0]["body"]
        m = gr.MARKER_RE.search(body)
        self.assertEqual(m.group(3), "retryable")
        self.assertGreaterEqual(int(m.group(5)), before)
        self.assertIn("No sooner than 10 minutes", body)

    def test_second_run_inside_cooldown_skips_and_spends_nothing(self):
        api = FakeAPI()
        api.add(1)
        self.go(api, MockModelClient(ModelAPIError("503")), RETRY_COOLDOWN_MINUTES="10")
        calls_before = list(api.calls)
        c = good("42")
        self.assertEqual(self.go(api, c, RETRY_COOLDOWN_MINUTES="10"), 0, self.log)
        self.assertEqual(c.calls, [])
        self.assertIn("cooling down", self.log)
        self.assertEqual(api.calls[len(calls_before):].count(("claim", 1)), 0)   # no claim, no write
        self.assertEqual([x[0] for x in api.calls[len(calls_before):] if x[0] in ("claim", "post", "delete", "close")], [])
        self.assertEqual(len(api.comments_by[1]), 1)
        self.assertEqual(api.issues[1]["state"], "open")
        self.assertEqual(gr.scan_markers(api.comments_by[1], 1), (False, False, 1))

    def test_retries_after_cooldown_passes(self):
        api = FakeAPI()
        past = int(time.time()) - 11 * 60
        api.add(1, comments=[gr.marker(1, "failed", "retryable", 1, at=past)])
        c = good("42")
        self.assertEqual(self.go(api, c, RETRY_COOLDOWN_MINUTES="10"), 0, self.log)
        self.assertEqual(len(c.calls), 1)
        self.assertEqual(api.issues[1]["state"], "closed")

    def test_boundary(self):
        for age, expect_calls in ((9 * 60 + 50, 0), (10 * 60 + 5, 1)):
            api = FakeAPI()
            api.add(1, comments=[gr.marker(1, "failed", "retryable", 1, at=int(time.time()) - age)])
            c = good("42")
            self.go(api, c, RETRY_COOLDOWN_MINUTES="10")
            self.assertEqual(len(c.calls), expect_calls, age)

    def test_zero_disables_cooldown(self):
        api = FakeAPI()
        api.add(1)
        self.go(api, MockModelClient(ModelAPIError("503")), RETRY_COOLDOWN_MINUTES="0")
        c = good("42")
        self.go(api, c, RETRY_COOLDOWN_MINUTES="0")
        self.assertEqual(api.issues[1]["state"], "closed")

    def test_old_marker_without_time_is_not_blocked(self):
        api = FakeAPI()
        api.add(1, comments=[gr.marker(1, "failed", "retryable", 1)])
        c = good("42")
        self.go(api, c, RETRY_COOLDOWN_MINUTES="10")
        self.assertEqual(len(c.calls), 1)

    def test_uses_newest_failure_time_and_ignores_other_issues_and_terminal(self):
        now = int(time.time())
        cms = [{"body": gr.marker(1, "failed", "retryable", 1, at=now - 5000)},
               {"body": gr.marker(1, "failed", "retryable", 2, at=now - 100)},
               {"body": gr.marker(2, "failed", "retryable", 1, at=now)},
               {"body": gr.marker(1, "failed", "terminal", 3, at=now)}]
        self.assertEqual(gr.last_retry_at(cms, 1), now - 100)
        self.assertIsNone(gr.last_retry_at([], 1))

    def test_cooldown_does_not_touch_new_issues_or_terminal_and_pipeline_path(self):
        api = FakeAPI()
        api.add(1, labels=("pipeline",))
        api.add(2)
        api.add(3, comments=[gr.marker(3, "failed", "terminal", 1, at=int(time.time()) - 5)])
        c = good("42")
        self.go(api, MockModelClient(ModelAPIError("503"), ModelAPIError("503")), RETRY_COOLDOWN_MINUTES="10",
                MAX_ATTEMPTS="1")
        # pipeline issue 1 failed retryably, issue 2 failed retryably (script exhausted), issue 3 terminal untouched
        self.assertEqual(len(api.comments_by[3]), 1)
        self.assertIn("class=retryable", api.comments_by[1][0]["body"] + api.comments_by[2][0]["body"])



if __name__ == "__main__":
    unittest.main()
