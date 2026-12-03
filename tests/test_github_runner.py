"""GitHub runner tests against an in-memory fake GitHub API. No network."""
import io
import json
import os
import re
import sys
import unittest
import urllib.error

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)
from orchestrator import github_runner as gr  # noqa: E402
from orchestrator.github_runner import GitHubAPI, GitHubError  # noqa: E402
from orchestrator.modelclient import MockModelClient, ModelAPIError  # noqa: E402

REPO = "me/proj"


class FakeAPI:
    """In-memory GitHub. Mirrors the GitHubAPI methods the runner uses."""

    def __init__(self):
        self.issues = {}
        self.comments_by = {}
        self.calls = []
        self.fail_post = False
        self.fail_close = False
        self.page_size = 100

    def add(self, number, title="t", body="b", labels=("task",), assoc="OWNER", login="me",
            pr=False, comments=()):
        i = {"number": number, "title": title, "body": body, "state": "open",
             "labels": [{"name": l} for l in labels], "author_association": assoc,
             "user": {"login": login}}
        if pr:
            i["pull_request"] = {}
        self.issues[number] = i
        self.comments_by[number] = [{"body": c} for c in comments]
        return i

    def open_task_issues(self, label):
        self.calls.append(("list", label))
        return [dict(i) for n, i in sorted(self.issues.items())
                if i["state"] == "open" and any(l["name"] == label for l in i["labels"])]

    def comments(self, number):
        self.calls.append(("comments", number))
        return list(self.comments_by[number])

    next_id = 1000

    def post_comment(self, number, body):
        is_claim = "orchestrator-claim:v1" in body
        self.calls.append(("claim" if is_claim else "post", number))
        if self.fail_post and not is_claim:
            raise GitHubError("boom", status=500)
        FakeAPI.next_id += 1
        self.comments_by[number].append({"body": body, "id": FakeAPI.next_id})
        return {"id": FakeAPI.next_id}

    def delete_comment(self, comment_id):
        self.calls.append(("delete", comment_id))
        for n, cs in self.comments_by.items():
            self.comments_by[n] = [c for c in cs if c.get("id") != comment_id]

    def close_issue(self, number):
        self.calls.append(("close", number))
        if self.fail_close:
            raise GitHubError("boom", status=500)
        self.issues[number]["state"] = "closed"

    def posts(self):
        return [c for c in self.calls if c[0] == "post"]


def env(**kw):
    e = {"GITHUB_TOKEN": "tok", "GITHUB_REPOSITORY": REPO, "GEMINI_API_KEY": "k",
         "ISSUE_TIMEOUT": "20", "MAX_RUN_SECONDS": "60", "MAX_ATTEMPTS": "1",
         "RETRY_COOLDOWN_MINUTES": "0"}
    e.update(kw)
    return e


def good(answer="42"):
    return MockModelClient(default=json.dumps({"answer": answer}))


class Base(unittest.TestCase):
    def go(self, api, client=None, **kw):
        lines = []
        rc = gr.run(env(**kw), api=api, client=client, out=lines.append)
        self.log = "\n".join(lines)
        return rc


class TestHappyPath(Base):
    def test_verified_answer_posted_and_issue_closed(self):
        api = FakeAPI()
        api.add(1, title="What is 6*7?", body="just the number")
        c = good("42")
        self.assertEqual(self.go(api, c), 0, self.log)
        body = api.comments_by[1][0]["body"]
        self.assertIn("orchestrator-result:v1 issue=1 status=completed", body)
        self.assertIn("42", body)
        self.assertIn("verified", body)
        self.assertEqual(api.issues[1]["state"], "closed")
        self.assertIn("What is 6*7?", c.calls[0]["prompt"])
        self.assertIn("just the number", c.calls[0]["prompt"])

    def test_only_labelled_open_non_pr_issues(self):
        api = FakeAPI()
        api.add(1)
        api.add(2, labels=("bug",))
        api.add(3, pr=True)
        api.add(4)
        api.issues[4]["state"] = "closed"
        self.assertEqual(self.go(api, good()), 0, self.log)
        self.assertEqual([p[1] for p in api.posts()], [1])

    def test_mentions_are_neutralized(self):
        api = FakeAPI()
        api.add(1)
        self.go(api, good("thanks @octocat and @org/team"))
        body = api.comments_by[1][0]["body"]
        self.assertNotIn("@octocat", body)
        self.assertNotIn("@org", body)

    def test_non_string_answer_rendered(self):
        api = FakeAPI()
        api.add(1)
        self.go(api, MockModelClient(default='{"answer": [1, 2]}'))
        self.assertIn("```json", api.comments_by[1][0]["body"])
        self.assertEqual(api.issues[1]["state"], "closed")


class TestIdempotency(Base):
    def test_already_answered_issue_skipped_without_model_call(self):
        api = FakeAPI()
        api.add(1, comments=["hi", gr.marker(1, "failed") + "\nold failure"])
        c = good()
        self.assertEqual(self.go(api, c), 0, self.log)
        self.assertEqual(c.calls, [])
        self.assertEqual(api.posts(), [])
        self.assertEqual(api.issues[1]["state"], "open")

    def test_completed_marker_on_open_issue_only_closes(self):
        api = FakeAPI()
        api.add(1, comments=[gr.marker(1, "completed") + "\nanswer"])
        c = good()
        self.assertEqual(self.go(api, c), 0, self.log)
        self.assertEqual(c.calls, [])
        self.assertEqual(api.posts(), [])
        self.assertEqual(api.issues[1]["state"], "closed")

    def test_marker_for_other_issue_does_not_count(self):
        api = FakeAPI()
        api.add(2, comments=[gr.marker(1, "completed")])
        self.assertEqual(self.go(api, good()), 0, self.log)
        self.assertEqual([p[1] for p in api.posts()], [2])

    def test_rerun_does_not_double_post(self):
        api = FakeAPI()
        api.add(1)
        api.add(2)
        c = MockModelClient(default="not json")  # both fail
        self.go(api, c, MAX_ATTEMPTS="1")
        n = len(api.posts())
        c2 = good()
        self.assertEqual(self.go(api, c2), 0, self.log)
        self.assertEqual(len(api.posts()), n)
        self.assertEqual(c2.calls, [])
        api.comments_by[1] = []          # human deletes the failure comment to retry
        self.go(api, good("fine"))
        self.assertEqual(api.issues[1]["state"], "closed")
        self.assertEqual(len(api.comments_by[2]), 1)  # issue 2 untouched

    def test_marker_check_repeated_before_posting(self):
        api = FakeAPI()
        api.add(1)
        real = api.comments
        n = {"c": 0}

        def racing(number):
            n["c"] += 1
            if n["c"] == 3:   # between claiming and publishing, another run answers
                api.comments_by[number].append({"body": gr.marker(number, "completed")})
            return real(number)
        api.comments = racing
        self.assertEqual(self.go(api, good()), 0, self.log)
        self.assertEqual(api.posts(), [])
        self.assertIn("concurrently", self.log)


class TestFailurePath(Base):
    def test_model_failure_comments_kind_and_leaves_open(self):
        api = FakeAPI()
        api.add(1)
        # a run where the only issue failed is red, and the issue is still left open
        self.assertEqual(self.go(api, MockModelClient(default="not json at all")), 1, self.log)
        body = api.comments_by[1][0]["body"]
        self.assertIn("status=failed", body)
        self.assertIn("malformed_output", body)
        self.assertEqual(api.issues[1]["state"], "open")
        self.assertNotIn("close", [c[0] for c in api.calls])

    def test_retryable_exhausted_reported_honestly(self):
        api = FakeAPI()
        api.add(1)
        self.go(api, MockModelClient(default=ModelAPIError("503")), MAX_ATTEMPTS="1")
        body = api.comments_by[1][0]["body"]
        self.assertIn("failure_kind: `retryable`", body)
        self.assertEqual(api.issues[1]["state"], "open")

    def test_empty_answer_fails_verification_not_closed(self):
        api = FakeAPI()
        api.add(1)
        self.go(api, MockModelClient(default='{"answer": "   "}'))
        self.assertIn("verification_failed", api.comments_by[1][0]["body"])
        self.assertEqual(api.issues[1]["state"], "open")

    def test_oversized_body_rejected_without_model_call(self):
        api = FakeAPI()
        api.add(1, body="x" * (gr.MAX_BODY_CHARS + 1))
        c = good()
        self.go(api, c)
        self.assertEqual(c.calls, [])
        self.assertIn("invalid_input", api.comments_by[1][0]["body"])
        self.assertEqual(api.issues[1]["state"], "open")

    def test_hung_model_does_not_stall_the_run(self):
        import time
        api = FakeAPI()
        api.add(1)
        api.add(2)
        slow = MockModelClient(default=lambda p: (time.sleep(6), '{"answer": "late"}')[1])
        t0 = time.monotonic()
        rc = self.go(api, slow, ISSUE_TIMEOUT="1", MAX_RUN_SECONDS="10", MAX_ATTEMPTS="1")
        self.assertLess(time.monotonic() - t0, 30)
        for n in (1, 2):
            self.assertIn("timeout", api.comments_by[n][0]["body"])
            self.assertEqual(api.issues[n]["state"], "open")
        self.assertEqual(rc, 1)      # every issue failed: the run is not green

    def test_post_failure_is_loud_and_does_not_close(self):
        api = FakeAPI()
        api.add(1)
        api.fail_post = True
        self.assertEqual(self.go(api, good()), 1)
        self.assertEqual(api.issues[1]["state"], "open")
        self.assertIn("GitHub error", self.log)

    def test_close_failure_is_loud_and_next_run_only_closes(self):
        api = FakeAPI()
        api.add(1)
        api.fail_close = True
        self.assertEqual(self.go(api, good()), 1)
        self.assertEqual(api.issues[1]["state"], "open")
        api.fail_close = False
        c = good()
        self.assertEqual(self.go(api, c), 0, self.log)
        self.assertEqual(c.calls, [])
        self.assertEqual(len(api.comments_by[1]), 1)
        self.assertEqual(api.issues[1]["state"], "closed")

    def test_listing_failure_exits_1(self):
        class Down(FakeAPI):
            def open_task_issues(self, label):
                raise GitHubError("down", status=503)
        self.assertEqual(self.go(Down(), good()), 1)


class TestCapsAndAuthors(Base):
    def test_cap_respected_oldest_first(self):
        api = FakeAPI()
        for n in range(1, 7):
            api.add(n)
        c = good()
        self.assertEqual(self.go(api, c, MAX_ISSUES_PER_RUN="2"), 0, self.log)
        self.assertEqual([p[1] for p in api.posts()], [1, 2])
        self.assertEqual(len(c.calls), 2)
        self.assertEqual([n for n, i in api.issues.items() if i["state"] == "open"], [3, 4, 5, 6])

    def test_skipped_issues_do_not_use_the_cap(self):
        api = FakeAPI()
        api.add(1, comments=[gr.marker(1, "failed")])
        api.add(2)
        api.add(3)
        self.go(api, good(), MAX_ISSUES_PER_RUN="1")
        self.assertEqual([p[1] for p in api.posts()], [2])

    def test_untrusted_author_skipped_by_default(self):
        api = FakeAPI()
        api.add(1, assoc="NONE", login="stranger")
        c = good()
        self.assertEqual(self.go(api, c), 0, self.log)
        self.assertEqual(c.calls, [])
        self.assertEqual(api.posts(), [])

    def test_explicit_author_list(self):
        api = FakeAPI()
        api.add(1, assoc="NONE", login="Friend")
        api.add(2, assoc="OWNER", login="me")
        self.go(api, good(), ALLOWED_ISSUE_AUTHORS="friend")
        self.assertEqual([p[1] for p in api.posts()], [1])


class TestConfigFailures(Base):
    def test_missing_token_fails_cleanly_before_any_api_call(self):
        api = FakeAPI()
        lines = []
        e = env()
        del e["GITHUB_TOKEN"]
        rc = gr.run(e, api=api, client=good(), out=lines.append)
        self.assertEqual(rc, 2)
        self.assertIn("GITHUB_TOKEN", lines[0])
        self.assertEqual(api.calls, [])

    def test_missing_gemini_key_refuses_instead_of_using_mock(self):
        api = FakeAPI()
        api.add(1)
        e = env()
        del e["GEMINI_API_KEY"]
        lines = []
        rc = gr.run(e, api=api, client=None, out=lines.append)
        self.assertEqual(rc, 2)
        self.assertIn("GEMINI_API_KEY", lines[0])
        self.assertEqual(api.calls, [])
        self.assertEqual(api.posts(), [])

    def test_bad_values(self):
        for bad in ({"GITHUB_REPOSITORY": "noslash"}, {"MAX_ISSUES_PER_RUN": "zero"},
                    {"MAX_ISSUES_PER_RUN": "0"}, {"ISSUE_TIMEOUT": "-5"}):
            api = FakeAPI()
            lines = []
            rc = gr.run(env(**bad), api=api, client=good(), out=lines.append)
            self.assertEqual(rc, 2, bad)
            self.assertEqual(api.calls, [])

    def test_cli_exit_code_without_token(self):
        import subprocess
        e = {k: v for k, v in os.environ.items() if k not in ("GITHUB_TOKEN", "GEMINI_API_KEY")}
        e["PYTHONPATH"] = ROOT
        p = subprocess.run([sys.executable, "-m", "orchestrator.github_runner"], env=e, cwd=ROOT,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=30)
        self.assertEqual(p.returncode, 2)
        self.assertIn(b"GITHUB_TOKEN", p.stdout)
        self.assertNotIn(b"Traceback", p.stderr)


class TestHttpLayer(unittest.TestCase):
    def test_headers_paths_and_pagination(self):
        seen = []

        class Resp:
            def __init__(self, body):
                self.b = json.dumps(body).encode()

            def read(self):
                return self.b

        pages = [[{"body": str(i)} for i in range(100)], [{"body": "last"}]]

        def opener(req, timeout=None):
            seen.append((req.get_method(), req.full_url, dict(req.header_items()), req.data))
            return Resp(pages.pop(0))
        api = GitHubAPI("secret-token", REPO, opener=opener)
        out = api.comments(7)
        self.assertEqual(len(out), 101)
        self.assertEqual(len(seen), 2)
        for m, url, headers, _ in seen:
            self.assertEqual(m, "GET")
            self.assertIn("/repos/me/proj/issues/7/comments", url)
            self.assertNotIn("secret-token", url)
            self.assertEqual(headers["Authorization"], "Bearer secret-token")
            self.assertEqual(headers["Accept"], "application/vnd.github+json")
        self.assertIn("page=2", seen[1][1])

    def test_post_and_close_payloads(self):
        seen = []

        class Resp:
            def read(self):
                return b"{}"
        api = GitHubAPI("t", REPO, opener=lambda req, timeout=None: seen.append(
            (req.get_method(), req.full_url, json.loads(req.data))) or Resp())
        api.post_comment(3, "hello")
        api.close_issue(3)
        self.assertEqual(seen[0], ("POST", "https://api.github.com/repos/me/proj/issues/3/comments",
                                   {"body": "hello"}))
        self.assertEqual(seen[1][0], "PATCH")
        self.assertEqual(seen[1][2]["state"], "closed")

    def test_http_errors_become_github_error(self):
        def opener(req, timeout=None):
            raise urllib.error.HTTPError(req.full_url, 403, "no", {}, io.BytesIO(b'{"message":"x"}'))
        with self.assertRaises(GitHubError) as cm:
            GitHubAPI("t", REPO, opener=opener).request("GET", "/x")
        self.assertEqual(cm.exception.status, 403)

        def down(req, timeout=None):
            raise urllib.error.URLError("no route")
        with self.assertRaises(GitHubError):
            GitHubAPI("t", REPO, opener=down).request("GET", "/x")


class TestRealHttpAgainstLocalServer(unittest.TestCase):
    """The real urllib transport talking to a tiny local HTTP server (loopback only)."""

    def test_full_stack_over_http(self):
        import threading
        from http.server import BaseHTTPRequestHandler, HTTPServer
        state = {"issues": {7: {"number": 7, "title": "Capital of France?", "body": "one word",
                                "state": "open", "author_association": "OWNER",
                                "user": {"login": "me"}, "labels": [{"name": "task"}]}},
                 "comments": {7: []}, "log": []}

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _send(self, obj):
                data = json.dumps(obj).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):
                state["log"].append(("GET", self.path, self.headers.get("Authorization")))
                if "/comments" in self.path:
                    return self._send(state["comments"][7])
                self._send([i for i in state["issues"].values() if i["state"] == "open"])

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                state["log"].append(("POST", self.path, self.headers.get("Authorization")))
                body["id"] = 500 + len(state["log"])
                state["comments"][7].append(body)
                self._send({"id": body["id"]})

            def do_DELETE(self):
                state["log"].append(("DELETE", self.path, self.headers.get("Authorization")))
                cid = int(self.path.rsplit("/", 1)[1])
                state["comments"][7] = [c for c in state["comments"][7] if c.get("id") != cid]
                self.send_response(204)          # GitHub answers 204 with no body
                self.end_headers()

            def do_PATCH(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                state["log"].append(("PATCH", self.path, self.headers.get("Authorization")))
                state["issues"][7]["state"] = body["state"]
                self._send({})
        srv = HTTPServer(("127.0.0.1", 0), H)
        th = threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            e = env(GITHUB_API_URL="http://127.0.0.1:%d" % srv.server_port)
            lines = []
            rc = gr.run(e, client=good("Paris"), out=lines.append)
            self.assertEqual(rc, 0, lines)
            self.assertEqual(state["issues"][7]["state"], "closed")
            self.assertEqual(len(state["comments"][7]), 1)       # the in-progress note was deleted
            self.assertIn("Paris", state["comments"][7][0]["body"])
            self.assertIn("DELETE", [m for m, _, _ in state["log"]])
            self.assertTrue(all(a == "Bearer tok" for _, _, a in state["log"]))
            n = len(state["comments"][7])
            self.assertEqual(gr.run(e, client=good("Paris"), out=lambda s: None), 0)
            self.assertEqual(len(state["comments"][7]), n)
        finally:
            srv.shutdown()


class TestEventRunQuiet(Base):
    def test_event_run_on_answered_issue_exits_quietly(self):
        api = FakeAPI()
        api.add(1, comments=[gr.marker(1, "completed")])
        api.issues[1]["state"] = "closed"          # already answered and closed
        api.add(2, comments=[gr.marker(2, "failed")])
        c = good()
        self.assertEqual(self.go(api, c), 0, self.log)
        self.assertEqual(c.calls, [])
        self.assertEqual(api.posts(), [])
        self.assertIn("already has a terminal failure comment", self.log)

    def test_two_back_to_back_runs_second_is_a_noop(self):
        api = FakeAPI()
        api.add(1)
        self.go(api, good())
        before = list(api.calls)
        c = good()
        self.assertEqual(self.go(api, c), 0, self.log)
        self.assertEqual(c.calls, [])
        self.assertEqual([x for x in api.calls[len(before):] if x[0] in ("post", "close")], [])
        self.assertIn("nothing to do", self.log)


class TestWorkflowFile(unittest.TestCase):
    def test_no_secret_value_in_repo_files(self):
        for d, _, fs in os.walk(ROOT):
            for f in fs:
                if f.endswith((".py", ".yml", ".md", ".json", ".sh")):
                    t = open(os.path.join(d, f), errors="ignore").read()
                    self.assertNotRegex(t, r"AIza[0-9A-Za-z_-]{30,}", f)


if __name__ == "__main__":
    unittest.main(verbosity=2)
