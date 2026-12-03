"""Stage 9: OpenAI-compatible provider client and cross-provider fallback. Offline."""
import io
import json
import os
import sys
import unittest
import urllib.error

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from orchestrator import github_runner as gr  # noqa: E402
from orchestrator.agent import ModelWorker  # noqa: E402
from orchestrator.modelclient import (FallbackChain, GeminiFallbackClient, GeminiModelClient,  # noqa: E402
                                      MalformedModelOutput, ModelAPIError, ModelAuthError, ModelTimeout,
                                      OpenAICompatClient, alt_provider_specs, model_label)
from orchestrator.service import build_client, build_pinned_provider_client, load_config, real_provider_available  # noqa: E402
from tests.test_github_runner import FakeAPI, env  # noqa: E402

OK = json.dumps({"answer": "ok"})
KEY = "sk-test-SECRET-123"


def http_error(code, body='{"error": {"message": "boom"}}'):
    return urllib.error.HTTPError("http://x", code, "m", {}, io.BytesIO(body.encode()))


class Resp:
    def __init__(self, obj):
        self.raw = json.dumps(obj).encode()

    def read(self):
        return self.raw


def chat(text):
    return {"choices": [{"message": {"role": "assistant", "content": text}}]}


def opener_for(script):
    """script: list of outcomes consumed in order (int HTTP code, Exception, dict body)."""
    calls = []

    def opener(req, timeout=None):
        calls.append({"url": req.full_url, "headers": dict(req.header_items()), "body": json.loads(req.data),
                      "timeout": timeout})
        item = script.pop(0)
        if isinstance(item, int):
            raise http_error(item)
        if isinstance(item, tuple):          # (code, body text)
            raise http_error(item[0], item[1])
        if isinstance(item, BaseException):
            raise item
        return Resp(item)
    opener.calls = calls
    return opener


def client(script, **kw):
    op = opener_for(script)
    kw.setdefault("provider", "groq")
    return OpenAICompatClient(base_url="https://api.example.test/openai/v1/", model="m1", api_key=KEY,
                              opener=op, **kw), op


class TestOpenAICompat(unittest.TestCase):
    def test_success_request_shape_and_json_mode(self):
        c, op = client([chat(OK)])
        self.assertEqual(c.generate("hello JSON", timeout=12), OK)
        call = op.calls[0]
        self.assertEqual(call["url"], "https://api.example.test/openai/v1/chat/completions")
        self.assertEqual(call["body"]["model"], "m1")
        self.assertEqual(call["body"]["response_format"], {"type": "json_object"})
        self.assertEqual(call["body"]["messages"][-1], {"role": "user", "content": "hello JSON"})
        self.assertIn("JSON", call["body"]["messages"][0]["content"])
        self.assertEqual(call["timeout"], 12)

    def test_key_only_in_authorization_header(self):
        c, op = client([chat(OK)])
        c.generate("p")
        call = op.calls[0]
        self.assertEqual(call["headers"]["Authorization"], "Bearer " + KEY)
        self.assertNotIn(KEY, call["url"])
        self.assertNotIn(KEY, json.dumps(call["body"]))

    def test_key_scrubbed_from_error_text(self):
        for item in ((500, "upstream said key %s is bad" % KEY), (401, "bad key " + KEY), (400, "x " + KEY)):
            c, _ = client([item])
            with self.assertRaises(ModelAPIError if item[0] != 401 else ModelAuthError) as cm:
                c.generate("p")
            self.assertNotIn(KEY, str(cm.exception))

    def test_missing_key_is_an_auth_error_naming_the_variable(self):
        c = OpenAICompatClient(base_url="https://x.test/v1", model="m", provider="groq", key_env="GROQ_API_KEY",
                               opener=lambda *a, **k: self.fail("must not call"))
        os.environ.pop("GROQ_API_KEY", None)
        with self.assertRaises(ModelAuthError) as cm:
            c.generate("p")
        self.assertIn("GROQ_API_KEY", str(cm.exception))

    def test_error_taxonomy(self):
        cases = [(401, ModelAuthError, "permanent"), (403, ModelAuthError, "permanent"),
                 # 429 is its own kind: retryable, but only after the quota floor
                 # (policy.RetryPolicy.quota_delay), never on the normal backoff curve.
                 (429, ModelAPIError, "quota"), (500, ModelAPIError, "retryable"),
                 (503, ModelAPIError, "retryable"), (408, ModelAPIError, "retryable"),
                 (400, ModelAPIError, "permanent"), (404, ModelAPIError, "permanent")]
        for code, cls, kind in cases:
            c, _ = client([code], json_mode=False)
            with self.assertRaises(cls) as cm:
                c.generate("p")
            self.assertEqual(cm.exception.kind, kind, code)
            self.assertEqual(cm.exception.status, code)

    def test_timeout_and_unreachable(self):
        c, _ = client([TimeoutError("slow")])
        with self.assertRaises(ModelTimeout):
            c.generate("p")
        c, _ = client([urllib.error.URLError("dns")])
        with self.assertRaises(ModelAPIError) as cm:
            c.generate("p")
        self.assertEqual(cm.exception.kind, "retryable")
        c, _ = client([urllib.error.URLError(TimeoutError("timed out"))])
        with self.assertRaises(ModelTimeout):
            c.generate("p")

    def test_malformed_replies(self):
        for body in ({}, {"choices": []}, {"choices": [{"message": {"content": ""}}]},
                     {"choices": [{"message": {}}]}, []):
            c, _ = client([body])
            with self.assertRaises(MalformedModelOutput):
                c.generate("p")

    def test_error_body_with_http_200_is_classified(self):
        c, _ = client([{"error": {"code": 429, "message": "rate limited"}}])
        with self.assertRaises(ModelAPIError) as cm:
            c.generate("p")
        # A 429 in an HTTP 200 body is the same refusal as a 429 status: quota.
        self.assertEqual(cm.exception.kind, "quota")
        c, _ = client([{"error": {"code": 401, "message": "no key"}}])
        with self.assertRaises(ModelAuthError):
            c.generate("p")

    def test_content_parts_list_is_joined(self):
        c, _ = client([{"choices": [{"message": {"content": [{"text": "{\"a\":"}, {"text": " 1}"}]}}]}])
        self.assertEqual(c.generate("p"), '{"a": 1}')

    def test_response_format_rejected_retries_once_without_it(self):
        c, op = client([(400, '{"error": "response_format is not supported by this model"}'), chat(OK)])
        self.assertEqual(c.generate("p"), OK)
        self.assertEqual(len(op.calls), 2)
        self.assertIn("response_format", op.calls[0]["body"])
        self.assertNotIn("response_format", op.calls[1]["body"])

    def test_other_400_is_not_retried(self):
        c, op = client([(400, '{"error": "context too long"}'), chat(OK)])
        with self.assertRaises(ModelAPIError):
            c.generate("p")
        self.assertEqual(len(op.calls), 1)

    def test_json_mode_off(self):
        c, op = client([chat(OK)], json_mode=False)
        c.generate("p")
        self.assertNotIn("response_format", op.calls[0]["body"])

    def test_bad_base_url_and_empty_prompt(self):
        with self.assertRaises(ValueError):
            OpenAICompatClient(base_url="ftp://x", model="m")
        c, _ = client([])
        with self.assertRaises(Exception):
            c.generate("  ")

    def test_worker_accepts_openai_reply(self):
        c, _ = client([chat(OK)])
        r = ModelWorker(c).run({"prompt": "hi"})
        self.assertEqual(r["answer"], "ok")
        self.assertEqual(r["model"], "groq")


def entry(provider, model, c):
    return {"provider": provider, "model": model, "make": lambda: c}


class TestCrossProviderChain(unittest.TestCase):
    def gem(self, script):
        """A real GeminiModelClient over a fake transport. script: outcomes in order."""
        calls = []

        def op(req, timeout=None):
            calls.append(req.full_url)
            item = script.pop(0)
            if isinstance(item, int):
                raise http_error(item)
            return Resp({"candidates": [{"content": {"parts": [{"text": item}]}}]})
        g = GeminiModelClient(model="g1", api_key="gk", opener=op)
        g.calls = calls
        return g

    def test_gemini_503_falls_back_to_second_provider(self):
        g = self.gem([503])
        o, op = client([chat(OK)])
        ch = FallbackChain([entry("gemini", "g1", g), entry("groq", "m1", o)])
        self.assertEqual(ch.generate("p", timeout=60), OK)
        info = ch.last_call()
        self.assertEqual((info["provider"], info["model"]), ("groq", "m1"))
        self.assertEqual(info["skipped"][0]["provider"], "gemini")
        self.assertEqual(info["skipped"][0]["kind"], "retryable")

    def test_success_on_first_provider_never_touches_second(self):
        g = self.gem([OK])
        o, op = client([chat("never")])
        ch = FallbackChain([entry("gemini", "g1", g), entry("groq", "m1", o)])
        self.assertEqual(ch.generate("p"), OK)
        self.assertEqual(op.calls, [])
        self.assertEqual(ch.last_call()["provider"], "gemini")

    def test_auth_error_on_first_provider_does_not_walk(self):
        g = self.gem([401])
        o, op = client([chat(OK)])
        ch = FallbackChain([entry("gemini", "g1", g), entry("groq", "m1", o)])
        with self.assertRaises(ModelAuthError):
            ch.generate("p")
        self.assertEqual(op.calls, [])

    def test_auth_error_on_second_provider_after_skip_stops_there(self):
        g = self.gem([503])
        o, op = client([401])
        o2, op2 = client([chat(OK)])
        ch = FallbackChain([entry("gemini", "g1", g), entry("groq", "m1", o), entry("openrouter", "m2", o2)])
        with self.assertRaises(ModelAuthError):
            ch.generate("p")
        self.assertEqual(op2.calls, [])
        self.assertEqual(len(ch.last_call()["skipped"]), 2)

    def test_bad_request_does_not_walk(self):
        o, _ = client([(400, "{}")], json_mode=False)
        o2, op2 = client([chat(OK)])
        ch = FallbackChain([entry("groq", "m1", o), entry("openrouter", "m2", o2)])
        with self.assertRaises(ModelAPIError):
            ch.generate("p")
        self.assertEqual(op2.calls, [])

    def test_all_providers_failing_is_retryable_and_names_each(self):
        g = self.gem([503])
        o, _ = client([429])
        ch = FallbackChain([entry("gemini", "g1", g), entry("groq", "m1", o)])
        with self.assertRaises(ModelAPIError) as cm:
            ch.generate("p")
        self.assertEqual(cm.exception.kind, "retryable")
        self.assertIn("g1", str(cm.exception))
        self.assertIn("groq/m1", str(cm.exception))

    def test_404_model_on_second_provider_walks_to_next_and_is_remembered(self):
        o, op = client([404, 404])
        o2, op2 = client([chat(OK), chat(OK)])
        ch = FallbackChain([entry("groq", "gone", o), entry("openrouter", "m2", o2)])
        ch.generate("p")
        ch.generate("p")
        self.assertEqual(len(op.calls), 1)                 # the missing model is not asked again

    def test_worker_records_provider_and_model(self):
        g = self.gem([503])
        o, _ = client([chat(OK)])
        ch = FallbackChain([entry("gemini", "g1", g), entry("groq", "m1", o)])
        r = ModelWorker(ch).run({"prompt": "hi"})
        self.assertEqual((r["provider_used"], r["model_used"]), ("groq", "m1"))
        self.assertEqual(r["fallbacks"][0]["provider"], "gemini")

    def test_model_label(self):
        self.assertEqual(model_label("gemini", "g"), "g")
        self.assertEqual(model_label(None, "g"), "g")
        self.assertEqual(model_label("groq", "llama"), "groq/llama")

    def test_same_model_name_on_two_providers_is_tracked_separately(self):
        o, op = client([404])
        o2, op2 = client([chat(OK)])
        ch = FallbackChain([entry("groq", "same", o), entry("openrouter", "same", o2)])
        self.assertEqual(ch.generate("p"), OK)
        self.assertEqual(ch.last_call()["provider"], "openrouter")


ENV_BASE = {"GEMINI_API_KEY": "gk"}


class TestProviderConfig(unittest.TestCase):
    def test_specs_from_env_with_presets(self):
        specs, skipped = alt_provider_specs({"EXTRA_PROVIDERS": "groq, openrouter", "GROQ_API_KEY": "a",
                                             "GROQ_MODELS": "m1,m2", "OPENROUTER_API_KEY": "b",
                                             "OPENROUTER_MODELS": "x/y:free"})
        self.assertEqual(skipped, [])
        self.assertEqual([s["provider"] for s in specs], ["groq", "openrouter"])
        self.assertEqual(specs[0]["base_url"], "https://api.groq.com/openai/v1")
        self.assertEqual(specs[0]["models"], ["m1", "m2"])
        self.assertEqual(specs[1]["base_url"], "https://openrouter.ai/api/v1")

    def test_missing_key_provider_is_skipped_cleanly_with_reason(self):
        specs, skipped = alt_provider_specs({"EXTRA_PROVIDERS": "groq,openrouter", "GROQ_MODELS": "m",
                                             "OPENROUTER_API_KEY": "  ", "OPENROUTER_MODELS": "x"})
        self.assertEqual(specs, [])
        self.assertEqual({s["provider"] for s in skipped}, {"groq", "openrouter"})
        self.assertIn("GROQ_API_KEY", [s["reason"] for s in skipped if s["provider"] == "groq"][0])
        for s in skipped:
            self.assertNotIn("key=", s["reason"])

    def test_no_models_or_no_base_url_skipped(self):
        specs, skipped = alt_provider_specs({"EXTRA_PROVIDERS": "nomodels,custom", "NOMODELS_API_KEY": "a",
                                             "NOMODELS_BASE_URL": "https://x.test/v1",
                                             "CUSTOM_API_KEY": "b", "CUSTOM_MODELS": "m"})
        self.assertEqual(specs, [])
        reasons = {s["provider"]: s["reason"] for s in skipped}
        self.assertIn("NOMODELS_MODELS", reasons["nomodels"])
        self.assertIn("CUSTOM_BASE_URL", reasons["custom"])

    def test_custom_provider_and_key_env_override(self):
        specs, _ = alt_provider_specs({"EXTRA_PROVIDERS": "my-llm", "MY_LLM_BASE_URL": "https://h.test/v1",
                                       "MY_LLM_KEY_ENV": "SOME_KEY", "SOME_KEY": "k", "MY_LLM_MODELS": "a"})
        self.assertEqual(specs[0]["base_url"], "https://h.test/v1")
        self.assertEqual(specs[0]["key_env"], "SOME_KEY")

    def test_build_client_gemini_only_unchanged(self):
        cfg = load_config({"base_dir": "/tmp/x-p2"})
        c = build_client(cfg, dict(ENV_BASE))
        self.assertIsInstance(c, GeminiFallbackClient)
        c1 = build_client(cfg, dict(ENV_BASE, GEMINI_MODEL="m"))
        self.assertIsInstance(c1, GeminiModelClient)

    def test_build_client_gemini_then_second_provider_order(self):
        cfg = load_config({"base_dir": "/tmp/x-p2"})
        c = build_client(cfg, dict(ENV_BASE, GEMINI_MODELS="g1,g2", EXTRA_PROVIDERS="groq", GROQ_API_KEY="a",
                                   GROQ_MODELS="m1,m2"))
        self.assertIsInstance(c, FallbackChain)
        self.assertEqual([(e["provider"], e["model"]) for e in c.entries],
                         [("gemini", "g1"), ("gemini", "g2"), ("groq", "m1"), ("groq", "m2")])

    def test_build_client_missing_key_provider_left_out(self):
        cfg = load_config({"base_dir": "/tmp/x-p2"})
        c = build_client(cfg, dict(ENV_BASE, GEMINI_MODEL="g1", EXTRA_PROVIDERS="groq", GROQ_MODELS="m"))
        self.assertIsInstance(c, GeminiModelClient)      # nothing usable was added

    def test_second_provider_only_when_no_gemini_key(self):
        cfg = load_config({"base_dir": "/tmp/x-p2"})
        e = {"EXTRA_PROVIDERS": "groq", "GROQ_API_KEY": "a", "GROQ_MODELS": "m"}
        c = build_client(cfg, e)
        self.assertIsInstance(c, FallbackChain)
        self.assertEqual([x["provider"] for x in c.entries], ["groq"])
        self.assertTrue(real_provider_available(e))
        self.assertFalse(real_provider_available({}))
        self.assertFalse(real_provider_available({"EXTRA_PROVIDERS": "groq", "GROQ_MODELS": "m"}))

    def test_built_client_uses_given_url_and_header_only(self):
        cfg = load_config({"base_dir": "/tmp/x-p2"})
        c = build_client(cfg, {"EXTRA_PROVIDERS": "groq", "GROQ_API_KEY": KEY, "GROQ_MODELS": "m"})
        op = opener_for([chat(OK)])
        inner = c._client(c.entries[0])
        inner._opener = op
        c.generate("p")
        self.assertEqual(op.calls[0]["url"], "https://api.groq.com/openai/v1/chat/completions")
        self.assertNotIn(KEY, op.calls[0]["url"])


class TestRunnerWithProviders(unittest.TestCase):
    def go(self, api, client, **kw):
        lines = []
        rc = gr.run(env(**kw), api=api, client=client, out=lines.append)
        self.log = "\n".join(lines)
        return rc

    def chain_503_then_groq(self, text="42"):
        g = GeminiModelClient(model="g1", api_key="gk", opener=opener_for([503] * 5))
        o, _ = client([chat(json.dumps({"answer": text}))] * 5)
        return FallbackChain([entry("gemini", "g1", g), entry("groq", "llama-x", o)])

    def test_comment_shows_provider_and_skipped(self):
        api = FakeAPI()
        api.add(1)
        self.assertEqual(self.go(api, self.chain_503_then_groq()), 0, self.log)
        body = api.comments_by[1][0]["body"]
        self.assertIn("status=completed", body)
        self.assertIn("model `groq/llama-x`", body)
        self.assertIn("`g1` skipped (retryable)", body)
        self.assertEqual(api.issues[1]["state"], "closed")

    def test_pipeline_comment_shows_provider_models(self):
        api = FakeAPI()
        api.add(2, labels=("pipeline",))
        plan = json.dumps({"answer": {"steps": [{"id": "s1", "task": "t"}]}})
        g = GeminiModelClient(model="g1", api_key="gk", opener=opener_for([503] * 9))
        o, _ = client([chat(plan), chat(json.dumps({"answer": "fin"})),
                       chat(json.dumps({"verdict": "accept", "defects": []}))] + [chat(OK)] * 3)
        self.go(api, FallbackChain([entry("gemini", "g1", g), entry("groq", "llama-x", o)]))
        body = api.comments_by[2][0]["body"]
        self.assertIn("status=completed", body)
        self.assertIn("models used: `groq/llama-x`", body)
        self.assertIn("fallbacks: planner: `g1` skipped (retryable)", body)

    def test_auth_error_through_runner_is_terminal_and_does_not_walk(self):
        api = FakeAPI()
        api.add(1)
        g = GeminiModelClient(model="g1", api_key="gk", opener=opener_for([401]))
        o, op = client([chat(OK)])
        self.go(api, FallbackChain([entry("gemini", "g1", g), entry("groq", "m", o)]))
        self.assertIn("class=terminal", api.comments_by[1][0]["body"])
        self.assertEqual(op.calls, [])

    def test_all_providers_503_is_retryable_failure(self):
        api = FakeAPI()
        api.add(1)
        g = GeminiModelClient(model="g1", api_key="gk", opener=opener_for([503] * 5))
        o, _ = client([503] * 5)
        self.go(api, FallbackChain([entry("gemini", "g1", g), entry("groq", "m", o)]))
        body = api.comments_by[1][0]["body"]
        self.assertIn("class=retryable attempt=1", body)
        self.assertIn("groq/m", body)

    def test_runner_config_accepts_second_provider_without_gemini_key(self):
        e = {"GITHUB_TOKEN": "t", "GITHUB_REPOSITORY": "me/proj", "EXTRA_PROVIDERS": "groq",
             "GROQ_API_KEY": "a", "GROQ_MODELS": "m"}
        self.assertEqual(gr.settings(e)["repo"], "me/proj")
        with self.assertRaises(gr.RunnerConfigError) as cm:
            gr.settings({"GITHUB_TOKEN": "t", "GITHUB_REPOSITORY": "me/proj"})
        self.assertIn("GEMINI_API_KEY is not set", str(cm.exception))

    def test_skipped_provider_is_logged_without_secrets(self):
        api = FakeAPI()
        api.add(1)
        c = FallbackChain([entry("gemini", "g1", GeminiModelClient(model="g1", api_key="gk",
                                                                  opener=opener_for([chat_gem()])))])
        c.skipped_providers = [{"provider": "groq", "reason": "no API key in GROQ_API_KEY"}]
        self.go(api, c)
        self.assertIn("provider groq skipped: no API key in GROQ_API_KEY", self.log)


def chat_gem():
    return {"candidates": [{"content": {"parts": [{"text": OK}]}}]}


if __name__ == "__main__":
    unittest.main()


class TestLiveFindings(unittest.TestCase):
    """Contract problems found in the live Groq run."""

    def test_sends_explicit_user_agent(self):
        # Groq's CDN returns HTTP 403 code 1010 for urllib's default Python-urllib agent.
        c, op = client([chat(OK)])
        c.generate("p")
        ua = op.calls[0]["headers"].get("User-agent", "")
        self.assertTrue(ua and "python-urllib" not in ua.lower())

    def test_groq_preset_default_model(self):
        specs, skipped = alt_provider_specs({"EXTRA_PROVIDERS": "groq", "GROQ_API_KEY": "k"})
        self.assertEqual(specs[0]["models"], ["openai/gpt-oss-120b"])
        specs, _ = alt_provider_specs({"EXTRA_PROVIDERS": "groq", "GROQ_API_KEY": "k", "GROQ_MODELS": "a,b"})
        self.assertEqual(specs[0]["models"], ["a", "b"])

    def test_single_client_reports_provider_and_model(self):
        c, _ = client([chat(OK)])
        self.assertEqual(c.last_call()["provider"], "groq")
        self.assertEqual(c.last_call()["model"], "m1")

    def test_reviewer_pinning_to_provider(self):
        e = {"EXTRA_PROVIDERS": "groq", "GROQ_API_KEY": "k"}
        c = build_pinned_provider_client("groq/openai/gpt-oss-120b", e)
        self.assertEqual((c.provider, c.model), ("groq", "openai/gpt-oss-120b"))
        self.assertIsNone(build_pinned_provider_client("gemini-3.1-flash-lite", e))
        self.assertIsNone(build_pinned_provider_client("other/model", e))
        self.assertIsNone(build_pinned_provider_client("groq/m", {"EXTRA_PROVIDERS": "groq"}))  # no key


class TestOpenRouterDefaults(unittest.TestCase):
    def test_openrouter_preset_default_models(self):
        specs, _ = alt_provider_specs({"EXTRA_PROVIDERS": "openrouter", "OPENROUTER_API_KEY": "k"})
        self.assertEqual(specs[0]["models"][0], "nvidia/nemotron-3.5-super-vl:free")
        self.assertEqual(len(specs[0]["models"]), 3)
        self.assertEqual(specs[0]["base_url"], "https://openrouter.ai/api/v1")
        specs, _ = alt_provider_specs({"EXTRA_PROVIDERS": "openrouter", "OPENROUTER_API_KEY": "k",
                                       "OPENROUTER_MODELS": "x:free"})
        self.assertEqual(specs[0]["models"], ["x:free"])
