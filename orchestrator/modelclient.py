"""Model client layer: the pluggable boundary between workers and LLM APIs.

Workers never talk to a provider directly. They call ``ModelClient.generate``
and handle a small, well-classified set of failures:

* ``ModelAuthError``        - no usable credentials (kind ``permanent``):
                              retrying the task cannot help until the
                              environment changes, so the failure is honest
                              and final.
* ``ModelTimeout``          - the call exceeded its budget (kind ``timeout``).
* ``ModelAPIError``         - the provider answered with an error status
                              (``retryable`` for 429/5xx, ``permanent`` for
                              other 4xx).
* ``MalformedModelOutput``  - the provider answered but the reply cannot be
                              interpreted (kind ``malformed_output``).

Two implementations ship here:

* ``MockModelClient``   - deterministic, offline, scripted; for tests.
* ``GeminiModelClient`` - stdlib-only HTTP client for the Gemini generateContent
                          API. The key comes from an environment variable
                          (default ``GEMINI_API_KEY``); when it is absent the
                          client fails cleanly with ``ModelAuthError`` before
                          any network use. No third-party packages.
"""
import json
import os
import socket
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

DEFAULT_MODEL = "gemini-3.1-flash-lite"
# Names that answered a trivial prompt on the free key on 2026-12-01 (see PROBE in the stage 7
# report). Order: the proven default first, then other capacity pools.
DEFAULT_MODEL_CHAIN = ("gemini-3.1-flash-lite", "gemini-3.5-flash-lite",
                       "gemini-3.1-flash-lite-preview", "gemini-3-flash-preview")
DEFAULT_KEY_ENV = "GEMINI_API_KEY"
DEFAULT_ENDPOINT = "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
DEFAULT_TIMEOUT = 30.0


class ModelError(Exception):
    """Base class for model-layer failures. `kind` matches the orchestrator's
    failure classification, so both ThreadRunner and workerlib map it without
    translation."""

    kind = "retryable"

    def __init__(self, message, kind=None):
        super().__init__(message)
        if kind is not None:
            self.kind = kind


class ModelAuthError(ModelError):
    """Missing or rejected credentials. Permanent: no retry fixes the environment."""

    kind = "permanent"


class ModelAPIError(ModelError):
    """The provider returned an error status or could not be reached."""

    status = None


class ModelTimeout(ModelError, TimeoutError):
    """The model call exceeded its time budget."""

    kind = "timeout"


class MalformedModelOutput(ModelError):
    """The provider replied, but the reply cannot be interpreted."""

    kind = "malformed_output"


class ModelClient:
    """Interface every model client implements."""

    name = "base"

    def generate(self, prompt, *, timeout=None):
        """Return the model's reply text for `prompt`.

        Raises a ModelError subclass on any failure; never returns None.
        """
        raise NotImplementedError


class MockModelClient(ModelClient):
    """Scripted offline client for tests and zero-budget runs.

    Each queued item is either a string (returned verbatim), an exception
    (raised), or a callable taking the prompt (its return value is returned).
    Every call is recorded in ``calls`` as {"prompt", "timeout"}.

    ``default`` is the open-ended reply for when the script is exhausted: a
    string, a callable taking the prompt, or None (the default), which keeps
    the strict behaviour of raising ModelError on exhaustion. A service that
    runs without an API key uses a default so it can answer forever.
    """

    name = "mock"

    def __init__(self, *script, default=None):
        self._script = list(script)
        self._default = default
        self.calls = []

    def generate(self, prompt, *, timeout=None):
        self.calls.append({"prompt": prompt, "timeout": timeout})
        if not self._script:
            if self._default is None:
                raise ModelError("MockModelClient script exhausted after %d call(s)"
                                 % len(self.calls))
            item = self._default
        else:
            item = self._script.pop(0)
        if isinstance(item, BaseException):
            raise item
        if callable(item):
            return item(prompt)
        if not isinstance(item, str):
            raise ModelError("bad script item %r: expected str, exception or callable"
                             % (item,))
        return item


class GeminiModelClient(ModelClient):
    """Free-tier Gemini generateContent client, standard library only.

    ``api_key`` may be passed directly; otherwise the key is read from the
    environment variable named by ``key_env`` at call time (not at
    construction), so a process that was started without the key reports the
    problem at the moment of use, with the variable's name in the message.

    ``opener`` is the transport: a callable (request, timeout=...) -> response,
    defaulting to urllib.request.urlopen. Tests inject a fake here, which keeps
    the whole client exercised without any network access.
    """

    name = "gemini"

    def __init__(self, *, model=DEFAULT_MODEL, key_env=DEFAULT_KEY_ENV, api_key=None,
                 endpoint=DEFAULT_ENDPOINT, opener=None, default_timeout=DEFAULT_TIMEOUT):
        self.model = model
        self.key_env = key_env
        self._api_key = api_key
        self.endpoint = endpoint
        self._opener = opener or urllib.request.urlopen
        self.default_timeout = float(default_timeout)

    def _key(self):
        if self._api_key:
            return self._api_key
        key = os.environ.get(self.key_env, "")
        return key.strip() or None

    def _url(self):
        # the key travels in the x-goog-api-key header, never in the URL (URLs end up in logs)
        return self.endpoint.format(model=urllib.parse.quote(self.model, safe=""))

    def generate(self, prompt, *, timeout=None):
        if not isinstance(prompt, str) or not prompt.strip():
            raise ModelError("prompt must be a non-empty string", kind="invalid_input")
        key = self._key()
        if not key:
            raise ModelAuthError(
                "no Gemini API key configured: set the %s environment variable; "
                "refusing to call the API without credentials" % self.key_env)
        budget = self.default_timeout if timeout is None else max(0.1, float(timeout))
        body = json.dumps({
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"responseMimeType": "application/json"},
        }).encode("utf-8")
        req = urllib.request.Request(self._url(), data=body,
                                     headers={"Content-Type": "application/json",
                                              "x-goog-api-key": key})
        try:
            resp = self._opener(req, timeout=budget)
        except urllib.error.HTTPError as e:
            raise self._http_error(e)
        except (socket.timeout, TimeoutError) as e:
            raise ModelTimeout("Gemini call timed out after %.1fs: %r" % (budget, e))
        except urllib.error.URLError as e:
            reason = getattr(e, "reason", None)
            if isinstance(reason, (socket.timeout, TimeoutError)) or "timed out" in str(reason):
                raise ModelTimeout("Gemini call timed out after %.1fs: %r" % (budget, e))
            raise ModelAPIError("Gemini endpoint unreachable: %r" % (e,))
        except OSError as e:
            raise ModelAPIError("Gemini call failed at the transport level: %r" % (e,))
        try:
            raw = resp.read()
        finally:
            close = getattr(resp, "close", None)
            if callable(close):
                close()
        return self._extract_text(raw)

    def _http_error(self, err):
        try:
            detail = err.read().decode("utf-8", "replace")[:500]
        except Exception:
            detail = ""
        code = err.code
        if code in (401, 403):
            return ModelAuthError(
                "Gemini rejected the API key from %s (HTTP %d): %s"
                % (self.key_env, code, detail))
        if code == 429:
            e = ModelAPIError("Gemini API error (HTTP %d, quota): %s" % (code, detail), kind="quota")
            e.status = code
            return e
        if code >= 500:
            e = ModelAPIError("Gemini API error (HTTP %d, retryable): %s" % (code, detail))
            e.status = code
            return e
        e = ModelAPIError("Gemini API error (HTTP %d, permanent): %s" % (code, detail),
                          kind="permanent")
        e.status = code
        return e

    @staticmethod
    def _extract_text(raw):
        try:
            doc = json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else raw)
        except (ValueError, UnicodeDecodeError) as e:
            raise MalformedModelOutput("Gemini reply is not valid JSON: %r" % (e,))
        if not isinstance(doc, dict):
            raise MalformedModelOutput("Gemini reply is a %s, expected an object"
                                       % type(doc).__name__)
        candidates = doc.get("candidates")
        if not isinstance(candidates, list) or not candidates:
            raise MalformedModelOutput("Gemini reply has no candidates: keys %s"
                                       % sorted(doc)[:8])
        parts = []
        for cand in candidates:
            if not isinstance(cand, dict):
                continue
            content = cand.get("content") or {}
            for part in content.get("parts") or []:
                if isinstance(part, dict) and isinstance(part.get("text"), str):
                    parts.append(part["text"])
        text = "".join(parts).strip()
        if not text:
            raise MalformedModelOutput("Gemini reply contained no text parts")
        return text


def parse_model_list(text):
    """'a, b,,a' -> ['a', 'b'] (order kept, duplicates and blanks dropped)."""
    out = []
    for m in str(text or "").split(","):
        m = m.strip()
        if m and m not in out:
            out.append(m)
    return out


def _walkable(err):
    """Errors another model could plausibly avoid: overload, rate limit, network, timeout,
    a reply this client could not read (HTTP 200 that is not a usable completion), or
    this model name not existing (404). Auth and bad request never walk.

    A malformed reply used to stop the whole chain: one provider answering 200 with
    an error body, an empty completion or a non-JSON page took every other provider
    down with it. It is the provider's fault, not the request's, so it walks."""
    if isinstance(err, ModelAuthError):
        return False
    if getattr(err, "status", None) == 404:
        return True
    if isinstance(err, MalformedModelOutput):
        return True
    return getattr(err, "kind", None) in ("retryable", "timeout", "quota")


def model_label(provider, model):
    """How a model is named in comments: plain for Gemini, provider/model for any other provider."""
    return str(model) if provider in (None, "", "gemini") else "%s/%s" % (provider, model)


class OpenAICompatClient(ModelClient):
    """OpenAI-compatible /chat/completions client (Groq, OpenRouter, anything that speaks it).

    The key goes in the Authorization header only, never in the URL, and is scrubbed from any
    error text. JSON mode: response_format json_object plus a system line asking for one JSON
    object. If the endpoint rejects response_format (HTTP 400/422 naming it), the call is retried
    once without it. Errors use the same taxonomy as GeminiModelClient."""

    def __init__(self, *, base_url, model, provider="openai-compat", api_key=None, key_env=None,
                 opener=None, default_timeout=DEFAULT_TIMEOUT, json_mode=True):
        if not isinstance(base_url, str) or not base_url.startswith(("https://", "http://")):
            raise ValueError("base_url must start with https:// or http://")
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.name = provider
        self.provider = provider
        self._api_key = api_key
        self.key_env = key_env
        self._opener = opener or urllib.request.urlopen
        self.default_timeout = float(default_timeout)
        self.json_mode = bool(json_mode)

    def last_call(self):
        """Single-model client: the model that answered is always this one."""
        return {"model": self.model, "provider": self.provider, "skipped": []}

    def _key(self):
        if self._api_key:
            return self._api_key
        return (os.environ.get(self.key_env or "", "").strip()) or None

    def _scrub(self, text, key):
        text = str(text)
        return text.replace(key, "***") if key else text

    def _post(self, key, body, budget):
        req = urllib.request.Request(
            self.base_url + "/chat/completions", data=json.dumps(body).encode("utf-8"),
            headers={"Content-Type": "application/json", "Authorization": "Bearer " + key,
                     "Accept": "application/json", "User-Agent": "p2-orchestrator/1.0"})
        resp = self._opener(req, timeout=budget)
        try:
            return resp.read()
        finally:
            close = getattr(resp, "close", None)
            if callable(close):
                close()

    def generate(self, prompt, *, timeout=None):
        if not isinstance(prompt, str) or not prompt.strip():
            raise ModelError("prompt must be a non-empty string", kind="invalid_input")
        key = self._key()
        if not key:
            raise ModelAuthError("no API key configured for provider %s: set the %s environment variable"
                                 % (self.provider, self.key_env or "(unset)"))
        budget = self.default_timeout if timeout is None else max(0.1, float(timeout))
        body = {"model": self.model, "stream": False,
                "messages": [{"role": "system", "content": "Reply with a single valid JSON object and nothing else."},
                             {"role": "user", "content": prompt}]}
        if self.json_mode:
            body["response_format"] = {"type": "json_object"}
        try:
            try:
                raw = self._post(key, body, budget)
            except urllib.error.HTTPError as e:
                err = self._http_error(e, key)
                rejected = (self.json_mode and getattr(err, "status", None) in (400, 422)
                            and any(w in str(err).lower() for w in ("response_format", "json_object", "json mode")))
                if not rejected:
                    raise err
                body.pop("response_format", None)
                raw = self._post(key, body, budget)
        except urllib.error.HTTPError as e:
            raise self._http_error(e, key)
        except ModelError:
            raise
        except (socket.timeout, TimeoutError) as e:
            raise ModelTimeout("%s call timed out after %.1fs: %s" % (self.provider, budget, self._scrub(repr(e), key)))
        except urllib.error.URLError as e:
            reason = getattr(e, "reason", None)
            if isinstance(reason, (socket.timeout, TimeoutError)) or "timed out" in str(reason):
                raise ModelTimeout("%s call timed out after %.1fs" % (self.provider, budget))
            raise ModelAPIError("%s endpoint unreachable: %s" % (self.provider, self._scrub(repr(e), key)))
        except OSError as e:
            raise ModelAPIError("%s call failed at the transport level: %s" % (self.provider, self._scrub(repr(e), key)))
        return self._extract_text(raw, key)

    def _classify(self, code, detail, key):
        detail = self._scrub(detail, key)[:500]
        if code in (401, 403):
            e = ModelAuthError("%s rejected the API key (HTTP %d): %s" % (self.provider, code, detail))
        elif code == 429:
            e = ModelAPIError("%s API error (HTTP %d, quota): %s" % (self.provider, code, detail),
                              kind="quota")
        elif code == 408 or code >= 500:
            e = ModelAPIError("%s API error (HTTP %d, retryable): %s" % (self.provider, code, detail))
        else:
            e = ModelAPIError("%s API error (HTTP %d, permanent): %s" % (self.provider, code, detail),
                              kind="permanent")
        e.status = code
        return e

    def _http_error(self, err, key):
        try:
            detail = err.read().decode("utf-8", "replace")
        except Exception:
            detail = ""
        return self._classify(err.code, detail, key)

    def _extract_text(self, raw, key):
        try:
            doc = json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else raw)
        except (ValueError, UnicodeDecodeError) as e:
            raise MalformedModelOutput("%s reply is not valid JSON: %r" % (self.provider, e))
        if not isinstance(doc, dict):
            raise MalformedModelOutput("%s reply is a %s, expected an object" % (self.provider, type(doc).__name__))
        choices = doc.get("choices")
        if not choices and isinstance(doc.get("error"), dict):
            # some gateways (OpenRouter) answer HTTP 200 with an error body
            code = doc["error"].get("code")
            code = int(code) if isinstance(code, (int, str)) and str(code).isdigit() else 502
            raise self._classify(code, json.dumps(doc["error"]), key)
        if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
            raise MalformedModelOutput("%s reply has no choices" % self.provider)
        content = (choices[0].get("message") or {}).get("content")
        if isinstance(content, list):
            content = "".join(p.get("text", "") for p in content if isinstance(p, dict))
        if not isinstance(content, str) or not content.strip():
            raise MalformedModelOutput("%s reply contained no text" % self.provider)
        return content.strip()


class FallbackChain(ModelClient):
    """Ordered (provider, model) entries. A call goes to the first live entry; on a walkable
    failure (see _walkable) it moves to the next. last_call() (per thread) gives the provider and
    model that answered and every entry skipped on the way."""

    name = "chain"

    def __init__(self, entries):
        """entries: list of dicts {provider, model, make} where make() returns a ModelClient."""
        self.entries = list(entries)
        if not self.entries:
            raise ValueError("a fallback chain needs at least one model")
        self.models = [e["model"] for e in self.entries]
        self.model = self.models[0]
        self._clients = {}
        self._dead = set()          # entries the API said do not exist (404): not retried this process
        self._tl = threading.local()
        self.skipped_providers = []  # filled by build_client: providers left out (no key, no models)

    def last_call(self):
        return getattr(self._tl, "info", None)

    @staticmethod
    def _id(e):
        return (e["provider"], e["model"])

    def _client(self, e):
        c = self._clients.get(self._id(e))
        if c is None:
            c = self._clients[self._id(e)] = e["make"]()
        return c

    def generate(self, prompt, *, timeout=None):
        started = time.monotonic()
        total = None if timeout is None else max(0.1, float(timeout))
        skipped, errors = [], []
        live = [e for e in self.entries if self._id(e) not in self._dead] or list(self.entries)
        n = len(live)
        for i, e in enumerate(live):
            budget = None
            if total is not None:
                remaining = max(0.1, total - (time.monotonic() - started))
                # leave time for the rest of the chain: every entry but the last gets half
                budget = remaining if i == n - 1 else max(0.1, remaining * 0.5)
            label = model_label(e["provider"], e["model"])
            try:
                text = self._client(e).generate(prompt, timeout=budget)
            except ModelError as err:
                errors.append((label, err))
                if getattr(err, "status", None) == 404:
                    self._dead.add(self._id(e))
                skipped.append({"provider": e["provider"], "model": e["model"], "kind": err.kind,
                                "error": str(err)[:160].replace("\n", " ")})
                if not _walkable(err):
                    self._tl.info = {"model": None, "provider": None, "skipped": skipped}
                    raise
                continue
            self._tl.info = {"model": e["model"], "provider": e["provider"], "skipped": skipped}
            return text
        self._tl.info = {"model": None, "provider": None, "skipped": skipped}
        all404 = all(getattr(err, "status", None) == 404 for _, err in errors)
        kind = "permanent" if all404 else "retryable"
        raise ModelAPIError("all %d model(s) failed: %s" % (
            len(errors), "; ".join("%s: %s" % (m, str(err)[:100].replace("\n", " ")) for m, err in errors)),
            kind=kind)


class GeminiFallbackClient(FallbackChain):
    """Ordered list of Gemini models (the stage 7 client): a FallbackChain with one provider."""

    name = "gemini"

    def __init__(self, models, *, client_factory=None, **kw):
        names = list(models)
        if not names:
            raise ValueError("GeminiFallbackClient needs at least one model name")
        factory = client_factory or (lambda m: GeminiModelClient(model=m, **kw))
        super().__init__([{"provider": "gemini", "model": m, "make": (lambda m=m: factory(m))} for m in names])


# Presets so "groq" or "openrouter" in EXTRA_PROVIDERS needs only a key and a model list.
PROVIDER_PRESETS = {
    "groq": {"base_url": "https://api.groq.com/openai/v1", "key_env": "GROQ_API_KEY",
             "models": ["openai/gpt-oss-120b"]},
    "openrouter": {"base_url": "https://openrouter.ai/api/v1", "key_env": "OPENROUTER_API_KEY",
                   "models": ["nvidia/nemotron-3.5-super-vl:free", "baidu/ernie-5.5-flash-preview:free",
                              "google/gemma-4-31b-it:free"]},
}


def alt_provider_specs(environ):
    """Read EXTRA_PROVIDERS and per-provider settings from environ.

    For each name N (upper-cased, non-alphanumerics become _): N_BASE_URL (preset default),
    N_KEY_ENV (name of the variable holding the key; preset or N_API_KEY by default), N_MODELS
    (comma separated, required). A provider with no key, no models or no base URL is left out and
    reported. Returns (specs, skipped); specs hold the key value only in memory, never printed."""
    specs, skipped = [], []
    for name in parse_model_list(environ.get("EXTRA_PROVIDERS")):
        tag = "".join(ch if ch.isalnum() else "_" for ch in name).upper()
        preset = PROVIDER_PRESETS.get(name.lower(), {})
        base = (environ.get(tag + "_BASE_URL") or "").strip() or preset.get("base_url")
        key_env = (environ.get(tag + "_KEY_ENV") or "").strip() or preset.get("key_env") or (tag + "_API_KEY")
        models = parse_model_list(environ.get(tag + "_MODELS")) or list(preset.get("models") or [])
        key = (environ.get(key_env) or "").strip()
        if not base:
            skipped.append({"provider": name, "reason": "no base URL (set %s_BASE_URL)" % tag})
        elif not models:
            skipped.append({"provider": name, "reason": "no models (set %s_MODELS)" % tag})
        elif not key:
            skipped.append({"provider": name, "reason": "no API key in %s" % key_env})
        else:
            specs.append({"provider": name, "base_url": base, "key_env": key_env, "models": models, "key": key})
    return specs, skipped


# A chain of one entry has nowhere to fall back to, so every walkable failure
# (rate limit, overload, a malformed reply, an outage) ends the run. That is a
# production hazard worth saying out loud at start, and worth refusing.
MIN_CHAIN_ENTRIES = 2


def chain_entries(client):
    """How many (provider, model) entries a client can fall back through. A single
    client is one entry."""
    entries = getattr(client, "entries", None)
    return len(entries) if entries else 1


def provider_count_problem(client):
    """(warning, error) for a chain too short to fall back through.

    The warning is for any such chain, at start. The error is for a real provider
    client, where a production run must have somewhere to walk to; a mock client is
    never refused, it is not a production provider.
    """
    n = chain_entries(client)
    if n >= MIN_CHAIN_ENTRIES:
        return None, None
    label = "%s/%s" % (getattr(client, "provider", None) or getattr(client, "name", "?"),
                       getattr(client, "model", None) or "?")
    warn = ("model chain has one entry (%s): nothing to fall back to, so a retryable "
            "failure, a malformed reply or an outage ends the run" % label)
    if isinstance(client, MockModelClient):
        return warn, None
    err = ("a production run needs at least two providers in the chain, got 1 (%s); "
           "add a second model to GEMINI_MODELS or configure one with EXTRA_PROVIDERS" % label)
    return warn, err
