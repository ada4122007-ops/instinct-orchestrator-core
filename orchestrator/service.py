"""Long-running service: inbox directory -> orchestrator -> ModelWorkers -> results.

    python -m orchestrator.service config.json

Config (JSON; every key optional except paths default under ``base_dir``):
    base_dir            directory holding db/, inbox/, results/, work/ (default ".")
    model               "auto" (Gemini iff GEMINI_API_KEY is set, else mock),
                        "mock" or "gemini"
    workers             number of ModelWorker instances (default 2)
    max_queue           backpressure: stop ingesting while queued+running >= this (default 50)
    max_tasks_per_run   hard cap on tasks accepted by one run (default 1000)
    attempt_timeout     seconds per attempt (default 60)
    max_attempts        default attempts per task (default 3)
    lease_seconds, ownership_ttl, poll_interval
    shutdown_grace      seconds SIGTERM waits for in-flight work before re-queueing (default 10)
    exit_when_idle      exit once the inbox is empty and nothing is pending (default false)
    max_run_seconds     wall-clock limit for one run: after it the service stops intake, drains and
                        exits with reason time_limit (unfinished work is re-queued). Default none.
    gemini_model        Gemini model name (env GEMINI_MODEL also works)
    gemini_models       ordered list (or env GEMINI_MODELS, comma separated): fall back to the next
                        model on a retryable failure. Default chain: DEFAULT_MODEL_CHAIN.
    extra_workers       list of non-model workers, each run as a separate process:
                        {"id", "capabilities", "command", "max_concurrency", "env_allow",
                        "auth_key_env"}: auth_key_env names the environment variable holding
                        that worker's key, which signs its spec and its result.
                        A task that requires one of these capabilities is dispatched to it instead
                        of a model worker, so real work (a CLI agent, a build, a script) can run
                        behind the same queue, leases and verification as everything else.
    http                {"enabled": bool, "host", "port", "token_env"}. A loopback HTTP front
                        with four operations: submit, status, result, cancel. Off by default;
                        every request needs the bearer token in the named environment variable.
    redact              {"env": ["NAME", ...]}: environment variables whose values are
                        scrubbed from everything the service writes to disk (results,
                        rejection reasons, the status heartbeat), so a secret that reaches
                        a worker's output does not land in a file.
    effects             {"authorized": [{"kind", "target", "note", "at"}]}. A task that
                        declares an external effect (email, payment, publish, booking) is
                        refused at intake unless a matching authorization is recorded here,
                        and its idempotency key is derived from the effect, so a resubmission
                        of the same effect cannot produce a second one.
    analyst             {"enabled": bool, "timeout": seconds}. Off by default. When enabled,
                        the service registers an "analyst" verifier: one extra free-model read
                        that passes only if the call ran and the model said the answer holds.
                        A failure, an exhausted quota or an unparsable reply fails the task as
                        not_verified / did_not_run, never as a pass.
    verifiers           list of independent command verifiers registered by name:
                        {"name", "command", "timeout"}. Exit code 0 = pass. A task names one with
                        "verifier": "<name>" in its inbox file.
    mock_delay          seconds the mock client sleeps per call (testing; default 0)
    mock_reply          reply used by the mock client (default: echoes prompt as answer)

Queue protocol: drop ``<name>.json`` into inbox/ containing
    {"prompt": "...", "id": "optional-id", "max_attempts": n, "expected_answer": x,
     "requires": ["llm"], "verifier": "name"}
``requires`` names the capability a worker must have (default ``["llm"]``, the model
workers); ``verifier`` names a registered verifier (``command`` is the built-in one,
``expected_answer`` and any name from ``verifiers`` are also accepted).
The file is moved to inbox/accepted/ (or inbox/rejected/ if invalid) only AFTER the
task is durably submitted. Submission is idempotent by id, so a crash between submit
and move cannot duplicate or lose work. When a task reaches a terminal state the
service writes results/<id>.json: status "completed" (verified) or "failed" (with
failure kind and error). A failure is never written as completed.

State lives in the SQLite DB; a restart reopens it and the orchestrator's own
recovery re-queues work that was in flight.
"""
import json
import os
import re
import signal
import sys
import threading
import time

from .agent import ModelWorker, RESULT_ACCEPTANCE
from .modelclient import (GeminiModelClient, GeminiFallbackClient, MockModelClient, DEFAULT_KEY_ENV,
                          DEFAULT_MODEL_CHAIN, parse_model_list, FallbackChain, OpenAICompatClient,
                          alt_provider_specs)
from .orchestrator import Orchestrator, OwnershipError
from .policy import RetryPolicy
from . import redact as _redact_mod
from . import gate as _gate
from .verification import CommandVerifier, VerificationEngine
from .workers import ProcessRunner, ThreadRunner

DEFAULTS = {
    "base_dir": ".", "model": "auto", "workers": 2, "max_queue": 50,
    "max_tasks_per_run": 1000, "attempt_timeout": 60.0, "max_attempts": 3,
    "lease_seconds": 30.0, "ownership_ttl": None, "poll_interval": 0.05,
    "shutdown_grace": 10.0, "exit_when_idle": False, "mock_reply": None,
    "mock_delay": 0.0, "gemini_model": None, "gemini_models": None, "max_run_seconds": None,
    "extra_workers": [], "verifiers": [], "analyst": {"enabled": False, "timeout": 45.0},
    "gate": {"enabled": False, "reviewer_timeout": 25.0, "max_reviewer_calls": 40,
             "max_reviewer_chars": 400000},
    "effects": {"authorized": []}, "redact": {"env": []},
    "http": {"enabled": False, "host": "127.0.0.1", "port": 8765, "token_env": None},
}
_GATE_ACCEPTANCE = {"verifier": "callable", "name": _gate.GATE_NAME}
_ID_OK = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")


MAX_CONSECUTIVE_ERRORS = 20


class ConfigError(ValueError):
    pass


# Names the verification engine already owns: a config that registers one of these
# would silently replace a built-in check with something the operator did not mean.
RESERVED_VERIFIER_NAMES = frozenset({"accept", "schema", "callable", "command", "semantic", "prose", "gate"})


def _str_list(value, what):
    if not isinstance(value, list) or not value or not all(isinstance(v, str) and v for v in value):
        raise ConfigError("%s must be a non-empty list of non-empty strings" % what)
    return [str(v) for v in value]


_ENV_NAME = re.compile(r"^[A-Z_][A-Z0-9_]*$")


def _worker_secrets(value, where):
    """name -> absolute path of a file holding the value, read at dispatch.

    The path is validated here (a bad path must fail start-up, not the first task that
    needs the worker), but the value is only read when a task is dispatched: it goes
    into that child's environment and nowhere else. Never into the spec, a log or a
    result, so a worker cannot read another worker's secret off disk.
    """
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise ConfigError("%s must be an object of NAME -> path" % where)
    out = {}
    for name, path in value.items():
        if not isinstance(name, str) or not _ENV_NAME.match(name):
            raise ConfigError("%s: %r is not an environment variable name" % (where, name))
        if not isinstance(path, str) or not os.path.isabs(path):
            raise ConfigError("%s.%s must be an absolute path" % (where, name))
        if not os.path.isfile(path):
            raise ConfigError("%s.%s: no such file: %s" % (where, name, path))
        out[name] = path
    return out


def _extra_workers(value):
    """Validate and normalise the non-model worker list. Every field is checked here so a
    bad config fails at start-up, not on the first task that needs the worker."""
    if not isinstance(value, list):
        raise ConfigError("extra_workers must be a list")
    out, seen = [], set()
    for i, item in enumerate(value):
        where = "extra_workers[%d]" % i
        if not isinstance(item, dict):
            raise ConfigError("%s must be an object" % where)
        unknown = sorted(set(item) - {"id", "capabilities", "command", "max_concurrency",
                                      "env_allow", "auth_key_env", "secrets"})
        if unknown:
            raise ConfigError("%s: unknown keys: %s" % (where, ", ".join(unknown)))
        wid = item.get("id")
        if not isinstance(wid, str) or not _ID_OK.match(wid):
            raise ConfigError("%s: id must match %s" % (where, _ID_OK.pattern))
        if re.match(r"^agent-\d+$", wid):
            raise ConfigError("%s: id %r collides with a model worker name" % (where, wid))
        if wid in seen:
            raise ConfigError("%s: duplicate worker id %r" % (where, wid))
        seen.add(wid)
        caps = _str_list(item.get("capabilities"), where + ".capabilities")
        cmd = _str_list(item.get("command"), where + ".command")
        mc = item.get("max_concurrency", 1)
        if isinstance(mc, bool) or not isinstance(mc, int) or mc < 1:
            raise ConfigError("%s.max_concurrency must be an int >= 1" % where)
        env = item.get("env_allow")
        if env is not None:
            env = _str_list(env, where + ".env_allow")
        key_env = item.get("auth_key_env")
        if key_env is not None and (not isinstance(key_env, str) or not key_env):
            raise ConfigError("%s.auth_key_env must be an environment variable name" % where)
        out.append({"id": wid, "capabilities": caps, "command": cmd,
                    "max_concurrency": mc, "env_allow": env, "auth_key_env": key_env,
                    "secrets": _worker_secrets(item.get("secrets"), where + ".secrets")})
    return out


def _verifiers(value):
    if not isinstance(value, list):
        raise ConfigError("verifiers must be a list")
    out, seen = [], set()
    for i, item in enumerate(value):
        where = "verifiers[%d]" % i
        if not isinstance(item, dict):
            raise ConfigError("%s must be an object" % where)
        unknown = sorted(set(item) - {"name", "command", "timeout"})
        if unknown:
            raise ConfigError("%s: unknown keys: %s" % (where, ", ".join(unknown)))
        name = item.get("name")
        if not isinstance(name, str) or not name.strip():
            raise ConfigError("%s.name must be a non-empty string" % where)
        if name in RESERVED_VERIFIER_NAMES:
            raise ConfigError("%s.name %r is a built-in verifier and cannot be replaced" % (where, name))
        if name in seen:
            raise ConfigError("%s: duplicate verifier name %r" % (where, name))
        seen.add(name)
        cmd = _str_list(item.get("command"), where + ".command")
        timeout = item.get("timeout", 30.0)
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
            raise ConfigError("%s.timeout must be a number > 0" % where)
        out.append({"name": name, "command": cmd, "timeout": float(timeout)})
    return out


def _http(value):
    if not isinstance(value, dict):
        raise ConfigError("http must be an object")
    unknown = sorted(set(value) - {"enabled", "host", "port", "token_env"})
    if unknown:
        raise ConfigError("http: unknown keys: %s" % ", ".join(unknown))
    enabled = value.get("enabled", False)
    if not isinstance(enabled, bool):
        raise ConfigError("http.enabled must be true or false")
    host = value.get("host", "127.0.0.1")
    if not isinstance(host, str) or not host:
        raise ConfigError("http.host must be a non-empty string")
    port = value.get("port", 8765)
    if isinstance(port, bool) or not isinstance(port, int) or not (1 <= port <= 65535):
        raise ConfigError("http.port must be an integer between 1 and 65535")
    token_env = value.get("token_env")
    if token_env is not None and (not isinstance(token_env, str) or not token_env):
        raise ConfigError("http.token_env must be an environment variable name")
    if enabled and not token_env:
        # An unauthenticated control surface is not something to start by accident.
        raise ConfigError("http.enabled requires http.token_env: the API needs a token")
    return {"enabled": enabled, "host": host, "port": port, "token_env": token_env}


def _redact(value):
    if not isinstance(value, dict):
        raise ConfigError("redact must be an object")
    unknown = sorted(set(value) - {"env"})
    if unknown:
        raise ConfigError("redact: unknown keys: %s" % ", ".join(unknown))
    names = value.get("env", [])
    if not isinstance(names, list) or not all(isinstance(n, str) and n for n in names):
        raise ConfigError("redact.env must be a list of environment variable names")
    return {"env": list(names)}


EFFECT_KINDS = ("email", "payment", "publish", "booking")


def _effects(value):
    """Authorizations for effects outside the system. Empty by default: an effect task is
    refused until the operator records a matching authorization."""
    if not isinstance(value, dict):
        raise ConfigError("effects must be an object")
    unknown = sorted(set(value) - {"authorized"})
    if unknown:
        raise ConfigError("effects: unknown keys: %s" % ", ".join(unknown))
    authorized = value.get("authorized", [])
    if not isinstance(authorized, list):
        raise ConfigError("effects.authorized must be a list")
    out = []
    for i, item in enumerate(authorized):
        where = "effects.authorized[%d]" % i
        if not isinstance(item, dict):
            raise ConfigError("%s must be an object" % where)
        unknown = sorted(set(item) - {"kind", "target", "note", "at"})
        if unknown:
            raise ConfigError("%s: unknown keys: %s" % (where, ", ".join(unknown)))
        kind, target = item.get("kind"), item.get("target")
        if kind not in EFFECT_KINDS:
            raise ConfigError("%s.kind must be one of %s" % (where, list(EFFECT_KINDS)))
        if not isinstance(target, str) or not target.strip():
            raise ConfigError("%s.target must be a non-empty string" % where)
        out.append({"kind": kind, "target": target.strip(),
                    "note": str(item.get("note") or ""), "at": str(item.get("at") or "")})
    return {"authorized": out}


def _analyst(value):
    """The analyst is opt-in: absent or disabled means the verifier is not registered at all,
    so a task naming it fails as an unknown verifier instead of passing unchecked."""
    if not isinstance(value, dict):
        raise ConfigError("analyst must be an object")
    unknown = sorted(set(value) - {"enabled", "timeout"})
    if unknown:
        raise ConfigError("analyst: unknown keys: %s" % ", ".join(unknown))
    enabled = value.get("enabled", False)
    if not isinstance(enabled, bool):
        raise ConfigError("analyst.enabled must be true or false")
    timeout = value.get("timeout", 45.0)
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
        raise ConfigError("analyst.timeout must be a number > 0")
    return {"enabled": enabled, "timeout": float(timeout)}


def _gate_cfg(value):
    """The completion gate (see orchestrator/gate.py). When enabled, no task completes without
    deterministic checks and an independent reviewer passing it, and every result says so."""
    if not isinstance(value, dict):
        raise ConfigError("gate must be an object")
    unknown = sorted(set(value) - set(DEFAULTS["gate"]))
    if unknown:
        raise ConfigError("gate: unknown keys: %s" % ", ".join(unknown))
    out = dict(DEFAULTS["gate"])
    out.update(value)
    if not isinstance(out["enabled"], bool):
        raise ConfigError("gate.enabled must be true or false")
    for k in ("reviewer_timeout", "max_reviewer_calls", "max_reviewer_chars"):
        v = out[k]
        if isinstance(v, bool) or not isinstance(v, (int, float)) or v <= 0:
            raise ConfigError("gate.%s must be a number > 0" % k)
    return out


def load_config(path_or_dict):
    if isinstance(path_or_dict, dict):
        raw = dict(path_or_dict)
    else:
        try:
            with open(path_or_dict) as f:
                raw = json.load(f)
        except (OSError, ValueError) as e:
            raise ConfigError("cannot read config %s: %s" % (path_or_dict, e))
    if not isinstance(raw, dict):
        raise ConfigError("config must be a JSON object")
    unknown = sorted(set(raw) - set(DEFAULTS))
    if unknown:
        raise ConfigError("unknown config keys: %s" % unknown)
    cfg = dict(DEFAULTS)
    cfg.update(raw)
    if cfg["model"] not in ("auto", "mock", "gemini"):
        raise ConfigError("model must be auto, mock or gemini")
    for k in ("workers", "max_queue", "max_tasks_per_run", "max_attempts"):
        if isinstance(cfg[k], bool) or not isinstance(cfg[k], int) or cfg[k] < 1:
            raise ConfigError("%s must be an int >= 1" % k)
    if cfg["max_run_seconds"] is not None and (
            isinstance(cfg["max_run_seconds"], bool) or not isinstance(cfg["max_run_seconds"], (int, float))
            or cfg["max_run_seconds"] <= 0):
        raise ConfigError("max_run_seconds must be a number > 0 or null")
    for k in ("attempt_timeout", "lease_seconds", "poll_interval", "shutdown_grace"):
        if isinstance(cfg[k], bool) or not isinstance(cfg[k], (int, float)) or cfg[k] <= 0:
            raise ConfigError("%s must be a number > 0" % k)
    cfg["extra_workers"] = _extra_workers(cfg["extra_workers"])
    cfg["verifiers"] = _verifiers(cfg["verifiers"])
    cfg["analyst"] = _analyst(cfg["analyst"])
    cfg["gate"] = _gate_cfg(cfg["gate"])
    cfg["effects"] = _effects(cfg["effects"])
    cfg["redact"] = _redact(cfg["redact"])
    cfg["http"] = _http(cfg["http"])
    base = os.path.abspath(cfg["base_dir"])
    cfg["base_dir"] = base
    cfg["db_path"] = os.path.join(base, "db", "state.db")
    cfg["inbox"] = os.path.join(base, "inbox")
    cfg["results"] = os.path.join(base, "results")
    cfg["workdir"] = os.path.join(base, "work")
    return cfg


def gemini_model_list(cfg, environ):
    """Precedence: cfg gemini_models, cfg gemini_model, env GEMINI_MODELS, env GEMINI_MODEL,
    then the default fallback chain."""
    for value in (cfg.get("gemini_models"), cfg.get("gemini_model"),
                  environ.get("GEMINI_MODELS"), environ.get("GEMINI_MODEL")):
        if isinstance(value, (list, tuple)):
            value = ",".join(str(v) for v in value)
        names = parse_model_list(value)
        if names:
            return names
    return list(DEFAULT_MODEL_CHAIN)


def real_provider_available(environ):
    """True if a Gemini key or at least one fully configured extra provider is in environ."""
    if (environ.get(DEFAULT_KEY_ENV) or "").strip():
        return True
    return bool(alt_provider_specs(environ)[0])


def build_pinned_provider_client(ref, environ=None):
    """'groq/openai/gpt-oss-120b' -> an OpenAICompatClient for that one model when 'groq' is a
    configured extra provider (EXTRA_PROVIDERS, key present). Returns None when the prefix is not
    a configured provider, so the caller falls back to the Gemini meaning of the name."""
    environ = os.environ if environ is None else environ
    if "/" not in (ref or ""):
        return None
    prov, model = ref.split("/", 1)
    specs, _ = alt_provider_specs(environ)
    for sp in specs:
        if sp["provider"].lower() == prov.strip().lower() and model.strip():
            return OpenAICompatClient(base_url=sp["base_url"], model=model.strip(), provider=sp["provider"],
                                      api_key=sp["key"], key_env=sp["key_env"])
    return None


def build_client(cfg, environ=None):
    environ = os.environ if environ is None else environ
    has_key = bool((environ.get(DEFAULT_KEY_ENV) or "").strip())
    mode = cfg["model"]
    specs, skipped = alt_provider_specs(environ)
    use_gemini = mode == "gemini" or (mode == "auto" and has_key)
    if use_gemini or (mode == "auto" and specs):
        models = gemini_model_list(cfg, environ) if use_gemini else []
        if use_gemini and not specs:
            if len(models) == 1:
                return GeminiModelClient(model=models[0])      # single-model behaviour, unchanged
            return GeminiFallbackClient(models)
        entries = [{"provider": "gemini", "model": m, "make": (lambda m=m: GeminiModelClient(model=m))}
                   for m in models]
        for sp in specs:
            for m in sp["models"]:
                entries.append({"provider": sp["provider"], "model": m,
                                "make": (lambda sp=sp, m=m: OpenAICompatClient(
                                    base_url=sp["base_url"], model=m, provider=sp["provider"],
                                    api_key=sp["key"], key_env=sp["key_env"]))})
        chain = FallbackChain(entries)
        chain.skipped_providers = skipped
        return chain
    reply = cfg.get("mock_reply")
    if reply is None:
        base = lambda prompt: json.dumps({"answer": prompt})  # noqa: E731
    else:
        base = lambda prompt: reply  # noqa: E731
    delay = float(cfg.get("mock_delay") or 0)

    def default(prompt):
        if delay:
            time.sleep(delay)
        return base(prompt)
    return MockModelClient(default=default)


def _atomic_json(path, obj):
    tmp = "%s.tmp-%d" % (path, os.getpid())
    with open(tmp, "w") as f:
        json.dump(obj, f, sort_keys=True, default=str)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


class Service:
    def __init__(self, config, client=None):
        self.cfg = load_config(config)
        for d in (os.path.dirname(self.cfg["db_path"]), self.cfg["inbox"],
                  os.path.join(self.cfg["inbox"], "accepted"),
                  os.path.join(self.cfg["inbox"], "rejected"),
                  self.cfg["results"], self.cfg["workdir"]):
            os.makedirs(d, exist_ok=True)
        self.client = client or build_client(self.cfg)
        self.stop_event = threading.Event()
        self.extra_verifiers = {}
        self.analyst = None
        self.reviewer = None
        self.feedback = {}
        self.httpd = None
        self.http_thread = None
        self.secrets = _redact_mod.collect(os.environ, self.cfg["redact"]["env"])
        self.accepted_this_run = 0
        self.exit_reason = None
        self.orch = None
        self.started_at = time.time()
        self.last_error = None
        self.error_count = 0
        self._consecutive_errors = 0
        self._status_written = 0.0
        self.status_path = os.path.join(self.cfg["base_dir"], "status.json")

    # -- lifecycle ------------------------------------------------------
    def _open(self):
        """Open the orchestrator. After a hard crash the dead owner's lease must
        expire first, so wait (bounded by the ownership TTL) instead of dying."""
        c = self.cfg
        ttl = c["ownership_ttl"] if c["ownership_ttl"] else max(30.0, 3.0 * c["lease_seconds"])
        end = time.monotonic() + ttl + 5.0
        while True:
            try:
                self._open_once()
                return
            except OwnershipError:
                try:
                    self.orch.close(graceful=False)
                except Exception:
                    pass
                if self.stop_event.is_set() or time.monotonic() >= end:
                    raise
                time.sleep(0.2)

    def _open_once(self):
        c = self.cfg
        self.orch = Orchestrator(
            c["db_path"], lease_seconds=c["lease_seconds"], max_inflight=c["workers"],
            aging_interval=0, workdir=c["workdir"], poll_interval=c["poll_interval"],
            ownership_ttl=c["ownership_ttl"],
            default_attempt_timeout=c["attempt_timeout"],
            retry_policy=RetryPolicy(base=1.0, factor=2.0, max_delay=30.0),
            verification=VerificationEngine(
                timeout=30.0 + (2 * c["gate"]["reviewer_timeout"] if c["gate"]["enabled"] else 0)))
        self.orch.start()
        if c["gate"]["enabled"]:
            worker = _gate.FeedbackWorker(self.client, self.feedback)
        else:
            worker = ModelWorker(self.client)
        for i in range(c["workers"]):
            self.orch.register_worker("agent-%d" % i, capabilities=["llm"], max_concurrency=1,
                                      runner=ThreadRunner(worker))
        for w in c["extra_workers"]:
            kwargs = {}
            if w["env_allow"] is not None:
                kwargs["env_allow"] = w["env_allow"]
            if w.get("auth_key_env"):
                key = (os.environ.get(w["auth_key_env"]) or "").strip()
                if len(key) < 8:
                    raise ConfigError("worker %r: %s is missing or shorter than 8 characters"
                                      % (w["id"], w["auth_key_env"]))
                kwargs["auth_key"] = key
            if w.get("secrets"):
                kwargs["secrets"] = w["secrets"]
                kwargs["on_secret"] = self.learn_secret
            self.orch.register_worker(w["id"], capabilities=w["capabilities"],
                                      max_concurrency=w["max_concurrency"],
                                      runner=ProcessRunner(w["command"], **kwargs))

    def learn_secret(self, value):
        """Add a value read at dispatch to the redaction set.

        A secret handed to a worker can come back in a worker's output, an error string
        or a provider message. The redactor already scrubs the values named in
        redact.env; this is how a run-time secret joins that set the moment it is used.
        """
        value = (value or "").strip()
        if len(value) < _redact_mod.MIN_SECRET_LEN:
            return
        if value not in self.secrets:
            self.secrets = sorted(self.secrets + [value], key=len, reverse=True)

    def request_stop(self, *_):
        self.stop_event.set()

    def install_signal_handlers(self):
        signal.signal(signal.SIGTERM, self.request_stop)
        signal.signal(signal.SIGINT, self.request_stop)

    # -- queue ----------------------------------------------------------
    def _load_depth(self):
        c = self.orch.core.counts()
        return int(c.get("queued", 0)) + int(c.get("running", 0))

    def _reject(self, path, reason):
        dst = os.path.join(self.cfg["inbox"], "rejected", os.path.basename(path))
        _atomic_json(dst + ".reason",
                     {"reason": _redact_mod.text(str(reason), self.secrets)})
        os.replace(path, dst)

    def _prepare(self, doc, fallback_id):
        """Apply every intake rule to one document and return what to submit.

        Shared by the inbox directory and the HTTP API so a submission cannot skip a
        rule by taking the other door. Raises ValueError with the reason it is refused.
        """
        if not isinstance(doc, dict):
            raise ValueError("task file must be a JSON object")
        prompt = doc.get("prompt")
        if not isinstance(prompt, str) or not prompt.strip():
            raise ValueError("task needs a non-empty 'prompt'")
        tid = str(doc.get("id") or fallback_id)
        if not _ID_OK.match(tid):
            raise ValueError("bad task id %r" % tid)
        payload = {"prompt": prompt}
        checks = _gate.parse_checks(doc)
        gated = self.cfg["gate"]["enabled"]
        requires = doc.get("requires")
        if requires is None:
            requires = ["llm"]
        elif (not isinstance(requires, list) or not requires
              or not all(isinstance(r, str) and r for r in requires)):
            raise ValueError("'requires' must be a non-empty list of strings")
        # The model result schema (which requires a "model" key) only fits a model
        # worker; a process worker returns whatever its program returns.
        acceptance = RESULT_ACCEPTANCE if "llm" in requires else {"verifier": "accept"}
        if "expected_answer" in doc:
            payload["expected_answer"] = doc["expected_answer"]
            acceptance = {"verifier": "callable", "name": "expected_answer"}
        elif doc.get("acceptance_name"):
            acceptance = {"verifier": "callable", "name": str(doc["acceptance_name"])}
        elif doc.get("verifier"):
            acceptance = {"verifier": str(doc["verifier"])}
        if gated:
            # Nothing completes on a shape check. A model task goes through the gate (code
            # checks, then an independent reviewer); an explicit stronger verifier is kept.
            explicit = doc.get("acceptance_name") or doc.get("verifier")
            if explicit in _gate.WEAK_VERIFIERS:
                raise ValueError("verifier %r only checks the shape of a result; with the "
                                 "completion gate on, a task must be verified for real" % explicit)
            if not explicit:
                if "llm" not in requires:
                    raise ValueError("a task that needs %s has no verifier: name one with 'verifier'"
                                     % requires)
                payload["checks"] = checks
                acceptance = dict(_GATE_ACCEPTANCE)
        elif checks:
            payload["checks"] = checks
        attempts = int(doc.get("max_attempts") or self.cfg["max_attempts"])
        effect = doc.get("effect")
        if effect is not None:
            if not isinstance(effect, dict):
                raise ValueError("'effect' must be an object")
            kind, target = effect.get("kind"), effect.get("target")
            if kind not in EFFECT_KINDS:
                raise ValueError("effect.kind must be one of %s" % list(EFFECT_KINDS))
            if not isinstance(target, str) or not target.strip():
                raise ValueError("effect.target must be a non-empty string")
            allowed = any(a["kind"] == kind and a["target"] == target.strip()
                          for a in self.cfg["effects"]["authorized"])
            if not allowed:
                raise ValueError("effect not authorized: %s on %s" % (kind, target))
            payload["effect"] = {"kind": kind, "target": target.strip()}
        return tid, payload, requires, acceptance, attempts

    def _reject_document(self, tid, doc, reason):
        """Keep the record of a refused submission, the same way the inbox does."""
        rejected = os.path.join(self.cfg["inbox"], "rejected")
        os.makedirs(rejected, exist_ok=True)
        path = os.path.join(rejected, tid + ".json")
        with open(path, "w") as f:
            json.dump(doc, f, sort_keys=True)
        _atomic_json(path + ".reason",
                     {"reason": _redact_mod.text(str(reason), self.secrets)})

    def ingest(self):
        """Move valid inbox files into the durable queue, honouring backpressure
        and the per-run cap. Returns number accepted."""
        n = 0
        names = sorted(x for x in os.listdir(self.cfg["inbox"])
                       if x.endswith(".json") and os.path.isfile(os.path.join(self.cfg["inbox"], x)))
        for name in names:
            if self.stop_event.is_set():
                break
            if self.accepted_this_run >= self.cfg["max_tasks_per_run"]:
                break
            if self._load_depth() >= self.cfg["max_queue"]:
                break  # backpressure: leave the rest on disk
            path = os.path.join(self.cfg["inbox"], name)
            try:
                with open(path) as f:
                    doc = json.load(f)
                tid, payload, requires, acceptance, attempts = self._prepare(doc, name[:-5])
            except (OSError, ValueError, TypeError) as e:
                try:
                    self._reject(path, str(e))
                except OSError:
                    pass
                continue
            existed = self._exists(tid)
            if not existed:
                # An effect task is identified by the effect itself, not by the inbox
                # file: two submissions of the same effect must not produce two effects.
                if "effect" in payload:
                    idem = "effect:%s:%s" % (payload["effect"]["kind"], payload["effect"]["target"])
                else:
                    idem = "inbox:" + tid
                result = self.orch.submit(payload, requires=requires, acceptance=acceptance,
                                          attempt_timeout=self.cfg["attempt_timeout"],
                                          max_attempts=attempts, idem_key=idem, task_id=tid,
                                          max_verification_failures=(
                                              _gate.MAX_GATE_FAILURES if acceptance == _GATE_ACCEPTANCE else None))
                if not getattr(result, "created", True):
                    self._reject(path, "effect already delivered by task %s"
                                 % getattr(result, "task_id", "?"))
                    continue
                self.accepted_this_run += 1
                n += 1
            os.replace(path, os.path.join(self.cfg["inbox"], "accepted", name))
        return n

    # -- API surface (used by orchestrator.http_api) -----------------------
    def enqueue_document(self, tid, doc):
        """Submit through the same inbox file the directory protocol uses, so every rule
        the service already enforces applies to an API submission too. Raises ValueError
        with the reason when the document would be refused, and keeps the rejected record,
        so a caller is never told "submitted" for something that was thrown away."""
        try:
            self._prepare(doc, tid)
        except (ValueError, TypeError) as e:
            self._reject_document(tid, doc, str(e))
            raise
        path = os.path.join(self.cfg["inbox"], tid + ".json")
        tmp = path + ".tmp-%d" % os.getpid()
        with open(tmp, "w") as f:
            json.dump(doc, f)
        os.replace(tmp, path)

    def task_status(self, tid):
        try:
            row = self.orch.core.get(tid)
        except Exception:
            return None
        if row is None:
            return None
        out = {"id": tid, "status": row["status"], "attempts": row["attempts"]}
        if row["status"] == "failed" and row.get("error"):
            out["error"] = row["error"]
        return out

    def task_result(self, tid):
        path = os.path.join(self.cfg["results"], tid + ".json")
        try:
            with open(path) as f:
                return json.load(f)
        except (OSError, ValueError):
            return None

    def cancel_task(self, tid):
        try:
            return bool(self.orch.cancel(tid))
        except Exception:
            return False

    def _exists(self, tid):
        try:
            self.orch.core.get(tid)
            return True
        except Exception:
            return False

    # -- results ----------------------------------------------------------
    def export_results(self):
        for meta in self.orch.store.all_tasks():
            tid = meta["task_id"]
            out = os.path.join(self.cfg["results"], tid + ".json")
            if os.path.exists(out):
                continue
            row = self.orch.core.get(tid)
            if row["status"] not in ("completed", "failed"):
                continue
            doc = {"id": tid, "status": row["status"], "attempts": row["attempts"]}
            if row["status"] == "completed":
                r = json.loads(row["result"]) if row["result"] else {}
                doc["output"] = r.get("output")
                doc["verification"] = r.get("verification")
            else:
                doc["failure_kind"] = meta.get("last_failure_kind")
                doc["error"] = row.get("error") if hasattr(row, "get") else None
            rows = self.orch.store.verifications_for(tid)
            rec = _gate.verification_record(rows)
            if doc["status"] != "completed" and not rows:
                rec["reason"] = "the task failed before any verification ran"
            if doc["status"] == "completed" and self.cfg["gate"]["enabled"] and not rec["verified"]:
                # Defence in depth: the intake rules already route every task through the
                # gate, so this is unreachable unless something bypassed them. It must never
                # be written as a success.
                doc["status"] = "failed"
                doc["failure_kind"] = "not_verified"
                doc["error"] = "finished without a real verification: " + rec["reason"]
                doc["unverified_output"] = doc.pop("output", None)
            doc["verified"] = bool(rec["verified"]) and doc["status"] == "completed"
            doc["verifier"] = rec["verifier"]
            doc["reason"] = rec["reason"]
            doc["checks"] = rec["checks"]
            if "reviewer" in rec:
                doc["reviewer"] = rec["reviewer"]
            if self.secrets:
                doc = _redact_mod.walk(doc, self.secrets)
            _atomic_json(out, doc)

    # -- health file ------------------------------------------------------
    def write_status(self, state="running", force=False):
        """Heartbeat for orchestrator.status: pid, liveness time, last error."""
        now = time.time()
        if not force and now - self._status_written < 1.0:
            return
        self._status_written = now
        try:
            _atomic_json(self.status_path, {
                "pid": os.getpid(), "state": state, "started_at": self.started_at,
                "updated_at": now, "model": self.client.name,
                "workers": self.cfg["workers"], "accepted_this_run": self.accepted_this_run,
                "analyst": bool(self.cfg["analyst"]["enabled"]),
                "max_tasks_per_run": self.cfg["max_tasks_per_run"],
                "last_error": self.last_error, "error_count": self.error_count})
        except OSError:
            pass

    def _note_error(self, e):
        self.error_count += 1
        self._consecutive_errors += 1
        self.last_error = {"at": time.time(), "type": type(e).__name__,
                           "message": _redact_mod.text(str(e)[:500], self.secrets)}

    # -- main loop --------------------------------------------------------
    def _inbox_pending(self):
        return any(x.endswith(".json") for x in os.listdir(self.cfg["inbox"])
                   if os.path.isfile(os.path.join(self.cfg["inbox"], x)))

    def run(self):
        self._open()
        self.orch.verifier.register_callable("expected_answer", _expected_answer)
        for name, fn in self.extra_verifiers.items():
            self.orch.verifier.register_callable(name, fn)
        for v in self.cfg["verifiers"]:
            # CommandVerifier carries the class name "command"; registering it under the
            # operator's name needs the instance name set, or every entry would replace
            # the same verifier and the tasks naming the others would fail as unavailable.
            verifier = CommandVerifier(v["command"], timeout=v["timeout"])
            verifier.name = v["name"]
            self.orch.verifier.register(verifier)
        if self.cfg["analyst"]["enabled"]:
            from .analyst import Analyst, make_verifier
            self.analyst = Analyst(self.client, enabled=True,
                                   timeout=self.cfg["analyst"]["timeout"])
            self.orch.verifier.register_callable("analyst", make_verifier(self.analyst))
        if self.cfg["gate"]["enabled"]:
            g = self.cfg["gate"]
            self.reviewer = _gate.Reviewer(self.client, timeout=g["reviewer_timeout"],
                                           max_calls=g["max_reviewer_calls"],
                                           max_chars=g["max_reviewer_chars"])
            self.orch.verifier.register_callable(_gate.GATE_NAME,
                                                 _gate.make_gate_verifier(self.reviewer, self.feedback))
        if self.cfg["http"]["enabled"]:
            from .http_api import serve as _serve_http
            token = (os.environ.get(self.cfg["http"]["token_env"]) or "").strip()
            if not token:
                raise ConfigError("http: %s is empty" % self.cfg["http"]["token_env"])
            self.httpd, self.http_thread = _serve_http(
                self, self.cfg["http"]["host"], self.cfg["http"]["port"], token)
        t0 = time.monotonic()
        self.write_status(force=True)
        try:
            while not self.stop_event.is_set():
                limit = self.cfg["max_run_seconds"]
                if limit and time.monotonic() - t0 > limit:
                    self.exit_reason = "time_limit"
                    break
                try:
                    self.ingest()
                    self.orch.tick()
                    self.export_results()
                    self._consecutive_errors = 0
                except OwnershipError:
                    raise  # another orchestrator owns the DB: die, supervisor decides
                except Exception as e:  # noqa: BLE001 - a bad pass must not kill the service
                    self._note_error(e)
                    self.write_status(force=True)
                    if self._consecutive_errors >= MAX_CONSECUTIVE_ERRORS:
                        self.exit_reason = "too_many_errors"
                        break
                    time.sleep(min(5.0, 0.1 * self._consecutive_errors))
                    continue
                self.write_status()
                cap = self.accepted_this_run >= self.cfg["max_tasks_per_run"]
                busy = self.orch.pending() and self.orch.progress_possible()
                if cap and not busy:
                    self.exit_reason = "task_cap_reached"
                    break
                if self.cfg["exit_when_idle"] and not busy and not self._inbox_pending():
                    self.exit_reason = "idle"
                    break
                time.sleep(self.cfg["poll_interval"])
            if self.exit_reason in (None, "time_limit"):
                self.exit_reason = self.exit_reason or "signal"
                self._drain()
        finally:
            self.export_results_safe()
            self.orch.close(graceful=True)  # in-flight leftovers: failed-with-retry => re-queued
            self.write_status(state="stopped", force=True)
        return self.exit_reason

    def _drain(self):
        self.write_status(state="draining", force=True)
        """After a stop request: no new intake; let in-flight attempts finish."""
        end = time.monotonic() + self.cfg["shutdown_grace"]
        while time.monotonic() < end:
            if not self.orch.store.live_assignments():
                break
            self.orch.tick(dispatch=False)
            time.sleep(self.cfg["poll_interval"])

    def export_results_safe(self):
        try:
            self.export_results()
        except Exception:
            pass


answers_match = _gate.answers_match
_as_number = _gate._as_number


def _expected_answer(ctx):
    got = ctx.result.get("answer") if isinstance(ctx.result, dict) else None
    exp = ctx.payload.get("expected_answer")
    ok = answers_match(got, exp)
    return ok, [] if ok else ["answer %r != expected %r" % (got, exp)]


def main(argv=None):
    argv = sys.argv if argv is None else argv
    if len(argv) < 2:
        print("usage: python -m orchestrator.service config.json", file=sys.stderr)
        return 2
    try:
        svc = Service(argv[1])
    except ConfigError as e:
        print("config error: %s" % e, file=sys.stderr)
        return 2
    svc.install_signal_handlers()
    print("service starting: model=%s" % svc.client.name, flush=True)
    reason = svc.run()
    print("service stopped: %s" % reason, flush=True)
    return 1 if reason == "too_many_errors" else 0


if __name__ == "__main__":
    raise SystemExit(main())
