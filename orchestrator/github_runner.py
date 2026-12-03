"""GitHub issues -> orchestrator -> verified comment. Standard library only.

    python -m orchestrator.github_runner

A GitHub issue with the task label is a task. One run:
  1. lists open issues with the label (oldest first),
  2. skips issues that already carry a result marker comment, are pull requests,
     or were opened by someone who is not allowed,
  3. takes at most MAX_ISSUES_PER_RUN of the rest and runs them through the real
     Service/Orchestrator path (workers, retries, verification),
  4. posts a comment per issue: the verified answer, or the honest failure with its
     failure_kind. The issue is closed ONLY when the result is verified.

Idempotency lives in the issue itself, not in local state (a CI runner starts empty):
every comment this tool posts begins with a hidden marker
    <!-- orchestrator-result:v1 issue=N status=completed|failed -->
Any issue that has a marker comment is never run again. A failed issue stays open
with its failure comment; delete that comment to make the next run retry it. If an
issue has a "completed" marker but is still open (the close call failed earlier),
the run only closes it.

Environment:
    GITHUB_TOKEN          required. Needs "issues: write" on the repo.
    GITHUB_REPOSITORY     required, "owner/name".
    GEMINI_API_KEY        required unless ALLOW_MOCK=1 (so a missing key fails loudly
                          instead of silently answering with the mock model).
    GEMINI_MODEL          optional model name.
    TASK_LABEL            label that marks a task issue (default "task").
    MAX_ISSUES_PER_RUN    cap on issues processed per run (default 5).
    ISSUE_TIMEOUT         seconds per model attempt (default 120).
    MAX_ATTEMPTS          attempts per issue (default 2).
    MAX_RUN_SECONDS       wall-clock limit for the whole run (default 600).
    ALLOWED_ISSUE_AUTHORS comma-separated logins allowed to create tasks. Default:
                          author_association OWNER, MEMBER or COLLABORATOR.
    GITHUB_API_URL        default https://api.github.com
    ALLOW_MOCK            "1" lets the run use the mock model (tests, dry runs).

Exit codes: 0 all fine, 1 at least one API or processing error, 2 bad configuration.
"""
import json
import os
import re
import shutil
import sys
import tempfile
import time
import uuid
import urllib.error
import urllib.parse
import urllib.request

from .agent import RESULT_ACCEPTANCE  # noqa: F401  (documented result contract)
from .modelclient import DEFAULT_KEY_ENV, model_label, provider_count_problem
from .pipeline import Pipeline
from .roles import REVIEW_PATHS
from .service import Service, build_client, build_pinned_provider_client, load_config, ConfigError, real_provider_available
from .submit import submit as submit_task

MARKER_RE = re.compile(r"<!--\s*orchestrator-result:v1\s+issue=(\d+)\s+status=(completed|failed)"
                       r"(?:\s+class=(retryable|terminal))?(?:\s+attempt=(\d+))?(?:\s+at=(\d+))?\s*-->")
# failure kinds a later run may succeed on. Everything else is terminal at once.
RETRYABLE_KINDS = frozenset(("retryable", "timeout", "api_error", "unreachable", "rate_limited",
                             "lease_expired", "worker_unavailable"))
TRUSTED_ASSOCIATIONS = ("OWNER", "MEMBER", "COLLABORATOR")
MAX_COMMENT_CHARS = 60000
MAX_BODY_CHARS = 20000
PROMPT_WRAPPER = ('Answer the task below. Reply as a JSON object {"answer": "<your answer as a '
                  'string>"} and nothing else.\n\nTask title: %s\n\nTask details:\n%s')


class RunnerConfigError(ValueError):
    pass


class GitHubError(Exception):
    def __init__(self, message, status=None):
        super().__init__(message)
        self.status = status


class GitHubAPI:
    """Minimal GitHub REST client. `opener(request, timeout=...)` is injectable."""

    def __init__(self, token, repo, base_url="https://api.github.com", opener=None, timeout=30):
        self.token = token
        self.repo = repo
        self.base = base_url.rstrip("/")
        self._opener = opener or urllib.request.urlopen
        self.timeout = timeout

    def request(self, method, path, body=None, params=None):
        url = self.base + path
        if params:
            url += "?" + urllib.parse.urlencode(params)
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(url, data=data, method=method, headers={
            "Authorization": "Bearer " + self.token,
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "orchestrator-github-runner",
            "Content-Type": "application/json"})
        try:
            resp = self._opener(req, timeout=self.timeout)
            raw = resp.read()
            close = getattr(resp, "close", None)
            if callable(close):
                close()
        except urllib.error.HTTPError as e:
            try:
                detail = e.read().decode("utf-8", "replace")[:300]
            except Exception:
                detail = ""
            raise GitHubError("GitHub API %s %s failed: HTTP %s %s" % (method, path, e.code, detail),
                              status=e.code)
        except (urllib.error.URLError, OSError) as e:
            raise GitHubError("GitHub API %s %s unreachable: %r" % (method, path, e))
        if not raw:
            return None
        try:
            return json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else raw)
        except ValueError as e:
            raise GitHubError("GitHub API %s %s returned invalid JSON: %s" % (method, path, e))

    def pages(self, path, params=None, max_pages=10):
        out = []
        for page in range(1, max_pages + 1):
            p = dict(params or {}, per_page=100, page=page)
            chunk = self.request("GET", path, params=p)
            if not isinstance(chunk, list):
                raise GitHubError("GitHub API GET %s returned %s, expected a list"
                                  % (path, type(chunk).__name__))
            out.extend(chunk)
            if len(chunk) < 100:
                break
        return out

    # convenience wrappers
    def open_task_issues(self, label):
        return self.pages("/repos/%s/issues" % self.repo,
                          {"state": "open", "labels": label, "sort": "created", "direction": "asc"},
                          max_pages=1)

    def comments(self, number):
        return self.pages("/repos/%s/issues/%d/comments" % (self.repo, number))

    def post_comment(self, number, body):
        return self.request("POST", "/repos/%s/issues/%d/comments" % (self.repo, number), {"body": body})

    def delete_comment(self, comment_id):
        return self.request("DELETE", "/repos/%s/issues/comments/%d" % (self.repo, comment_id))

    def close_issue(self, number):
        return self.request("PATCH", "/repos/%s/issues/%d" % (self.repo, number),
                            {"state": "closed", "state_reason": "completed"})


def _int_env(env, name, default, lo=1, hi=100000):
    raw = env.get(name)
    if raw is None or str(raw).strip() == "":
        return default
    try:
        v = int(str(raw).strip())
    except ValueError:
        raise RunnerConfigError("%s must be an integer, got %r" % (name, raw))
    if not lo <= v <= hi:
        raise RunnerConfigError("%s must be between %d and %d" % (name, lo, hi))
    return v


def _run_token(env):
    rid = re.sub(r"[^A-Za-z0-9_.-]", "", (env.get("GITHUB_RUN_ID") or "local"))[:20] or "local"
    return "%s-%s" % (rid, uuid.uuid4().hex[:8])


def settings(env):
    token = (env.get("GITHUB_TOKEN") or "").strip()
    if not token:
        raise RunnerConfigError("GITHUB_TOKEN is not set. In Actions pass "
                                "secrets.GITHUB_TOKEN with 'issues: write' permission.")
    repo = (env.get("GITHUB_REPOSITORY") or "").strip()
    if not re.match(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$", repo):
        raise RunnerConfigError("GITHUB_REPOSITORY must look like owner/name, got %r" % repo)
    allow_mock = env.get("ALLOW_MOCK") == "1"
    if not allow_mock and not real_provider_available(env):
        raise RunnerConfigError("%s is not set. Refusing to run: without it the system would "
                                "answer with the mock model. Add it as a repository secret (or configure an "
                                "extra provider: EXTRA_PROVIDERS, <NAME>_MODELS and its key)."
                                % DEFAULT_KEY_ENV)
    authors = [a.strip().lower() for a in (env.get("ALLOWED_ISSUE_AUTHORS") or "").split(",") if a.strip()]
    return {
        "token": token, "repo": repo, "allow_mock": allow_mock,
        "label": (env.get("TASK_LABEL") or "task").strip(),
        "max_runs": _int_env(env, "ISSUE_MAX_RUNS", 3, 1, 20),
        "claim_ttl_minutes": _int_env(env, "CLAIM_TTL_MINUTES", 20, 1, 240),
        "retry_cooldown_minutes": _int_env(env, "RETRY_COOLDOWN_MINUTES", 10, 0, 1440),
        "reviewer_model": (env.get("REVIEWER_MODEL") or "").strip(),
        "run_token": _run_token(env),
        "pipeline_labels": [l.strip() for l in (env.get("PIPELINE_LABELS") or "pipeline,deep").split(",")
                            if l.strip()],
        "pipeline_max_steps": _int_env(env, "PIPELINE_MAX_STEPS", 5, 1, 8),
        "pipeline_max_calls": _int_env(env, "PIPELINE_MAX_CALLS", 16, 2, 100),
        "pipeline_max_seconds": _int_env(env, "PIPELINE_MAX_SECONDS", 300, 10, 3600),
        "max_issues": _int_env(env, "MAX_ISSUES_PER_RUN", 5, 1, 50),
        "issue_timeout": _int_env(env, "ISSUE_TIMEOUT", 120, 1, 3600),
        "max_attempts": _int_env(env, "MAX_ATTEMPTS", 2, 1, 10),
        "max_run_seconds": _int_env(env, "MAX_RUN_SECONDS", 600, 10, 20000),
        "authors": authors,
        "api_url": (env.get("GITHUB_API_URL") or "https://api.github.com").strip(),
    }


def neutralize(text):
    """Stop model/issue text from pinging people or teams."""
    return str(text).replace("@", "@\u200b")


def marker(number, status, cls=None, attempt=None, at=None):
    extra = ""
    if cls:
        extra += " class=%s" % cls
    if attempt:
        extra += " attempt=%d" % attempt
    if at:
        extra += " at=%d" % int(at)
    return "<!-- orchestrator-result:v1 issue=%d status=%s%s -->" % (number, status, extra)


def last_retry_at(comments, number):
    """Epoch seconds of the newest retryable failure comment that recorded a time, else None."""
    best = None
    for c in comments:
        for m in MARKER_RE.finditer((c or {}).get("body") or ""):
            if int(m.group(1)) == number and m.group(2) == "failed" and m.group(3) == "retryable" and m.group(5):
                best = max(best or 0, int(m.group(5)))
    return best


def scan_markers(comments, number):
    """-> (completed, terminal, failures). A legacy failed marker (no class) is terminal.
    `failures` is the highest attempt number recorded by retryable failure comments."""
    completed = terminal = False
    failures = 0
    for c in comments:
        for m in MARKER_RE.finditer((c or {}).get("body") or ""):
            if int(m.group(1)) != number:
                continue
            if m.group(2) == "completed":
                completed = True
            elif m.group(3) == "retryable":
                failures = max(failures, int(m.group(4) or 1))
            else:
                terminal = True
                failures = max(failures, int(m.group(4) or 1))
    return completed, terminal, failures


CLAIM_RE = re.compile(r"<!--\s*orchestrator-claim:v1\s+issue=(\d+)\s+run=([A-Za-z0-9_.-]+)\s+at=(\d+)\s*-->")


def claim_marker(number, token, now):
    return "<!-- orchestrator-claim:v1 issue=%d run=%s at=%d -->" % (number, token, int(now))


def claim_comment(number, token, now, ttl_minutes):
    return "\n".join([claim_marker(number, token, now),
                      "A run is working on this issue now. This note disappears when the result is "
                      "posted, and expires on its own after %d minutes if the run dies." % ttl_minutes])


def active_claim_owner(comments, number, now, ttl_seconds):
    """Run token of the oldest live claim, or None. A result comment (completed or failed)
    posted after a claim supersedes it; a claim older than the TTL (crashed run) is ignored."""
    live = []
    for c in comments:
        body = (c or {}).get("body") or ""
        # position matters inside one comment too, but claims and results never share a comment
        if MARKER_RE.search(body):
            live = []
        for m in CLAIM_RE.finditer(body):
            if int(m.group(1)) == number and now - int(m.group(3)) < ttl_seconds:
                live.append(m.group(2))
    return live[0] if live else None


def is_retryable(result):
    return (result.get("failure_kind") or "") in RETRYABLE_KINDS


def find_marker(comments, number):
    """Return 'completed', 'failed' or None. A completed marker wins."""
    found = None
    for c in comments:
        for m in MARKER_RE.finditer((c or {}).get("body") or ""):
            if int(m.group(1)) == number:
                if m.group(2) == "completed":
                    return "completed"
                found = "failed"
    return found


def author_allowed(issue, cfg):
    login = ((issue.get("user") or {}).get("login") or "").lower()
    if cfg["authors"]:
        return login in cfg["authors"]
    return issue.get("author_association") in TRUSTED_ASSOCIATIONS


def build_prompt(issue):
    title = (issue.get("title") or "").strip()
    body = (issue.get("body") or "").strip() or "(no details)"
    return PROMPT_WRAPPER % (title, body)


def _answer_text(answer):
    if isinstance(answer, str):
        return answer
    return "```json\n%s\n```" % json.dumps(answer, indent=2, sort_keys=True)


def _fallback_text(fbs):
    return "; ".join("`%s` skipped (%s)" % (model_label(f.get("provider"), f.get("model")), f.get("kind"))
                     for f in fbs or [])


def completed_comment(number, result, model_name):
    out = result.get("output") or {}
    used = model_label(out.get("provider_used"), out.get("model_used")) if out.get("model_used") else model_name
    note = " (fell back: %s)" % _fallback_text(out["fallbacks"]) if out.get("fallbacks") else ""
    ver = result.get("verification") or {}
    answer = neutralize(_answer_text(out.get("answer")))
    if len(answer) > MAX_COMMENT_CHARS:
        answer = answer[:MAX_COMMENT_CHARS] + "\n\n[truncated]"
    return "\n".join([
        marker(number, "completed"),
        "**Answer** (verified)", "", answer, "", "---",
        "model `%s`%s · verifier `%s` passed · attempts %s · task `issue-%d`"
        % (used, note, ver.get("verifier"), result.get("attempts"), number)])


def _failure_header(result, cls, attempt, max_runs):
    if cls == "retryable":
        return ["**Temporary failure** (attempt %d of %d). This is a retryable error, so the next "
                "scheduled run will try this issue again automatically." % (attempt, max_runs), ""]
    if is_retryable(result):
        return ["**Gave up after %d of %d attempts.** The error was temporary each time, but it kept "
                "happening." % (attempt, max_runs), ""]
    return ["**Terminal failure** (attempt %d). This kind of failure will not be retried automatically."
            % attempt, ""]


def _failure_footer(cls, cooldown=0):
    if cls == "retryable":
        gap = " No sooner than %d minutes from now." % cooldown if cooldown else ""
        return ["", "This issue stays open and will be retried.%s Nothing to do." % gap]
    return ["", "This issue stays open. Delete this comment to make the next run try again."]


def failed_comment(number, result, cls="terminal", attempt=1, max_runs=1, cooldown=0):
    err = neutralize(result.get("error") or "no error detail")[:2000]
    return "\n".join([marker(number, "failed", cls, attempt, at=time.time() if cls == "retryable" else None)] + _failure_header(result, cls, attempt, max_runs) + [
        "- failure_kind: `%s` (%s)" % (result.get("failure_kind"), cls),
        "- attempts this run: %s" % result.get("attempts"),
        "- error: %s" % err] + _failure_footer(cls, cooldown))


def _nonempty_answer(ctx):
    r = ctx.result
    ok = isinstance(r, dict) and isinstance(r.get("answer"), (str, list, dict, int, float)) \
        and str(r.get("answer")).strip() != ""
    return ok, [] if ok else ["answer is missing or empty"]


def _list_issues(api, cfg):
    """Issues with the task label or any pipeline label, merged, oldest first."""
    merged = {}
    for label in [cfg["label"]] + [l for l in cfg["pipeline_labels"] if l != cfg["label"]]:
        for issue in api.open_task_issues(label):
            n = issue.get("number")
            if isinstance(n, int) and n not in merged:
                merged[n] = issue
    return [merged[n] for n in sorted(merged)]


def issue_mode(issue, cfg):
    """'pipeline' if the issue carries a pipeline label, else the single-call 'single'."""
    names = {(l or {}).get("name") for l in issue.get("labels") or []}
    return "pipeline" if names & set(cfg["pipeline_labels"]) else "single"


def _step_lines(result):
    lines = []
    pl = result.get("planner") or {}
    if pl:
        v = pl.get("verification") or {}
        lines.append("- planner: %s, verifier `%s` %s" % (
            pl.get("status"), v.get("verifier"), "passed" if v.get("passed") else "FAILED"))
    for i, st in enumerate(result.get("steps") or [], 1):
        v = st.get("verification") or {}
        lines.append("- step %d `%s` (%s): %s, verifier `%s` %s" % (
            i, st.get("id"), neutralize(st.get("task") or "")[:120].replace("\n", " "), st.get("status"),
            v.get("verifier"), "passed" if v.get("passed") else "FAILED"))
    for rv in result.get("reviews") or []:
        lines.append("- review %d: **%s** [verdict parsed: %s]%s" % (
            rv.get("round"), rv.get("verdict"),
            {"first": "first call", "repair": "after repair call",
             "unstructured": "NOT PARSED, not accepted"}.get(rv.get("parse_path"), "n/a"),
            (" (" + neutralize("; ".join(rv.get("reasons") or []))[:400] + ")") if rv.get("reasons") else
            (" (" + neutralize(rv.get("note") or "")[:300] + ")") if rv.get("note") else ""))
    return lines


def pipeline_completed_comment(number, result, model_name):
    answer = neutralize(_answer_text(result.get("answer")))
    if len(answer) > MAX_COMMENT_CHARS:
        answer = answer[:MAX_COMMENT_CHARS] + "\n\n[truncated]"
    return "\n".join([
        marker(number, "completed"),
        "**Answer** (verified, mode: pipeline)", "", answer, "", "---",
        "**Mode: pipeline** (planner, steps, reviewer)"] + _step_lines(result) + [
        "models used: %s · model calls %s · %.1fs" % (
            ", ".join("`%s`" % m for m in result.get("models_used") or [model_name]),
            result.get("model_calls"), result.get("seconds") or 0)] + (
        ["fallbacks: " + "; ".join("%s: %s" % (f.get("stage"), _fallback_text([f]))
                                   for f in result["fallbacks"])] if result.get("fallbacks") else []))


def pipeline_failed_comment(number, result, cls="terminal", attempt=1, max_runs=1, cooldown=0):
    err = neutralize(result.get("error") or "no error detail")[:2000]
    return "\n".join([marker(number, "failed", cls, attempt, at=time.time() if cls == "retryable" else None)] + _failure_header(result, cls, attempt, max_runs) + [
        "Mode: pipeline",
        "- failure_kind: `%s` (%s)" % (result.get("failure_kind"), cls),
        "- failed at: `%s`" % result.get("failed_stage"),
        "- model calls: %s, seconds: %s" % (result.get("model_calls"), result.get("seconds")),
        "- models used: %s" % (", ".join("`%s`" % m for m in result.get("models_used") or []) or "none answered"),
        "- error: %s" % err, "", "Steps taken:"] + (_step_lines(result) or ["- (none)"]) + _failure_footer(cls, cooldown))


def run(env=None, api=None, client=None, out=print, reviewer_client=None):
    """Returns the process exit code. `api` and `client` are injectable for tests."""
    claims = {"api": api, "ids": {}}
    try:
        return _run(env, api, client, out, reviewer_client, claims)
    finally:
        for number, cid in list(claims["ids"].items()):
            try:
                claims["api"].delete_comment(cid)
            except Exception as e:  # cleanup is best effort; the result comment or the TTL supersedes it
                out("issue #%d: could not remove the in-progress note: %s" % (number, e))


def _run(env, api, client, out, reviewer_client, claims):
    """Returns the process exit code. `api` and `client` are injectable for tests."""
    env = dict(os.environ if env is None else env)
    try:
        cfg = settings(env)
    except RunnerConfigError as e:
        out("config error: %s" % e)
        return 2
    api = api or GitHubAPI(cfg["token"], cfg["repo"], cfg["api_url"])
    claims["api"] = api
    errors = 0
    processed = 0       # issues this run tried to answer
    failed = 0          # issues this run left unanswered
    try:
        issues = _list_issues(api, cfg)
    except GitHubError as e:
        out("error: cannot list issues: %s" % e)
        return 1

    pending = []        # (number, issue)
    modes = {}
    prior = {}
    for issue in issues:
        if len(pending) >= cfg["max_issues"]:
            break
        number = issue.get("number")
        if not isinstance(number, int) or "pull_request" in issue:
            continue
        if not author_allowed(issue, cfg):
            out("issue #%d: skipped, author not allowed" % number)
            continue
        try:
            cms = api.comments(number)
            completed, terminal, failures = scan_markers(cms, number)
        except GitHubError as e:
            out("issue #%d: cannot read comments: %s" % (number, e))
            errors += 1
            continue
        state = "completed" if completed else "failed" if (terminal or failures >= cfg["max_runs"]) else None
        if state == "completed":
            out("issue #%d: already answered; closing it" % number)
            try:
                api.close_issue(number)
            except GitHubError as e:
                out("issue #%d: close failed: %s" % (number, e))
                errors += 1
            continue
        if state == "failed":
            out("issue #%d: already has a terminal failure comment, skipped" % number)
            continue
        if failures and cfg["retry_cooldown_minutes"]:
            last = last_retry_at(cms, number)
            if last is not None and time.time() - last < cfg["retry_cooldown_minutes"] * 60:
                out("issue #%d: cooling down after a temporary failure (%d min gap), skipped"
                    % (number, cfg["retry_cooldown_minutes"]))
                continue
        owner = active_claim_owner(cms, number, time.time(), cfg["claim_ttl_minutes"] * 60)
        if owner and owner != cfg["run_token"]:
            out("issue #%d: another run (%s) is working on it, skipped" % (number, owner))
            continue
        try:
            api.post_comment(number, claim_comment(number, cfg["run_token"], time.time(), cfg["claim_ttl_minutes"]))
            cms = api.comments(number)
        except GitHubError as e:
            out("issue #%d: could not post the in-progress note, skipped: %s" % (number, e))
            errors += 1
            continue
        mine = [c.get("id") for c in cms if ("run=%s " % cfg["run_token"]) in ((c or {}).get("body") or "")
                and CLAIM_RE.search(c.get("body") or "")]
        if mine:
            claims["ids"][number] = mine[-1]
        if active_claim_owner(cms, number, time.time(), cfg["claim_ttl_minutes"] * 60) != cfg["run_token"]:
            out("issue #%d: another run claimed it first, skipped" % number)
            continue
        if failures:
            out("issue #%d: retrying after %d temporary failure(s)" % (number, failures))
        body = issue.get("body") or ""
        pending.append((number, issue, len(body) > MAX_BODY_CHARS))
        modes[number] = issue_mode(issue, cfg)
        prior[number] = failures

    if not pending:
        out("nothing to do")
        return 1 if errors else 0

    run_started = time.monotonic()
    paths0 = dict(REVIEW_PATHS)
    base = tempfile.mkdtemp(prefix="orch-gh-")
    try:
        sv_cfg = {"base_dir": base, "exit_when_idle": True, "workers": 2,
                  "attempt_timeout": float(cfg["issue_timeout"]),
                  "max_attempts": cfg["max_attempts"],
                  "max_run_seconds": float(cfg["max_run_seconds"]),
                  "lease_seconds": float(max(30, cfg["issue_timeout"] + 10)),
                  "ownership_ttl": 30.0, "shutdown_grace": 5.0, "poll_interval": 0.05,
                  "model": "auto"}
        if (env.get("GEMINI_MODEL") or "").strip():
            sv_cfg["gemini_model"] = env["GEMINI_MODEL"].strip()
        try:
            svc_client = client or build_client(load_config(sv_cfg), env)
        except ConfigError as e:
            out("config error: %s" % e)
            return 2
        warn, refused = provider_count_problem(svc_client)
        if warn:
            out("warning: %s" % warn)
        if refused and client is None:
            out("error: %s" % refused)
            return 2
        svc = Service(sv_cfg, client=svc_client)
        svc.extra_verifiers["nonempty_answer"] = _nonempty_answer
        rev_client = reviewer_client
        if rev_client is None and cfg["reviewer_model"] and client is None:
            try:
                rev_client = build_pinned_provider_client(cfg["reviewer_model"], env)
                if rev_client is None:
                    rev_client = build_client(load_config(dict(sv_cfg, gemini_model=cfg["reviewer_model"])), env)
            except ConfigError as e:
                out("config error: %s" % e)
                return 2
        model_name = getattr(svc_client, "model", None) or svc_client.name
        for sk in getattr(svc_client, "skipped_providers", None) or []:
            out("provider %s skipped: %s" % (sk["provider"], sk["reason"]))
        queued = {}
        singles = [n for n, _, _ in pending if modes[n] == "single"]
        for number, issue, too_long in pending:
            tid = "issue-%d" % number
            if too_long:
                queued[number] = {"id": tid, "status": "failed", "attempts": 0,
                                  "failure_kind": "invalid_input",
                                  "error": "issue body is longer than %d characters" % MAX_BODY_CHARS}
                continue
            if modes[number] == "pipeline":
                queued[number] = "pipeline"
                continue
            doc = build_prompt(issue)
            submit_task(doc, base, task_id=tid, max_attempts=cfg["max_attempts"],
                        acceptance_name="nonempty_answer")
            queued[number] = None
        if any(v is None for v in queued.values()):
            reason = svc.run()
            out("service run finished: %s" % reason)
        for number, issue, _ in pending:
            result = queued[number]
            if result == "pipeline":
                remaining = cfg["max_run_seconds"] - (time.monotonic() - run_started)
                if remaining < 10:
                    out("issue #%d: not run this run, out of time (left untouched, will retry next run)" % number)
                    continue
                result = Pipeline(svc_client, reviewer_client=rev_client, max_steps=cfg["pipeline_max_steps"],
                                  max_calls=cfg["pipeline_max_calls"],
                                  max_seconds=min(cfg["pipeline_max_seconds"], remaining),
                                  step_timeout=float(cfg["issue_timeout"]),
                                  max_attempts=cfg["max_attempts"]).run(build_prompt(issue))
                out("issue #%d: pipeline %s in %.1fs, %s model calls, reviewer verdict parse: %s"
                    % (number, result["status"], result["seconds"], result["model_calls"],
                       ",".join(r.get("parse_path") or "n/a" for r in result.get("reviews") or []) or "none"))
            elif result is None:
                path = os.path.join(base, "results", "issue-%d.json" % number)
                if not os.path.exists(path):
                    out("issue #%d: not finished this run (left untouched, will retry next run)" % number)
                    continue
                with open(path) as f:
                    result = json.load(f)
            errors += _publish(api, number, result, model_name, out, prior[number], cfg["max_runs"],
                                   cfg["retry_cooldown_minutes"])
            processed += 1
            if result.get("status") != "completed":
                failed += 1
    finally:
        shutil.rmtree(base, ignore_errors=True)
    delta = {k: REVIEW_PATHS[k] - paths0.get(k, 0) for k in ("first", "repair", "unstructured")}
    if sum(delta.values()):
        out("reviewer verdict parse paths this run: first=%d repair=%d unstructured=%d"
            % (delta["first"], delta["repair"], delta["unstructured"]))
    if processed and failed == processed:
        # Every issue this run tried to answer failed. The workflow used to exit 0 here,
        # so a total outage (no model reachable, every provider rejecting the key) showed
        # up as a green run and nobody was told. Red is the alert.
        out("all %d issue(s) processed this run failed: no answer was produced" % processed)
        return 1
    return 1 if errors else 0


def _publish(api, number, result, model_name, out, prior=0, max_runs=1, cooldown=0):
    """Post the comment, then close if verified. Returns number of errors (0 or 1)."""
    try:
        # re-check right before writing: never double-post, never double-count an attempt
        completed, terminal, failures = scan_markers(api.comments(number), number)
        if completed or terminal or failures != prior:
            out("issue #%d: answered or updated concurrently, nothing posted" % number)
            return 0
        piped = result.get("mode") == "pipeline"
        # completed is not verified. An answer is only published and the issue only
        # closed when something checked it: the reviewer's parsed verdict for a
        # pipeline, or the acceptance verifier's own result for a single call.
        verified = bool(result.get("verified")) or bool(
            (result.get("verification") or {}).get("passed"))
        if result.get("status") == "completed" and not verified:
            result = dict(result, status="failed", failure_kind="unverified",
                          error="the answer was produced but nothing verified it")
        if result.get("status") == "completed":
            api.post_comment(number, (pipeline_completed_comment if piped else completed_comment)(
                number, result, model_name))
            api.close_issue(number)
            out("issue #%d: verified answer posted, closed" % number)
        else:
            attempt = prior + 1
            cls = "retryable" if (is_retryable(result) and attempt < max_runs) else "terminal"
            api.post_comment(number, (pipeline_failed_comment if piped else failed_comment)(
                number, result, cls, attempt, max_runs, cooldown))
            out("issue #%d: FAILED (%s, %s, attempt %d of %d), failure comment posted, left open"
                % (number, result.get("failure_kind"), cls, attempt, max_runs))
        return 0
    except GitHubError as e:
        out("issue #%d: GitHub error while publishing: %s" % (number, e))
        return 1


def main(argv=None):
    return run()


if __name__ == "__main__":
    raise SystemExit(main())
