# Running the orchestrator from GitHub issues (stage 4)

An open issue with the `task` label is a task. Immediately when an issue is opened or labeled (and hourly at minute 17 as a safety net, and on manual dispatch) the
workflow `.github/workflows/issues.yml` runs `python3 -m orchestrator.github_runner`, which
answers each new task issue with Gemini, verifies the answer, comments on the issue and closes it.
A failure is posted as a comment (with its failure_kind) and the issue stays open.

## One-time steps in the GitHub UI
1. Create a PRIVATE repository and push this tree to its default branch (scheduled workflows only
   run from the default branch). Do not commit any key.
2. Settings > Secrets and variables > Actions > New repository secret:
   name `GEMINI_API_KEY`, value = the Gemini key. (`GITHUB_TOKEN` is provided automatically; the
   workflow requests `issues: write` itself.)
3. Settings > Actions > General: make sure Actions are enabled for the repository, and that
   "Workflow permissions" does not block the workflow's own `permissions:` block
   (read/write or read-only both work; the file asks for what it needs).
4. Issues > Labels > New label named exactly `task` (or change TASK_LABEL in the workflow).
5. Actions tab > "answer-issues" > Run workflow (workflow_dispatch) once to test.
6. Open an issue, add the label `task`: title = the question, body = details. Wait for the next run.

## Behaviour you can rely on (tested offline)
- Only open, non-PR issues with the label; oldest first; at most MAX_ISSUES_PER_RUN (5) per run.
- Only issues from OWNER/MEMBER/COLLABORATOR (or ALLOWED_ISSUE_AUTHORS logins). Others are ignored.
- Idempotent through a hidden marker comment: an issue with a marker is never run again. A
  completed marker on a still-open issue only closes it. To retry a failed issue, delete its failure comment.
- Closed only when verification passed. Per-attempt timeout ISSUE_TIMEOUT (120 s), whole-run limit
  MAX_RUN_SECONDS (600 s); issues not finished in time are left untouched and retried next run.
- Missing GEMINI_API_KEY or GITHUB_TOKEN: the run fails with a clear message (exit 2), and the
  workflow shows a red X. It never answers with the mock model.
- If posting the comment succeeds and closing fails, the next run closes it without re-answering.
  If posting fails, no marker exists, so the next run re-asks the model (one extra model call).

## Cost (checked against docs.github.com, 2026-12-01)
Free personal accounts include $12/month of Actions compute for private repos; a standard Linux
runner costs $0.006/minute (about 2,000 minutes). The hourly safety net is 720 runs a month, at most ~$4.32 even if every
run is rounded up to a minute. Event runs only start for issues that carry the `task` label (the job-level `if`
skips everything else before a runner is allocated), so cost scales with the number of task issues.
Event and scheduled runs share one concurrency group, so they never overlap; GitHub keeps only one waiting run,
which is enough because every run processes all open task issues. Watch Settings > Billing after the first day.

## Only verifiable on a real GitHub run
The workflow YAML (syntax, permissions, secret injection, Python 3.12 on ubuntu-24.04), real GitHub
API responses, the cron actually firing (it can be delayed or dropped under load), and the billing numbers.

## Stage 6 settings

- `ISSUE_MAX_RUNS` (default 3): how many times one issue may be attempted across runs when the
  failure is temporary (kinds `retryable`, `timeout`, and aliases). Each failed attempt posts a
  comment with `class=retryable attempt=N` and the next scheduled run retries it. After the last
  attempt the comment is `class=terminal` and the issue is left alone. Terminal kinds
  (`permanent`, `verification_failed`, `malformed_output`, `limit_exceeded`, `review_rejected`,
  `invalid_input`) stop at the first attempt. Old markers without a class count as terminal.
- `REVIEWER_MODEL` (optional): Gemini model name used only for the pipeline reviewer. Add it to the
  workflow `env:` block to use a stronger model for review than for steps (`GEMINI_MODEL`).
- The reviewer's rejection only counts if it names a defect code, quotes text that really appears in
  the answer, and gives a non-formatting reason, and does not contradict itself. Otherwise it is
  treated as accept.

## Stage 7 settings

- `GEMINI_MODELS`: comma separated, ordered. A retryable failure (503, 429, network, timeout) or a
  missing model (404) moves to the next name. Auth errors and bad requests (400) stop at once.
  Precedence: `GEMINI_MODELS`, then `GEMINI_MODEL` (a single name, no fallback), then the built-in
  chain (`DEFAULT_MODEL_CHAIN` in modelclient.py, names verified against the live API on 2026-12-01).
  Set it in the workflow `env:` block. The comment names the model that actually answered and any
  models skipped. The call cap counts one per chain call, not per underlying HTTP request.
- `CLAIM_TTL_MINUTES` (default 20): a run posts an in-progress note on an issue before working on it.
  A second run that sees a live note skips the issue and spends no attempt. The note is deleted when
  the run ends and is superseded by any result comment. A note older than the TTL (crashed run) is
  ignored. Two runs that claim at the same instant: the older comment wins, the other withdraws.

## Retry cooldown

`RETRY_COOLDOWN_MINUTES` (default 10, 0 disables): a retryable failure comment records the time
(`at=<epoch>` in its marker). A run that finds the issue less than that many minutes after the last
retryable failure skips it without claiming it, running it, or posting anything. Retryable markers
without a time (written before this setting) are not delayed.

## Reviewer verdict parsing (stage 8)

The reviewer is asked for one JSON object (`{"verdict": ..., "defects": [...]}`) with two worked
examples. The client already sends `responseMimeType: application/json` on every call. The reply is
read leniently (bare, wrapped in `answer`, fenced, embedded in prose, double-encoded). If it is still
not a valid verdict, exactly ONE repair call sends back the invalid reply and the required shape.
If that also fails, the review counts as "NOT PARSED" and is accepted by default, and the comment says
so. Each comment shows the parse path per review (first call, after repair call, NOT PARSED). The
run log prints per-issue paths and a per-run count line. The stage 6 rule is unchanged: only a
rejection with a quoted, checkable defect fails the pipeline.

## Second provider (stage 9)

Any OpenAI-compatible `/chat/completions` endpoint can be added behind the Gemini chain. Order of
attempts: the Gemini models, then each extra provider's models, on retryable failures only (503,
429, 408, network, timeout, or a model name that does not exist). Auth errors and bad requests stop
the chain, same as before.

1. Add the key as a repository secret: `GROQ_API_KEY` and/or `OPENROUTER_API_KEY`. The key is only
   ever sent in the `Authorization` header and is scrubbed from error text.
2. Add repository variables (Settings > Secrets and variables > Actions > Variables):
   `EXTRA_PROVIDERS` = `groq` (or `openrouter`, or `groq,openrouter`), and `GROQ_MODELS` /
   `OPENROUTER_MODELS` = comma separated model names. Presets: groq uses
   https://api.groq.com/openai/v1, openrouter uses https://openrouter.ai/api/v1. There is no
   built-in default model list for them, on purpose (names change; verify with the key first).
3. A custom provider NAME needs `NAME_BASE_URL`, `NAME_MODELS` and a key in `NAME_API_KEY`
   (or the variable named in `NAME_KEY_ENV`); pass them as workflow env.
A provider with no key, no models or no base URL is left out and logged ("provider groq skipped:
...") with no error. The runner now starts if either a Gemini key or a fully configured extra
provider exists. Comments show the answering model as `provider/model` (plain name for Gemini) and
list skipped models the same way.

Groq preset: if `EXTRA_PROVIDERS=groq` and `GROQ_MODELS` is unset, the model is `openai/gpt-oss-120b`
(verified live on 2026-12-01). Pin the reviewer to a provider with `REVIEWER_MODEL=groq/openai/gpt-oss-120b`
(prefix = a configured extra provider; any other value keeps its Gemini meaning). Requests send an explicit
User-Agent, because Groq's CDN rejects urllib's default one with HTTP 403 code 1010.

OpenRouter preset: with `EXTRA_PROVIDERS=openrouter` and `OPENROUTER_MODELS` unset, the models are
`nvidia/nemotron-3.5-super-vl:free`, `baidu/ernie-5.5-flash-preview:free`, `google/gemma-4-31b-it:free`
(in that order; verified live 2026-12-01, gemma was rate limited upstream, which walks to the next one).
Free-tier models change often: set OPENROUTER_MODELS to override.
