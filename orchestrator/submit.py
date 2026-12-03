"""Drop a task into the service inbox.

    python -m orchestrator.submit "What is 2+2?" --config /srv/orch/config.json
    python -m orchestrator.submit "..." --base-dir /srv/orch [--id ID]
        [--max-attempts N] [--expected-answer TEXT]

The inbox is found from --base-dir, or --config (its base_dir), or the
ORCH_BASE_DIR / ORCH_CONFIG environment variables. Exit 0 and prints the task id
on success; exit 2 and a plain message on stderr for any invalid input.
"""
import argparse
import json
import os
import re
import sys
import uuid

MAX_PROMPT_CHARS = 100000
_ID_OK = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")


class SubmitError(ValueError):
    pass


def resolve_base_dir(base_dir=None, config=None, environ=None):
    environ = os.environ if environ is None else environ
    if base_dir:
        return os.path.abspath(base_dir)
    config = config or environ.get("ORCH_CONFIG")
    if config:
        try:
            with open(config) as f:
                cfg = json.load(f)
        except (OSError, ValueError) as e:
            raise SubmitError("cannot read config %s: %s" % (config, e))
        base = cfg.get("base_dir", ".") if isinstance(cfg, dict) else "."
        # relative base_dir is relative to the process cwd, same as the service
        return os.path.abspath(base)
    if environ.get("ORCH_BASE_DIR"):
        return os.path.abspath(environ["ORCH_BASE_DIR"])
    raise SubmitError("no inbox location: pass --base-dir or --config, "
                      "or set ORCH_BASE_DIR or ORCH_CONFIG")


def build_task(prompt, task_id=None, max_attempts=None, expected_answer=None, acceptance_name=None):
    if not isinstance(prompt, str) or not prompt.strip():
        raise SubmitError("prompt must be a non-empty string")
    if len(prompt) > MAX_PROMPT_CHARS:
        raise SubmitError("prompt is %d characters; the limit is %d" % (len(prompt), MAX_PROMPT_CHARS))
    doc = {"prompt": prompt}
    if task_id is not None:
        if not _ID_OK.match(task_id):
            raise SubmitError("id must be 1-128 characters from A-Z a-z 0-9 _ . : -")
        doc["id"] = task_id
    if max_attempts is not None:
        if isinstance(max_attempts, bool) or not isinstance(max_attempts, int) or max_attempts < 1:
            raise SubmitError("max-attempts must be an integer >= 1")
        if max_attempts > 1000:
            raise SubmitError("max-attempts must be <= 1000")
        doc["max_attempts"] = max_attempts
    if expected_answer is not None:
        doc["expected_answer"] = expected_answer
    if acceptance_name is not None:
        if not isinstance(acceptance_name, str) or not acceptance_name:
            raise SubmitError("acceptance_name must be a non-empty string")
        doc["acceptance_name"] = acceptance_name
    return doc


def submit(prompt, base_dir, **kw):
    doc = build_task(prompt, **kw)
    inbox = os.path.join(base_dir, "inbox")
    try:
        os.makedirs(inbox, exist_ok=True)
    except OSError as e:
        raise SubmitError("cannot create inbox %s: %s" % (inbox, e))
    tid = doc.setdefault("id", "task-" + uuid.uuid4().hex[:12])
    final = os.path.join(inbox, tid + ".json")
    if os.path.exists(final) or os.path.exists(os.path.join(inbox, "accepted", tid + ".json")):
        raise SubmitError("a task with id %r already exists in the inbox" % tid)
    # write under a name the service ignores, then rename: never a half-written task
    tmp = os.path.join(inbox, ".%s.%d.tmp" % (tid, os.getpid()))
    try:
        with open(tmp, "w") as f:
            json.dump(doc, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, final)
    except OSError as e:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise SubmitError("cannot write task file: %s" % e)
    return tid, final


def main(argv=None):
    ap = argparse.ArgumentParser(prog="python -m orchestrator.submit",
                                 description="Submit a task to the orchestrator service.")
    ap.add_argument("prompt", help="the prompt for the model")
    ap.add_argument("--base-dir")
    ap.add_argument("--config")
    ap.add_argument("--id", dest="task_id")
    ap.add_argument("--max-attempts", type=int)
    ap.add_argument("--expected-answer")
    try:
        a = ap.parse_args(sys.argv[1:] if argv is None else argv)
    except SystemExit as e:
        return 2 if e.code else 0
    try:
        base = resolve_base_dir(a.base_dir, a.config)
        tid, path = submit(a.prompt, base, task_id=a.task_id, max_attempts=a.max_attempts,
                           expected_answer=a.expected_answer)
    except SubmitError as e:
        print("error: %s" % e, file=sys.stderr)
        return 2
    print(tid)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
