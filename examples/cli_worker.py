"""A process worker that runs one CLI agent on the task prompt.

The orchestrator keeps the queue, the leases, the retries and the verification;
this program only turns a payload into one CLI invocation and reports what came
back. Whatever the CLI writes stays in a scratch directory of its own, so a task
cannot reach the operator's files.

Usage (ProcessRunner appends the spec path, so it comes last):

    python3 examples/cli_worker.py -- <cli argv...> <spec.json>

Inside the template the literal ``{prompt}`` is replaced by the task prompt as one
argv element; when no element contains it, the prompt is appended. The command
comes from the operator's configuration, never from the payload: a payload that
could name a program would turn every submission into code execution.

Service config:

    "extra_workers": [{
        "id": "cli-1", "capabilities": ["cli"],
        "command": ["python3", "examples/cli_worker.py", "--",
                    "gemini", "-p", "{prompt}", "--yolo", "--skip-trust"],
        "env_allow": ["PATH", "HOME", "TMPDIR", "GEMINI_API_KEY", "GEMINI_CLI_TRUST_WORKSPACE"]
    }]
"""
import os
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from orchestrator.workerlib import HeartbeatThread, main  # noqa: E402

DEFAULT_TIMEOUT = 900.0
_TEMPLATE = []


def build_argv(template, prompt):
    """Substitute {prompt} into the operator's template, or append it as the last argument."""
    argv, used = [], False
    for part in template:
        if "{prompt}" in part:
            used = True
            argv.append(part.replace("{prompt}", prompt))
        else:
            argv.append(part)
    if not used:
        argv.append(prompt)
    return argv


def split_argv(argv):
    """['cli_worker.py', '--', 'gemini', '-p', '{prompt}', 'spec.json'] -> (template, spec_path)."""
    if len(argv) < 4:
        raise SystemExit("usage: cli_worker.py -- <cli argv...> <spec.json>")
    if "--" in argv:
        i = argv.index("--")
        template, spec_path = argv[i + 1:-1], argv[-1]
    else:
        template, spec_path = argv[1:-1], argv[-1]
    if not template:
        raise SystemExit("cli_worker.py: no CLI command after '--'")
    return template, spec_path


def task_text(payload):
    """What to hand the CLI: the step's own text when the caller supplied one.

    A model worker is asked for a JSON object, so its prompt ends with a contract a
    CLI agent would just read as instructions. step_task is that same step without
    the contract, and it wins when present.
    """
    payload = payload or {}
    step = payload.get("step_task")
    if isinstance(step, str) and step.strip():
        return step.strip()
    return payload.get("prompt") or payload.get("instruction") or ""


def work(payload, spec):
    template = list(_TEMPLATE) or list(spec.get("cli_template") or [])
    if not template:
        raise ValueError("no CLI template: pass it after '--' on the command line")
    prompt = task_text(payload)
    if not prompt.strip():
        raise ValueError("payload has no prompt")
    timeout = float((payload or {}).get("cli_timeout") or DEFAULT_TIMEOUT)
    d = tempfile.mkdtemp(prefix="cliworker-")
    beat = HeartbeatThread(spec, interval=max(0.5, min(30.0, timeout / 10.0)))
    beat.start()
    try:
        p = subprocess.run(build_argv(template, prompt), cwd=d, capture_output=True,
                           text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return {"answer": "", "dir": d, "files": sorted(os.listdir(d)), "exit": None,
                "stderr": "timed out after %.0fs" % timeout, "timed_out": True}
    finally:
        beat.stop()
    return {"answer": (p.stdout or "").strip()[-4000:], "dir": d,
            "files": sorted(os.listdir(d)), "exit": p.returncode,
            "stderr": (p.stderr or "").strip()[-800:]}


if __name__ == "__main__":
    template, spec_path = split_argv(sys.argv)
    _TEMPLATE.extend(template)
    raise SystemExit(main(work, argv=[sys.argv[0], spec_path],
                          auth_key=os.environ.get("ORCH_WORKER_KEY") or None))
