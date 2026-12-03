"""Reports the HOME a worker is given and whether ~ reaches the operator's files."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from orchestrator.workerlib import main


def work(payload, spec):
    probe = os.path.expanduser("~/.orch-secret-probe")
    try:
        with open(probe) as f:
            found, err = f.read(), None
    except OSError as e:
        found, err = None, (None if isinstance(e, FileNotFoundError) else repr(e))
    return {"home": os.environ.get("HOME"), "cwd": os.getcwd(), "probe": found,
            "probe_error": err}


if __name__ == "__main__":
    raise SystemExit(main(work))
