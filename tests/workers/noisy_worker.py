"""Writes far more log output than any cap, then succeeds."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from orchestrator.workerlib import main

def work(payload, spec):
    line = "n" * 200 + "\n"
    for _ in range(2000):
        sys.stdout.write(line)
        sys.stderr.write(line)
    sys.stdout.flush()
    sys.stderr.flush()
    return {"done": True}

if __name__ == "__main__":
    raise SystemExit(main(work))
