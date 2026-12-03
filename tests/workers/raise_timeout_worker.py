"""Raises TimeoutError: the failure kind must survive the process boundary."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from orchestrator.workerlib import main

def work(payload, spec):
    raise TimeoutError("worker-side timeout")

if __name__ == "__main__":
    raise SystemExit(main(work))
