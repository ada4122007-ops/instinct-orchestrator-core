"""Returns a result that is not JSON-serialisable."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from orchestrator.workerlib import main

def work(payload, spec):
    return {"handle": object()}

if __name__ == "__main__":
    raise SystemExit(main(work))
