"""Reports which environment variables it can see and its spec keys."""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from orchestrator.workerlib import main

def work(payload, spec):
    return {"env_keys": sorted(os.environ), "spec_keys": sorted(spec),
            "cwd": os.getcwd(), "argv": sys.argv[1:]}

if __name__ == "__main__":
    raise SystemExit(main(work))
