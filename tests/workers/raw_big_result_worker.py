"""Bypasses workerlib and writes an oversize result file directly, exit 0."""
import json, sys
spec = json.load(open(sys.argv[1]))
with open(spec["result_file"], "w") as f:
    json.dump({"ok": True, "result": {"blob": "x" * 50000}}, f)
