"""Exits 0 but leaves a result file that is not valid JSON."""
import json, sys
spec = json.load(open(sys.argv[1]))
with open(spec["result_file"], "w") as f:
    f.write("this is not json {{{")
sys.exit(0)
