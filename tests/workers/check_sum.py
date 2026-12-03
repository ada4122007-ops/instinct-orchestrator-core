"""Independent verifier: recomputes the sum from the payload and compares."""
import json, sys
inp = json.load(open(sys.argv[1]))
expected = sum(inp["payload"]["items"])
got = (inp.get("result") or {}).get("sum")
if expected != got:
    print("sum mismatch: expected %r got %r" % (expected, got))
    raise SystemExit(2)
print("ok %r" % expected)
