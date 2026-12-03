"""The browser side of the ChatGPT channel, as a recorded session.

A bridge is a program that takes one prompt line on stdin and writes one reply line on
stdout. This one answers from a session record: a small JSON file the operator writes
after running the prompt in a browser session, holding the prompt, the reply, when it
happened and where.

Why a record and not a live browser: in this environment the browser that holds the
owner's session is reachable only from the tooling that drives it, and the service runs in
a different place with no transport between them. So the browser step is operator-serviced
- the operator (or the agent acting as the operator) takes the prompt from the dispatch,
runs it in the session, and records the answer. What this program adds is the part that
must not be trusted to memory: the recorded prompt has to match the dispatched prompt
exactly, or the bridge refuses. A stale or wrong record cannot answer a different question.

Record format (one file per session step, under ORCH_CHATGPT_SESSION):

    {"prompt": "<exactly what was sent>", "reply": "<exactly what came back>",
     "at": "2026-12-03T10:44:00+02:00", "session": "chatgpt.com via cloud browser, config-a",
     "warnings": []}

Usage (the worker builds this command):

    python3 examples/chatgpt_bridge.py          # reads ORCH_CHATGPT_SESSION

The worker passes the prompt as a JSON line on stdin and reads the last JSON line back.
"""
import json
import os
import sys

DEFAULT_DIR = os.environ.get("ORCH_CHATGPT_SESSION") or ""


class Refused(Exception):
    pass


def load_record(path):
    with open(path) as f:
        doc = json.load(f)
    if not isinstance(doc, dict):
        raise Refused("session record is not an object: %s" % path)
    for key in ("prompt", "reply"):
        if not isinstance(doc.get(key), str) or not doc[key].strip():
            raise Refused("session record has no usable %r: %s" % (key, path))
    return doc


def match(prompt, directory):
    """The record whose prompt is exactly this prompt. None when there is no such record."""
    if not directory or not os.path.isdir(directory):
        raise Refused("no session directory: %r" % directory)
    hits = []
    for name in sorted(os.listdir(directory)):
        if not name.endswith(".json"):
            continue
        try:
            doc = load_record(os.path.join(directory, name))
        except (OSError, ValueError, Refused):
            continue
        if doc["prompt"] == prompt:
            hits.append(doc)
    if not hits:
        return None
    hits.sort(key=lambda d: str(d.get("at") or ""))
    return hits[-1]


def answer(request, directory):
    if not isinstance(request, dict) or not isinstance(request.get("prompt"), str):
        raise Refused("bridge request must be {\"prompt\": \"...\"}")
    prompt = request["prompt"]
    doc = match(prompt, directory)
    if doc is None:
        # Nothing recorded for this exact prompt. Refusing is the only honest answer: a
        # different question's answer would look like success and be wrong.
        raise Refused("no recorded ChatGPT session answer for this prompt")
    warnings = doc.get("warnings") or []
    if warnings:
        raise Refused("the session reported %s; not using this answer" % warnings)
    return {"reply": doc["reply"], "session": doc.get("session"), "at": doc.get("at")}


def main(argv=None):
    argv = sys.argv if argv is None else argv
    directory = argv[1] if len(argv) > 1 else DEFAULT_DIR
    line = sys.stdin.readline()
    try:
        request = json.loads(line) if line.strip() else {}
        out = answer(request, directory)
    except Refused as e:
        # permanent: the same missing record will refuse every attempt in this run.
        print(json.dumps({"error": str(e), "kind": "permanent"}))
        return 1
    except ValueError as e:
        print(json.dumps({"error": str(e)}))
        return 1
    print(json.dumps(out))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
