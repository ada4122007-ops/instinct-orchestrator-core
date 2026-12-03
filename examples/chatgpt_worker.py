"""A process worker for the ChatGPT channel: closed unless someone opened it.

This is the only place the orchestrator can hand a step to ChatGPT, and it will not do
so by accident. Three things have to be true, all of them deliberate:

    --allow-browser-session   the operator says a browser session may be used
    --bridge PATH             the operator's own bridge program exists
    --allow-real-profile      only if that bridge drives the owner's own account

Without the first flag the worker writes a permanent failure and starts nothing: no
browser, no bridge, no account. The bridge protocol is in orchestrator/chatgpt.py.

Service config (off by default: leave the entry out and nothing can dispatch here):

    "extra_workers": [{
        "id": "chatgpt", "capabilities": ["chatgpt"],
        "command": ["python3", "examples/chatgpt_worker.py", "--allow-browser-session",
                    "--bridge", "/opt/chatgpt-bridge/bridge.py", "--owner-profile"],
        "env_allow": ["PATH", "HOME", "TMPDIR"]
    }]
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
sys.path.insert(0, HERE)
from orchestrator.chatgpt import ChannelDisabled, ChannelError, ChatGPTChannel  # noqa: E402
from orchestrator.workerlib import main  # noqa: E402
from cli_worker import task_text  # noqa: E402

CONFIG = {"allow": False, "bridge": None, "owner_profile": False, "allow_real_profile": False}


def parse_args(argv):
    cfg = dict(CONFIG)
    rest = []
    i = 1
    while i < len(argv):
        a = argv[i]
        if a == "--allow-browser-session":
            cfg["allow"] = True
        elif a == "--bridge":
            i += 1
            cfg["bridge"] = argv[i] if i < len(argv) else None
        elif a == "--owner-profile":
            cfg["owner_profile"] = True
        elif a == "--allow-real-profile":
            cfg["allow_real_profile"] = True
        else:
            rest.append(a)
        i += 1
    return cfg, (rest[-1] if rest else None)


def channel(cfg):
    if not cfg["allow"]:
        raise ChannelDisabled("the ChatGPT channel is off: pass --allow-browser-session to open it "
                              "for one worker")
    if not cfg["bridge"]:
        raise ChannelDisabled("no ChatGPT bridge: pass --bridge PATH")
    if not os.path.isfile(cfg["bridge"]):
        raise ChannelDisabled("the ChatGPT bridge does not exist: %s" % cfg["bridge"])
    return ChatGPTChannel({"enabled": True, "bridge": [sys.executable, cfg["bridge"]],
                           "owner_profile": cfg["owner_profile"],
                           "allow_real_profile": cfg["allow_real_profile"]})


def work(payload, spec, cfg):
    prompt = task_text(payload)
    if not prompt.strip():
        raise ValueError("payload has no prompt")
    ch = channel(cfg)
    reply = ch.dispatch(prompt)
    return {"answer": reply[-4000:], "channel": "chatgpt",
            "opt_in": {"bridge": cfg["bridge"], "owner_profile": cfg["owner_profile"]}}


if __name__ == "__main__":
    _cfg, _spec = parse_args(sys.argv)
    raise SystemExit(main(lambda payload, spec: work(payload, spec, _cfg),
                          argv=[sys.argv[0], _spec],
                          auth_key=os.environ.get("ORCH_WORKER_KEY") or None))
