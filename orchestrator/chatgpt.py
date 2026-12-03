"""The ChatGPT channel: opt-in, off by default, browser session only.

ChatGPT has no free API. The only way to hand it work is a browser session, and the
only session available is the owner's own account: using it can get that account
limited, and that is not something a retry or an apology undoes. So this channel is
closed unless an operator turns it on deliberately, and it never opens a browser
itself.

The browser automation lives outside this process, in a bridge program the operator
starts and owns. One JSON object per line each way:

    -> {"prompt": "..."}
    <- {"reply": "..."}      or      {"error": "..."}

Everything this module refuses, it refuses as `permanent`: a closed channel is not a
transient fault, and retrying it would only hammer an account that is not ours to
hammer.

    disabled by default          channels.chatgpt.enabled is false
    no bridge configured         nothing to talk to
    owner's real profile         the bridge declares it uses the owner's profile and
                                 allow_real_profile is false (the default)
"""
import json
import subprocess


class ChannelDisabled(RuntimeError):
    """The channel is closed. Never retried."""

    kind = "permanent"


class ChannelError(RuntimeError):
    """The bridge failed. Retryable only when it looks transient."""

    def __init__(self, message, kind="retryable"):
        super().__init__(message)
        self.kind = kind


DEFAULTS = {
    "enabled": False,
    "bridge": None,            # argv list of the operator's bridge program
    "owner_profile": False,    # the bridge drives the owner's own logged-in session
    "allow_real_profile": False,
    "timeout": 120.0,
}


def normalize(config):
    """Validate one channels.chatgpt block. A bad block is a configuration fault."""
    cfg = dict(DEFAULTS)
    cfg.update(config or {})
    if not isinstance(cfg["enabled"], bool):
        raise ValueError("channels.chatgpt.enabled must be true or false")
    bridge = cfg["bridge"]
    if bridge is not None:
        if not isinstance(bridge, list) or not bridge or not all(isinstance(p, str) and p for p in bridge):
            raise ValueError("channels.chatgpt.bridge must be a list of non-empty strings")
    for key in ("owner_profile", "allow_real_profile"):
        if not isinstance(cfg[key], bool):
            raise ValueError("channels.chatgpt.%s must be true or false" % key)
    timeout = cfg["timeout"]
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
        raise ValueError("channels.chatgpt.timeout must be a positive number")
    cfg["timeout"] = float(timeout)
    return cfg


class BridgeSession:
    """One dispatch = one bridge run: a prompt line in, a reply line out."""

    def __init__(self, command, timeout=120.0, runner=None):
        self.command = list(command)
        self.timeout = float(timeout)
        self.runner = runner or subprocess.run

    def send(self, prompt):
        line = json.dumps({"prompt": prompt}) + "\n"
        try:
            p = self.runner(self.command, input=line, capture_output=True, text=True,
                            timeout=self.timeout)
        except subprocess.TimeoutExpired:
            raise ChannelError("the ChatGPT bridge did not answer within %.0fs" % self.timeout,
                               kind="timeout")
        out = (p.stdout or "").strip().splitlines()
        if not out:
            raise ChannelError("the ChatGPT bridge wrote nothing (exit %s): %s"
                               % (p.returncode, (p.stderr or "")[:300]))
        try:
            doc = json.loads(out[-1])
        except ValueError:
            raise ChannelError("the ChatGPT bridge did not answer with JSON: %r" % out[-1][:200],
                               kind="malformed_output")
        if not isinstance(doc, dict):
            raise ChannelError("the ChatGPT bridge answered with %r" % type(doc).__name__,
                               kind="malformed_output")
        if doc.get("error"):
            # A refusal can say how it should be treated: a bridge that has no session
            # answer for this prompt is a permanent refusal, and retrying it in the same
            # run only burns attempts. Anything else keeps the retryable default.
            kind = doc.get("kind")
            raise ChannelError("the ChatGPT bridge refused: %s" % str(doc["error"])[:300],
                               kind=kind if kind in ("permanent", "quota", "timeout") else "retryable")
        reply = doc.get("reply")
        if not isinstance(reply, str) or not reply.strip():
            raise ChannelError("the ChatGPT bridge answered without a reply",
                               kind="malformed_output")
        return reply


class ChatGPTChannel:
    """The channel itself. Nothing here starts a browser or touches a profile."""

    def __init__(self, config=None, session=None):
        self.cfg = normalize(config)
        self.session = session

    def closed_reason(self):
        """Why the channel is closed, or None when it is open. Checked before any work."""
        if not self.cfg["enabled"]:
            return ("the ChatGPT channel is off by default: set channels.chatgpt.enabled "
                    "to true for a specific bridge")
        if not self.cfg["bridge"]:
            return "no ChatGPT bridge is configured (channels.chatgpt.bridge)"
        if self.cfg["owner_profile"] and not self.cfg["allow_real_profile"]:
            return ("the bridge drives the owner's own ChatGPT session and "
                    "allow_real_profile is false; that is his account and his decision")
        return None

    def available(self):
        return self.closed_reason() is None

    def dispatch(self, prompt):
        """Send one prompt and return the reply. Raises ChannelDisabled when closed."""
        if not isinstance(prompt, str) or not prompt.strip():
            raise ValueError("prompt must be a non-empty string")
        reason = self.closed_reason()
        if reason is not None:
            raise ChannelDisabled(reason)
        session = self.session or BridgeSession(self.cfg["bridge"], self.cfg["timeout"])
        return session.send(prompt)
