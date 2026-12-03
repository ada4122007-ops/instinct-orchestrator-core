"""Keep secret values out of what the service stores.

The orchestrator already keeps secrets out of payloads and gives a worker only an
allowlisted environment. What was missing is the other direction: a worker (or a
provider error, or a rejected file) can put a secret into text the service writes to
disk — a result file, a rejection reason, the status heartbeat. This module scrubs
those values on the way out.

Values are never invented here: the service collects them from the environment
variables the operator names in the config, at start-up.
"""
MIN_SECRET_LEN = 6
MASK = "***"


def collect(environ, names):
    """The values to scrub: everything the named environment variables hold."""
    out = []
    for name in names or ():
        value = (environ.get(name) or "").strip()
        if len(value) >= MIN_SECRET_LEN:
            out.append(value)
    return sorted(set(out), key=len, reverse=True)


def text(value, secrets):
    """Replace every occurrence of every secret with the mask."""
    if not isinstance(value, str) or not value or not secrets:
        return value
    for secret in secrets:
        if secret and secret in value:
            value = value.replace(secret, MASK)
    return value


def walk(value, secrets):
    """Scrub a JSON-shaped value: strings and the keys of dicts, recursively."""
    if isinstance(value, str):
        return text(value, secrets)
    if isinstance(value, list):
        return [walk(v, secrets) for v in value]
    if isinstance(value, tuple):
        return tuple(walk(v, secrets) for v in value)
    if isinstance(value, dict):
        return {text(k, secrets): walk(v, secrets) for k, v in value.items()}
    return value
