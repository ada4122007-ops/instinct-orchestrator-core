"""A small HTTP front for the queue that already exists.

Four operations and nothing else: submit a task, read its status, read its result,
cancel it. Submission goes through the same inbox file the directory protocol uses,
so every rule the service already enforces (id validation, requires, verifier names,
the effect gate, backpressure) applies unchanged. Status, result and cancel read the
running service's own orchestrator, so there is one owner of the database.

Binding is loopback by default and every request needs a bearer token taken from an
environment variable the operator names. This is a control surface for one operator
on one machine, not a multi-tenant API.
"""
import json
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ID_OK = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")
MAX_BODY = 256 * 1024
TASK_PATH = re.compile(r"^/tasks/([^/]+)$")
RESULT_PATH = re.compile(r"^/tasks/([^/]+)/result$")


class ApiError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status
        self.message = message


def _bearer(headers):
    value = headers.get("Authorization") or ""
    if not value.startswith("Bearer "):
        return ""
    return value[len("Bearer "):].strip()


def make_handler(service, token):
    class Handler(BaseHTTPRequestHandler):
        server_version = "orchestrator-api/1"
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            return

        def _send(self, status, doc):
            body = json.dumps(doc, sort_keys=True, default=str).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _auth(self):
            if not token or _bearer(self.headers) != token:
                raise ApiError(401, "missing or wrong bearer token")

        def _body(self):
            try:
                length = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                raise ApiError(400, "bad Content-Length")
            if length > MAX_BODY:
                raise ApiError(413, "body too large")
            raw = self.rfile.read(length) if length else b"{}"
            try:
                doc = json.loads(raw.decode() or "{}")
            except (ValueError, UnicodeDecodeError):
                raise ApiError(400, "body is not JSON")
            if not isinstance(doc, dict):
                raise ApiError(400, "body must be a JSON object")
            return doc

        def _dispatch(self, method):
            try:
                self._auth()
                if method == "POST" and self.path == "/tasks":
                    return self._submit()
                m = RESULT_PATH.match(self.path)
                if method == "GET" and m:
                    return self._result(m.group(1))
                m = TASK_PATH.match(self.path)
                if method == "GET" and m:
                    return self._status(m.group(1))
                if method == "DELETE" and m:
                    return self._cancel(m.group(1))
                raise ApiError(404, "no such endpoint")
            except ApiError as e:
                self._send(e.status, {"error": e.message})
            except Exception as e:  # noqa: BLE001 - never leak a traceback to a client
                self._send(500, {"error": "%s: %s" % (type(e).__name__, str(e)[:200])})

        def _submit(self):
            doc = self._body()
            tid = str(doc.get("id") or "api-%d" % int(time.time() * 1000))
            if not ID_OK.match(tid):
                raise ApiError(400, "bad task id")
            prompt = doc.get("prompt")
            if not isinstance(prompt, str) or not prompt.strip():
                raise ApiError(400, "prompt must be a non-empty string")
            body = {"id": tid, "prompt": prompt}
            for key in ("requires", "verifier", "effect", "max_attempts", "expected_answer"):
                if key in doc:
                    body[key] = doc[key]
            try:
                service.enqueue_document(tid, body)
            except ValueError as e:
                # The service refused the document (an unauthorized effect, an unknown
                # verifier, a bad field). 202 here would tell the caller it was accepted.
                raise ApiError(400, str(e))
            return self._send(202, {"id": tid, "state": "submitted"})

        def _status(self, tid):
            row = service.task_status(tid)
            if row is None:
                raise ApiError(404, "no such task")
            return self._send(200, row)

        def _result(self, tid):
            doc = service.task_result(tid)
            if doc is None:
                raise ApiError(404, "no result yet")
            return self._send(200, doc)

        def _cancel(self, tid):
            if not service.cancel_task(tid):
                raise ApiError(404, "no such task")
            return self._send(200, {"id": tid, "state": "cancel_requested"})

        def do_GET(self):
            self._dispatch("GET")

        def do_POST(self):
            self._dispatch("POST")

        def do_DELETE(self):
            self._dispatch("DELETE")

    return Handler


def serve(service, host, port, token, ready=None):
    """Start the server in a background thread; returns (server, thread)."""
    httpd = ThreadingHTTPServer((host, port), make_handler(service, token))
    httpd.daemon_threads = True

    def run():
        if ready is not None:
            ready.set()
        httpd.serve_forever(poll_interval=0.1)

    thread = threading.Thread(target=run, name="http-api", daemon=True)
    thread.start()
    return httpd, thread
