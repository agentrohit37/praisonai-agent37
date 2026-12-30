"""A fake Agent37: two hosts with the documented paths, headers and answers. Commands really run."""

import json
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from praisonai_agent37 import _api, sandbox

KEY = "sk_live_test"


class Fake:
    def __init__(self, root):
        self.root = root  # stands in for /workspace
        self.boxes, self.by_key, self.requests, self.faults = {}, {}, [], []
        self.first_status = "running"
        self.lock = threading.Lock()

    def fail(self, what, status, code="", times=1, after=False, headers=None, raw=None, match=""):
        """Answer the next calls of this kind with an error. status 0 drops the connection.
        after=True does the work first, so only the answer is lost."""
        self.faults.append({"what": what, "status": status, "code": code, "times": times, "after": after,
                            "headers": headers or {}, "raw": raw, "match": match})

    def fault(self, what, body):
        with self.lock:
            for f in self.faults:
                if f["what"] == what and f["times"] > 0 and f["match"] in body.get("command", ""):
                    f["times"] -= 1
                    return f
        return None

    def count(self, what):
        return sum(r["what"] == what for r in self.requests)

    def commands(self, text=""):
        return [r["body"]["command"] for r in self.requests if r["what"] == "exec" and text in r["body"]["command"]]

    @property
    def alive(self):
        return list(self.boxes)

    def work(self, what, box_id, body, headers):
        if what == "create":
            with self.lock:
                key = headers.get("Idempotency-Key")
                if key not in self.by_key:
                    box_id = f"box{len(self.by_key) + 1}"
                    self.by_key[key] = box_id
                    self.boxes[box_id] = {"id": box_id, "status": self.first_status, "network": "allow-all", **body}
                return 201, dict(self.boxes[self.by_key[key]])
        if what == "list":
            return 200, {"data": list(self.boxes.values())}
        if box_id not in self.boxes:
            return 404, {"error": "not_found"} if what == "exec" else {"error": {"code": "not_found", "message": "x"}}
        if what == "get":
            answer = dict(self.boxes[box_id])
            if self.first_status == "provisioning":
                self.boxes[box_id]["status"] = "running"
            return 200, answer
        if what == "delete":
            del self.boxes[box_id]
            return 200, {"id": box_id, "deleted": True}
        command = body["command"].replace("/workspace", str(self.root))
        done = subprocess.run(["sh", "-c", command], check=False, capture_output=True, cwd=self.root)
        cap = 512 * 1024
        return 200, {"exit_code": done.returncode if done.returncode >= 0 else 128 - done.returncode,
                     "stdout": done.stdout[:cap].decode("utf-8", "replace"),
                     "stderr": done.stderr[:cap].decode("utf-8", "replace"),
                     "truncated": max(len(done.stdout), len(done.stderr)) > cap}


def serve(fake, host):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def answer(self, status, data, headers=()):
            raw = data if isinstance(data, bytes) else json.dumps(data).encode()
            self.send_response(status)
            for name, value in dict(headers).items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def handle_any(self):
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
            parts = self.path.strip("/").split("/")
            what = {("POST", 2): "create", ("GET", 2): "list", ("GET", 3): "get", ("DELETE", 3): "delete",
                    ("POST", 4): "exec"}.get((self.command, len(parts)))
            right_host = (what == "exec") == (host == "exec")
            if what is None or parts[:2] != ["v1", "instances"] or not right_host:
                return self.answer(404, {"error": {"code": "wrong_host_or_path"}})
            sent = self.headers.get("X-Agent37-Key") if host == "exec" else self.headers.get("Authorization")
            if sent != (KEY if host == "exec" else f"Bearer {KEY}"):
                flat = {"error": "invalid_api_key", "message": f"bad key {sent}"}
                return self.answer(401, flat if host == "exec" else {"error": {"code": "invalid_api_key"}})
            with fake.lock:
                fake.requests.append({"what": what, "body": body, "headers": dict(self.headers), "at": time.time()})
            fault = fake.fault(what, body)
            if fault and fault["after"]:
                fake.work(what, parts[2] if len(parts) > 2 else None, body, self.headers)
            if fault and fault["status"] == 0:
                self.close_connection = True
                return self.connection.close()
            if fault:
                error = {"error": fault["code"]} if host == "exec" else {
                    "error": {"code": fault["code"], "message": json.dumps(body)}}
                raw = fault["raw"] if fault["raw"] is not None else error
                return self.answer(fault["status"], raw, fault["headers"])
            try:
                self.answer(*fake.work(what, parts[2] if len(parts) > 2 else None, body, self.headers))
            except (BrokenPipeError, ConnectionResetError):
                pass

        do_GET = do_POST = do_DELETE = handle_any

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, args=(0.02,), daemon=True).start()
    return server


@pytest.fixture
def cloud(tmp_path, monkeypatch):
    root = tmp_path / "workspace"
    root.mkdir()
    fake = Fake(root)
    api, execs = serve(fake, "api"), serve(fake, "exec")
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(_api, "API_URL", f"http://127.0.0.1:{api.server_port}")
    monkeypatch.setattr(_api, "EXEC_URL", f"http://127.0.0.1:{execs.server_port}")
    monkeypatch.setattr(_api, "RETRY_WAIT_S", 0.01)
    monkeypatch.setattr(sandbox, "POLL_S", 0.01)
    monkeypatch.setenv("AGENT37_API_KEY", KEY)
    yield fake
    for server in (api, execs):
        server.shutdown()
        server.server_close()
