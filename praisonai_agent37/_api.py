"""The few Agent37 HTTP calls this package needs. See https://www.agent37.com/docs/llms.txt"""

from __future__ import annotations

import re
import socket
import time
import urllib.request
from typing import Any

import httpx

API_URL = "https://api.agent37.com"  # create, get, list, delete: Authorization: Bearer
EXEC_URL = "https://sandbox.agent37.app"  # exec: X-Agent37-Key
ATTEMPTS = 3
REFUSED_ATTEMPTS = 7  # with the waits about a minute, as long as an instance can refuse commands
WAKE_WAIT_S = 200  # Agent37 gives a wake about 3 minutes
WAKE_CODES = ("try_again", "wake_failed", "wake_timeout")
RETRY_WAIT_S = 1.0
MAX_RETRY_WAIT_S = 30.0

_HINTS = {
    "invalid_api_key": "check AGENT37_API_KEY",
    "ip_not_allowed": "the key does not accept requests from this IP address",
    "insufficient_balance": "add funds to the Agent37 workspace",
    "instance_suspended": "add funds to the Agent37 workspace",
    "instance_limit_reached": "the workspace is at its memory limit, delete or stop other sandboxes",
    "not_found": "the sandbox does not exist or belongs to another workspace",
    "no_capacity": "no room for a new sandbox right now, try again later",
}


class Agent37Error(RuntimeError):
    """A failed Agent37 call. The text never holds the key, a command, env values or file contents."""

    def __init__(self, message: str, status: int | None = None, code: str = "", *,
                 timed_out: bool = False, sent: bool = True, refused: bool = False, retry_after: float = 0):
        super().__init__(message)
        self.status = status  # None: no answer
        self.code = code
        self.timed_out = timed_out
        self.sent = sent  # False: the request never left
        self.refused = refused  # True: Agent37 did not start the command
        self.retry_after = retry_after
        self.earlier_unclear = False  # True: an earlier try of the same call may have taken effect

    @property
    def unclear(self) -> bool:
        """True when the request may have taken effect although it failed."""
        if self.earlier_unclear:
            return True
        return self.sent and not self.refused and (self.status is None or self.status >= 500 or self.status < 300)


def _transport() -> httpx.HTTPTransport | None:
    # Agent37 sends nothing while a command runs, so the socket needs TCP keepalive.
    # httpx ignores the proxy variables when it gets a transport, so behind a proxy keep its own.
    if set(urllib.request.getproxies()) - {"no"}:  # "no" comes from NO_PROXY alone
        return None
    options = [(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)]
    idle = getattr(socket, "TCP_KEEPIDLE", None) or getattr(socket, "TCP_KEEPALIVE", None)
    if idle is not None:
        options.append((socket.IPPROTO_TCP, idle, 15))
    if hasattr(socket, "TCP_KEEPINTVL"):
        options.append((socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 15))
    return httpx.HTTPTransport(socket_options=options)


class Api:
    def __init__(self, api_key: str):
        self._key = api_key
        self.last_exec = time.monotonic()
        self._http = httpx.Client(transport=_transport(), headers={"User-Agent": "praisonai-agent37"})

    def create(self, body: dict[str, Any], key: str) -> dict[str, Any]:
        # The same Idempotency-Key gives the same sandbox back, so a resend does not make a second one.
        return self._call("create", "POST", "/v1/instances", body, {"Idempotency-Key": key}, timeout=120, retry=True)

    def get(self, sandbox_id: str) -> dict[str, Any]:
        return self._call("get", "GET", f"/v1/instances/{sandbox_id}", retry=True)

    def find(self, name: str) -> list[str]:
        boxes = self._call("list", "GET", "/v1/instances", retry=True).get("data") or []
        return [box["id"] for box in boxes if box.get("name") == name]

    def delete(self, sandbox_id: str) -> None:
        try:
            self._call("delete", "DELETE", f"/v1/instances/{sandbox_id}", retry=True)
        except Agent37Error as exc:
            if exc.status != 404:  # 404: already gone
                raise

    def exec(self, sandbox_id: str, command: str, *, timeout: float = 60, root: bool = False,
             retry: bool = False, within: float | None = None) -> dict[str, Any]:
        body = {"command": command, **({"user": "root"} if root else {})}
        done = self._call("exec", "POST", f"/v1/instances/{sandbox_id}/exec", body, timeout=timeout, retry=retry,
                          within=within)
        if not isinstance(done.get("exit_code"), int):
            raise Agent37Error("Agent37 exec: the answer has no exit code", 200, "bad_answer")
        self.last_exec = time.monotonic()
        return done

    def wake(self, sandbox_id: str) -> None:
        """Wait until the sandbox runs commands, so that a wake does not count as command time."""
        self.exec(sandbox_id, "true", retry=True, within=WAKE_WAIT_S)

    def _call(self, what: str, method: str, path: str, body: Any = None, headers: dict[str, str] | None = None,
              *, timeout: float = 60, retry: bool = False, within: float | None = None) -> dict[str, Any]:
        """Send a request, with retries if they are safe. ``within`` replaces timeout: all tries together stay below it."""
        end = None if within is None else time.monotonic() + within
        unclear = False
        refusals = failures = 0  # counted apart: a refusal does not use up the tries for other errors
        while True:
            try:
                return self._once(what, method, path, body, headers, max(1.0, end - time.monotonic()) if end else timeout)
            except Agent37Error as exc:
                exc.earlier_unclear = unclear
                unclear = exc.unclear
                again = exc.status in (None, 429, 500, 502, 503, 504) or exc.code == "try_again"
                # Agent37 did not start a refused command, so sending it again is safe.
                refused = exc.refused and exc.code == "try_again"
                if not (retry and again or refused) or exc.code == "provisioning_failed":
                    raise
                refusals, failures = refusals + refused, failures + (not refused)
                if refusals >= REFUSED_ATTEMPTS or failures >= ATTEMPTS or exc.retry_after > MAX_RETRY_WAIT_S:
                    raise
                wait = max(exc.retry_after, RETRY_WAIT_S * 2 ** ((refusals if refused else failures) - 1))
                if end and time.monotonic() + wait >= end:
                    raise
            time.sleep(wait)

    def _once(self, what, method, path, body, headers, timeout) -> dict[str, Any]:
        if what == "exec":
            url, auth = EXEC_URL, {"X-Agent37-Key": self._key}
        else:
            url, auth = API_URL, {"Authorization": f"Bearer {self._key}"}
        began = time.monotonic()
        # "from None": the httpx error holds the request, and with it the key and the command.
        try:
            answer = self._http.request(method, url + path, json=body, headers={**auth, **(headers or {})},
                                        timeout=httpx.Timeout(timeout, connect=15))
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout):
            raise Agent37Error(f"Agent37 {what}: could not connect", sent=False) from None
        except httpx.TimeoutException:
            raise Agent37Error(f"Agent37 {what}: no answer after {timeout:.0f} s", timed_out=True) from None
        except httpx.HTTPError as exc:
            raise Agent37Error(f"Agent37 {what}: the connection broke ({type(exc).__name__})") from None
        try:
            data = answer.json()
        except ValueError:
            data = None
        if answer.is_success:
            if isinstance(data, dict):
                return {**data, "_seconds": time.monotonic() - began}  # of this try, without earlier ones
            raise Agent37Error(f"Agent37 {what}: the answer is not a JSON object", answer.status_code, "bad_answer")
        # The management API sends {"error": {"code": ...}}, the exec host can also send {"error": "code"}.
        error = data.get("error") if isinstance(data, dict) else None
        code = error.get("code") if isinstance(error, dict) else error
        code = code if isinstance(code, str) and re.fullmatch(r"[a-z0-9_]{1,60}", code) else ""
        # The server's own message is left out: it could repeat a part of the request.
        text = f"Agent37 {what}: HTTP {answer.status_code}" + (f" {code}" if code else "")
        text += f" ({_HINTS[code]})" if code in _HINTS else ""
        after = answer.headers.get("retry-after", "")
        after = float(after) if after.isascii() and after.isdecimal() else 0
        if after > MAX_RETRY_WAIT_S:
            text += f". Agent37 asks to wait {after:.0f} s before the next try"
        refused = what == "exec" and answer.status_code in (409, 503) and code in WAKE_CODES
        raise Agent37Error(text, answer.status_code, code, refused=refused, retry_after=after)
