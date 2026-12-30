"""Agent37Sandbox: PraisonAI's SandboxProtocol on one Agent37 sandbox."""

from __future__ import annotations

import asyncio
import base64
import logging
import os
import re
import shlex
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from pathlib import PurePosixPath
from typing import Any
from uuid import uuid4

from praisonaiagents.sandbox import ResourceLimits, SandboxConfig, SandboxResult, SandboxStatus, SecurityPolicy

from ._api import WAKE_WAIT_S, Agent37Error, Api

logger = logging.getLogger(__name__)

IDLE_S = 900  # the sandbox sleeps after 15 idle minutes
AUTO_DELETE_S = 86_400  # and Agent37 deletes it after a day asleep, if stop() never ran
MAX_TIMEOUT_S = 870  # one exec call waits 900 s
KILL_AFTER_S = 5
ANSWER_MARGIN_S = 20
READY_WAIT_S = 180
POLL_S = 1.0
QUIET_S = 60  # after this long without a command the sandbox may sleep, so wake it first
MAX_INLINE = 90_000  # Linux takes at most 128 KiB in one argument
READ_CHUNK = 360_000  # as base64 it stays below the 512 KB that exec returns


class Agent37Sandbox:
    """Runs code in one Agent37 sandbox. start() creates it, stop() deletes it.

    With ``sandbox_id`` it uses a sandbox that you made, and never deletes it.
    """

    def __init__(self, config: SandboxConfig | None = None, api_key: str | None = None, sandbox_id: str | None = None):
        self.config = config or SandboxConfig(sandbox_type="agent37")
        self._refuse_unkept()
        if not self.config.working_dir.startswith("/"):
            raise ValueError("working_dir must be an absolute path, such as /workspace")
        self._api_key = (api_key or os.environ.get("AGENT37_API_KEY", "")).strip()
        given = sandbox_id or self.config.metadata.get("agent37_sandbox_id")
        if given is not None and not re.fullmatch(r"[a-z0-9]+", str(given)):
            raise ValueError("sandbox_id must be an Agent37 sandbox id, such as ab12cd34ef")
        self._given_id = given
        self.sandbox_id: str | None = given
        self._api: Api | None = None
        self._active: tuple[str, bool] | None = None  # id and network access of the running sandbox
        self._closed = False
        self._warned: set[str] = set()
        self._lock = threading.Lock()  # one create or delete at a time
        self._lifecycle = ThreadPoolExecutor(1, "agent37")  # commands cannot take the thread that stop() needs
        self._callers_lock = threading.Lock()
        self._callers = 0  # callers inside start()
        self._used = False  # a caller got this sandbox from start()

    @property
    def is_available(self) -> bool:
        return bool(self._api_key)

    @property
    def sandbox_type(self) -> str:
        return "agent37"

    # Settings ------------------------------------------------------------------

    def _refuse_unkept(self) -> None:
        """Raise for a restriction this backend cannot keep. Warn for a setting it does not use."""
        config, policy, usual = self.config, self.config.security_policy, SecurityPolicy()
        blocked = ("blocked_paths", "blocked_commands", "blocked_imports")
        bad = [] if policy.allow_file_write else ["allow_file_write=False"]
        bad += [f for f in ("allowed_paths", "allowed_commands", "allowed_imports") if getattr(policy, f)]
        bad += [f for f in blocked if set(getattr(policy, f)) - set(getattr(usual, f))]
        bad += ["mount_paths"] if config.mount_paths else []
        if bad:
            raise ValueError(f"the agent37 sandbox cannot enforce: {', '.join(bad)}")
        ignored = []
        if not getattr(policy, "_is_default", False):
            ignored += [f for f in blocked if getattr(policy, f)]
            ignored += [] if policy.allow_subprocess else ["allow_subprocess=False"]
        ignored += ["image"] if config.image != SandboxConfig().image else []
        ignored += [] if config.auto_cleanup else ["auto_cleanup=False"]
        ignored += ["persist_files"] if config.persist_files else []
        if ignored:
            logger.warning("the agent37 sandbox does not apply: %s", ", ".join(ignored))

    def _warn_once(self, text: str) -> None:
        if text not in self._warned:
            self._warned.add(text)
            logger.warning(text)

    def _timeout(self, limits: ResourceLimits) -> int:
        """Return the timeout to use. Warn about limits that are not applied."""
        usual = ResourceLimits()
        fields = ("memory_mb", "cpu_percent", "max_processes", "max_open_files", "disk_write_mb")
        ignored = [f for f in fields if getattr(limits, f) != getattr(usual, f)]
        if ignored:
            self._warn_once(f"the agent37 sandbox does not apply: {', '.join(ignored)}")
        if 0 < limits.timeout_seconds <= MAX_TIMEOUT_S:
            return max(1, int(limits.timeout_seconds))
        self._warn_once(f"the agent37 sandbox stops a command after {MAX_TIMEOUT_S} s, "
                        f"timeout_seconds={limits.timeout_seconds} is not possible")
        return MAX_TIMEOUT_S

    def _network(self) -> bool:
        # The rule of PraisonAI's docker backend: an explicit policy can only take the network away.
        policy = self.config.security_policy
        if not self.config.resource_limits.network_enabled:
            return False
        if policy.allow_network or getattr(policy, "_is_default", False):
            return True
        self._warn_once("the agent37 sandbox has no network: SecurityPolicy.allow_network is False")
        return False

    # Lifecycle -----------------------------------------------------------------

    def _start(self, explicit: bool) -> None:
        with self._lock:
            if self._active is not None:
                return
            if self._closed and not explicit:
                raise RuntimeError("the agent37 sandbox is stopped, call start() first")
            if not re.fullmatch(r"[!-~]+", self._api_key):
                raise RuntimeError("the agent37 sandbox needs a valid key in AGENT37_API_KEY")
            self._closed = False
            self._api = self._api or Api(self._api_key)
            network = self._network()
            if self._given_id is not None:
                box = self._api.get(self._given_id)
            else:
                if self.sandbox_id is not None:  # an earlier delete failed
                    self._delete()
                box = self._create(network)
                self.sandbox_id = box["id"]
                self._used = False
            try:
                has_network = self._wait_ready(box, network)
                self._make_working_dir()
            except BaseException as exc:
                if self._given_id is None:
                    self._undo_start(exc)
                raise
            self._active = (self.sandbox_id, has_network)

    def _create(self, network: bool) -> dict[str, Any]:
        key = uuid4().hex
        name = f"praisonai-{key[:12]}"
        body = {
            "name": name,
            "metadata": {"created_by": "praisonai-agent37", **(self.config.metadata.get("agent37_metadata") or {})},
            "network": "allow-all" if network else "deny-all",
            "auto_sleep": True, "idle_timeout_seconds": IDLE_S, "auto_delete_seconds": AUTO_DELETE_S,
        }
        try:
            box = self._api.create(body, key)
            if not isinstance(box.get("id"), str):
                raise Agent37Error("Agent37 create: the answer has no id", 200, "bad_answer")
            return box
        except Agent37Error as exc:
            if not exc.unclear:
                raise
            # The sandbox may exist although no id came back. Its name finds it.
            left = [f"name {name}"]
            with suppress(Agent37Error):
                left = self._api.find(name)
                for sandbox_id in list(left):
                    self._api.delete(sandbox_id)
                    left.remove(sandbox_id)
            if not left:
                raise
            raise Agent37Error(f"{exc}. This sandbox may be left in your workspace: {', '.join(left)}",
                               exc.status, exc.code) from None

    def _undo_start(self, exc: BaseException) -> None:
        sandbox_id = self.sandbox_id
        try:
            self._delete()
        except Agent37Error:  # the id stays, so stop() or start() can delete it later
            raise Agent37Error(f"{exc}. Sandbox {sandbox_id} could not be deleted, call stop() again") from None

    def _wait_ready(self, box: dict[str, Any], network: bool) -> bool:
        """Wait for the sandbox and return whether it has network access."""
        end = time.monotonic() + READY_WAIT_S
        while box.get("status") not in ("running", "sleeping"):  # a command wakes a sleeping one
            if box.get("status") in ("stopped", "failed", "deleting", "deleted"):
                raise Agent37Error(f"Agent37 sandbox {self.sandbox_id} is {box['status']}")
            if time.monotonic() > end:
                raise Agent37Error(f"Agent37 sandbox {self.sandbox_id} was not ready after {READY_WAIT_S} s")
            time.sleep(POLL_S)
            box = self._api.get(self.sandbox_id)
        if not network and box.get("network") != "deny-all":
            raise Agent37Error(f"Agent37 sandbox {self.sandbox_id} has network access, but the config allows none")
        return box.get("network") != "deny-all"

    def _make_working_dir(self) -> None:
        # The default user cannot create /workspace, so root does it. A directory that exists stays as it is.
        path = shlex.quote(self.config.working_dir)
        done = self._api.exec(self.sandbox_id, f"mkdir -p -- {path} 2>/dev/null; test -d {path} || "
                              '{ echo "$(id -u):$(id -g)"; exit 9; }', retry=True, within=WAKE_WAIT_S)
        owner = str(done.get("stdout")).strip()
        if done["exit_code"] == 9 and re.fullmatch(r"\d+:\d+", owner):
            done = self._api.exec(self.sandbox_id, f"test -d {path} || {{ mkdir -p -- {path} && chown {owner} {path}; }}",
                                  root=True, retry=True)
        if done["exit_code"] != 0:
            raise Agent37Error(f"Agent37 sandbox: could not create the working directory {self.config.working_dir}")

    def _delete(self) -> None:
        self._active = None
        try:
            self._api.delete(self.sandbox_id)
        except Agent37Error as exc:
            raise Agent37Error(f"Agent37 sandbox {self.sandbox_id} is not deleted: {exc}", exc.status, exc.code) from None
        self.sandbox_id = None

    def _stop(self, unused_only: bool = False) -> None:
        with self._lock:
            if unused_only:
                with self._callers_lock:
                    if self._callers or self._used:
                        return
            else:
                self._closed = True
            if self._given_id is not None:
                self._active = None
            elif self.sandbox_id is not None:
                self._delete()

    async def _in_lifecycle(self, call, *args) -> None:
        try:
            work = asyncio.get_running_loop().run_in_executor(self._lifecycle, call, *args)
        except RuntimeError:  # Python is exiting and starts no more threads
            call(*args)
            return
        await work

    async def _enter(self, explicit: bool) -> None:
        with self._callers_lock:
            self._callers += 1
        task = asyncio.create_task(self._in_lifecycle(self._start, explicit))
        try:
            await asyncio.shield(task)
        except BaseException:
            # The thread goes on after a cancel. Wait for it, then delete what nobody uses.
            await asyncio.shield(asyncio.create_task(self._leave(task)))
            raise
        with self._callers_lock:
            self._callers -= 1
            self._used = True

    async def _leave(self, task: asyncio.Task) -> None:
        with suppress(Exception):
            await task
        with self._callers_lock:
            self._callers -= 1
        try:
            await self._in_lifecycle(self._stop, True)
        except Agent37Error as exc:
            logger.warning("%s", exc)

    async def start(self) -> None:
        """Create the sandbox. A second call does nothing."""
        await self._enter(True)

    async def stop(self) -> None:
        """Delete the sandbox. If that fails the id is kept, and the next stop() tries again."""
        await asyncio.shield(asyncio.create_task(self._in_lifecycle(self._stop)))

    async def cleanup(self) -> None:
        await self.stop()

    async def reset(self) -> None:
        """Delete the sandbox and create a new one."""
        if self._given_id is not None:
            raise RuntimeError("reset() would delete your own sandbox, so it is off when you pass a sandbox id")
        await self.stop()
        await self.start()

    def get_status(self) -> dict[str, Any]:
        active = self._active
        return {"available": self.is_available, "type": self.sandbox_type, "running": active is not None,
                "sandbox_id": self.sandbox_id, "network": active[1] if active else None, "resource_usage": {}}

    # Commands ------------------------------------------------------------------

    async def execute(self, code: str, language: str = "python", limits: ResourceLimits | None = None,
                      env: dict[str, str] | None = None, working_dir: str | None = None) -> SandboxResult:
        """Run Python or bash code."""
        program = {"python": "python3", "python3": "python3", "bash": "bash", "sh": "bash", "shell": "bash"}
        if language.lower() not in program:
            return SandboxResult(status=SandboxStatus.FAILED, error=f"agent37 runs python or bash, not {language!r}")
        return await self._run([program[language.lower()], "-c", code], limits, env, working_dir)

    async def run_command(self, command: str | list[str], limits: ResourceLimits | None = None,
                          env: dict[str, str] | None = None, working_dir: str | None = None,
                          shell: bool = True) -> SandboxResult:
        """Run a command. A string goes through bash, a list runs as it is."""
        if not isinstance(command, str):
            argv = list(command)
        elif shell:
            argv = ["bash", "-c", command]
        else:
            try:
                argv = shlex.split(command)
            except ValueError:
                return SandboxResult(status=SandboxStatus.FAILED, error="the command has an open quote")
        return await self._run(argv, limits, env, working_dir)

    async def execute_file(self, file_path: str, args: list[str] | None = None, limits: ResourceLimits | None = None,
                           env: dict[str, str] | None = None) -> SandboxResult:
        """Run a Python or shell file that is in the sandbox."""
        program = "bash" if PurePosixPath(file_path).suffix in (".sh", ".bash") else "python3"
        return await self._run([program, self._path(file_path), *(args or [])], limits, env, None)

    async def _run(self, argv, limits, env, working_dir) -> SandboxResult:
        try:
            await self._enter(False)
            return await asyncio.to_thread(self._run_now, argv, limits, env, working_dir)
        except (RuntimeError, ValueError) as exc:  # Agent37Error is a RuntimeError
            return SandboxResult(status=SandboxStatus.FAILED, error=str(exc))

    def _running(self) -> tuple[str, bool]:
        active = self._active
        if active is None:
            raise RuntimeError("the agent37 sandbox is stopped, call start() first")
        return active

    def _awake(self) -> tuple[str, bool]:
        active = self._running()
        if time.monotonic() - self._api.last_exec > QUIET_S:
            self._api.wake(active[0])
        return active

    def _run_now(self, argv, limits, env, working_dir) -> SandboxResult:
        sandbox_id, network = self._running()
        limits = limits or self.config.resource_limits
        if network and not (limits.network_enabled and self._network()):  # the config may have changed
            raise RuntimeError("this sandbox was created with network access, and this call allows none")
        if limits.network_enabled and not network:
            self._warn_once("this agent37 sandbox was created without network access, and a call cannot add it")
        timeout = self._timeout(limits)
        values = {**self.config.env, **(env or {})}
        if any(not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) for name in values):
            raise ValueError("an env name may hold only letters, digits and _, and must not start with a digit")
        words = [str(word) for word in argv]
        if not words or not words[0]:
            raise ValueError("the command is empty")
        if words[0].startswith("-") or "=" in words[0]:  # env would read it as an option or a variable
            raise ValueError("the command must start with the name of a program")
        head = ["timeout", "-k", str(KILL_AFTER_S), str(timeout), "env", *(f"{k}={v}" for k, v in values.items())]
        where = f"cd -- {shlex.quote(self._path(working_dir or '.'))} && "
        command = where + shlex.join(head + words)
        script = None
        size = self._size(command)
        self._awake()
        if size > MAX_INLINE and len(words) == 3 and words[0] in ("python3", "bash") and words[1] == "-c":
            script = f"/tmp/praisonai-{uuid4().hex}"
            self._put(sandbox_id, script, self._encode(words[2]))
            loader = f"exec(compile(open({script!r}, encoding='utf-8').read(), '<string>', 'exec'))"
            words = ["python3", "-c", loader] if words[0] == "python3" else [words[0], script]
            command = where + shlex.join(head + words)
        try:
            if self._size(command) > MAX_INLINE:
                raise ValueError(f"the arguments and env values are longer than {MAX_INLINE} bytes")
            return self._exec_result(sandbox_id, command, timeout)
        finally:
            if script:
                with suppress(Agent37Error):
                    self._api.exec(sandbox_id, f"rm -f {script}")

    def _exec_result(self, sandbox_id: str, command: str, timeout: int) -> SandboxResult:
        clock = time.monotonic()
        done, error, status = {}, None, SandboxStatus.FAILED
        try:
            done = self._api.exec(sandbox_id, command, timeout=timeout + KILL_AFTER_S + ANSWER_MARGIN_S)
        except Agent37Error as exc:
            error = str(exc)
            if exc.timed_out:
                status = SandboxStatus.TIMEOUT
            if exc.unclear:
                error += ". The command may have run or may still run. It was not sent again"
        took = done.get("_seconds", time.monotonic() - clock)
        ended = time.time()
        code = done.get("exit_code")
        if code == 0:
            status = SandboxStatus.COMPLETED
        elif code in (124, 137) and took >= timeout:  # what timeout(1) returns. A program can return them too
            status, error = SandboxStatus.TIMEOUT, f"the command was stopped after {timeout} s"
        limit = self.config.security_policy.max_output_size
        out, out_cut = self._cut(str(done.get("stdout") or ""), limit)
        err, err_cut = self._cut(str(done.get("stderr") or ""), limit)
        return SandboxResult(status=status, exit_code=code, stdout=out, stderr=err, error=error, duration_seconds=took,
                             started_at=ended - took, completed_at=ended,
                             metadata={"sandbox_id": sandbox_id,
                                       "truncated": bool(done.get("truncated")) or out_cut or err_cut})

    @staticmethod
    def _cut(text: str, limit: int) -> tuple[str, bool]:
        data = text.encode("utf-8", "replace")
        if len(data) <= limit:
            return text, False
        return data[:limit].decode("utf-8", "ignore") + f"\n[output cut at {limit} bytes]", True

    # Files ---------------------------------------------------------------------

    @staticmethod
    def _encode(text: str) -> bytes:
        try:
            return text.encode("utf-8")
        except UnicodeEncodeError:  # its text would show the content
            raise ValueError("the text is not valid Unicode") from None

    def _size(self, command: str) -> int:
        if "\0" in command:
            raise ValueError("a command, path or env value must not hold a null byte")
        return len(self._encode(command))

    def _path(self, path: str) -> str:
        return str(PurePosixPath(self.config.working_dir) / path)

    async def write_file(self, path: str, content: str | bytes) -> bool:
        """Write a file. Until the last step the old file stays as it was. Raises when the write fails."""
        data = self._encode(content) if isinstance(content, str) else bytes(content)
        await self._enter(False)
        await self._files(self._put, self._path(path), data)
        return True

    async def _files(self, call, *args):
        return await asyncio.to_thread(lambda: call(self._awake()[0], *args))

    def _put(self, sandbox_id: str, path: str, data: bytes) -> None:
        final = shlex.quote(path)
        self._size(final)
        # The part lies beside the real file, also when the path is a link to another disk. So mv is a rename.
        find = (f'to=$(readlink -f -- {final} && echo x) && to="${{to%?x}}" && '  # "x" keeps a newline at the end
                f'part="${{to%/*}}/.praisonai-{uuid4().hex}" && ')
        step = MAX_INLINE // 4 * 3 - 3000
        try:
            for start in range(0, max(len(data), 1), step):
                text = base64.b64encode(data[start:start + step]).decode()
                make = f"mkdir -p -- {shlex.quote(str(PurePosixPath(path).parent))} && " if start == 0 else ""
                self._step(sandbox_id, f"{make}{find}printf %s '{text}' | base64 -d >> \"$part\"", path)
            # Follow a link and keep the mode, as a plain write does. The size check catches a full disk.
            self._step(sandbox_id, f'{find}test "$(stat -c %s "$part")" = {len(data)} && test ! -d "$to" && '
                       'if test -e "$to"; then test -w "$to" && chmod --reference="$to" "$part"; else chmod 644 "$part"; fi && '
                       'mv -fT "$part" "$to"', path)
        except BaseException:
            with suppress(Agent37Error):
                self._api.exec(sandbox_id, f'{find}rm -f "$part"')
            raise

    def _step(self, sandbox_id: str, command: str, path: str) -> None:
        try:
            done = self._api.exec(sandbox_id, command)
        except Agent37Error as exc:
            raise Agent37Error(f"could not write {path}: {exc}", exc.status, exc.code) from None
        if done["exit_code"] != 0:
            raise Agent37Error(f"could not write {path}: the sandbox refused it (exit code {done['exit_code']})")

    @staticmethod
    def _denied(name: str) -> str:
        # "No access to a folder above" is an error, not "there is no such file".
        return f"LC_ALL=C stat -L -- {name} 2>&1 >/dev/null | grep -q 'Permission denied$' && exit 45; "

    async def read_file(self, path: str) -> str | bytes | None:
        """Read a file: text if it is UTF-8, else bytes. None if there is no such file."""
        await self._enter(False)
        return await self._files(self._get, self._path(path))

    def _get(self, sandbox_id: str, path: str) -> str | bytes | None:
        name, data, seen = shlex.quote(path), b"", None
        self._size(name)
        while True:
            done = self._api.exec(sandbox_id, self._denied(name) + f"test -f {name} || exit 44; exec 3< {name} || exit 45; "
                                  f"stat -Lc '%s %y %i' /proc/self/fd/3 && tail -c +{len(data) + 1} <&3 | "
                                  f"head -c {READ_CHUNK} | base64 -w0", retry=True)
            if done["exit_code"] == 44 and seen is None:
                return None
            stamp, _, text = str(done.get("stdout")).partition("\n")
            if done["exit_code"] != 0 or done.get("truncated") or not stamp:
                raise Agent37Error(f"could not read {path}")
            if seen not in (None, stamp):
                raise Agent37Error(f"could not read {path}: it changed while it was read")
            seen, chunk = stamp, base64.b64decode(text)
            data += chunk
            if len(data) >= int(stamp.split()[0]):
                break
            if not chunk:
                raise Agent37Error(f"could not read {path}")
        try:
            return data.decode("utf-8")
        except UnicodeDecodeError:
            return data

    async def list_files(self, path: str = "/") -> list[str]:
        """List the files directly in a directory, as absolute paths."""
        await self._enter(False)
        return await self._files(self._list, self._path(path))

    def _list(self, sandbox_id: str, path: str) -> list[str]:
        name = shlex.quote(path.rstrip("/") + "/")
        self._size(name)
        done = self._api.exec(sandbox_id, self._denied(name) + f"test -d {name} || exit 44; test -r {name} && test -x {name} || exit 45; "
                              f"find {name} -mindepth 1 -maxdepth 1 -type f -print0 | base64 -w0", retry=True)
        if done["exit_code"] == 44:
            return []
        if done["exit_code"] != 0 or done.get("truncated"):
            raise Agent37Error(f"could not list {path}")
        return sorted(os.fsdecode(item) for item in base64.b64decode(done["stdout"]).split(b"\0") if item)
