"""Live check against the real Agent37 API. It creates two sandboxes and deletes them.

    AGENT37_API_KEY=... python tests/live_check.py
"""

import asyncio
import sys
from uuid import uuid4

from praisonaiagents.managed._sandbox_adapter import SandboxComputeAdapter
from praisonaiagents.sandbox import ResourceLimits, SandboxConfig, SandboxManager, SandboxStatus

from praisonai_agent37 import Agent37Error, Agent37Sandbox
from praisonai_agent37._api import Api

RUN = uuid4().hex
CONNECT = "import socket; socket.create_connection(('1.1.1.1', 443), 8); print('connected')"
results = []


def step(name, ok, detail=""):
    results.append(bool(ok))
    print("PASS" if ok else "FAIL", name, "" if ok else detail, flush=True)


def config(**kw):
    return SandboxConfig(sandbox_type="agent37",
                         metadata={"agent37_metadata": {"purpose": "live-check", "run": RUN}}, **kw)


def gone(api, sandbox_id):
    try:
        return api.get(sandbox_id).get("status") in ("deleting", "deleted")
    except Agent37Error as exc:
        return exc.status == 404


async def manager_steps(api):
    async with SandboxManager(config()) as box:
        first = box.sandbox_id
        info = api.get(first)
        step("SandboxManager starts a sandbox", box.get_status()["running"])
        step("the sandbox has the tag, auto sleep and auto delete",
             (info.get("metadata") or {}).get("purpose") == "live-check" and info.get("auto_sleep") is True
             and info.get("auto_delete_seconds") == 86400)
        done = await box.execute("print(6 * 7)")
        step("run Python", done.stdout == "42\n" and done.status == SandboxStatus.COMPLETED, done)
        done = await box.execute("echo a | tr a b; pwd", language="bash", env={"X": "1"})
        step("run bash in /workspace", done.stdout == "b\n/workspace\n", done)
        done = await box.execute("print(len('''" + "x" * 200_000 + "'''))")
        step("run 200 KB of code", done.stdout == "200000\n", done.error)
        for name, content in (("text", "héllo\n"), ("binary", bytes(range(256)) * 2000)):
            await box.write_file(f"dir/{name}", content)
            step(f"write and read a {name} file", await box.read_file(f"dir/{name}") == content)
        step("list files", await box.list_files("dir") == ["/workspace/dir/binary", "/workspace/dir/text"])
        done = await box.run_command("exit 3")
        step("exit code 3", done.exit_code == 3 and done.status == SandboxStatus.FAILED, done)
        done = await box.run_command("echo early; sleep 60", limits=ResourceLimits(timeout_seconds=3))
        step("timeout", done.status == SandboxStatus.TIMEOUT and done.stdout == "early\n", done)
        done = await box.execute(CONNECT)
        step("no network by default", info.get("network") == "deny-all" and done.exit_code not in (None, 0)
             and "connected" not in done.stdout, done)
        own = Agent37Sandbox(config(), sandbox_id=first)
        await own.start()
        await own.stop()
        step("a sandbox named by id is kept", not gone(api, first))
    step("stop deletes the sandbox", gone(api, first))
    await box.stop()
    step("a second stop does nothing", True)


async def tools_run_on_steps(api):
    adapter = SandboxComputeAdapter("agent37", config=config(resource_limits=ResourceLimits(network_enabled=True)))
    sandbox_id = None
    try:
        info = await adapter.provision(None)
        sandbox_id = adapter._sandbox.sandbox_id
        done = await adapter.execute(info.instance_id, "echo piped | tr a-z A-Z")
        step("tools_run_on runs a command", done == {"stdout": "PIPED\n", "stderr": "", "exit_code": 0}, done)
        done = await adapter.execute(info.instance_id, "exit 7")
        step("tools_run_on returns the exit code", done["exit_code"] == 7, done)
        done = await adapter._sandbox.execute(CONNECT)
        step("network_enabled=True opens the network", done.stdout == "connected\n", done)
    finally:
        await adapter.shutdown("")
    step("tools_run_on deletes the sandbox", gone(api, sandbox_id))


async def main():
    probe = Agent37Sandbox()
    if not probe.is_available:
        sys.exit("set AGENT37_API_KEY")
    api = Api(probe._api_key)
    try:
        for part in (manager_steps, tools_run_on_steps):
            try:
                await part(api)
            except Exception as exc:  # noqa: BLE001 - the next part and the cleanup must still run
                step(part.__name__, False, f"{type(exc).__name__}: {exc}")
    finally:
        # Whatever happened above, delete what this run made.
        boxes = api._call("list", "GET", "/v1/instances", retry=True).get("data") or []
        left = [b["id"] for b in boxes if (b.get("metadata") or {}).get("run") == RUN
                and b.get("status") not in ("deleting", "deleted")]
        for sandbox_id in left:
            try:
                api.delete(sandbox_id)
            except Agent37Error as exc:
                step(f"delete {sandbox_id}", False, exc)
        step("nothing is left", not left, f"deleted {left}")
    print(f"{sum(results)} of {len(results)} passed")
    sys.exit(0 if all(results) else 1)


asyncio.run(main())
