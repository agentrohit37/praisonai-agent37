"""The backend through the real praisonaiagents package."""

import asyncio
import subprocess
import sys

import pytest
from praisonaiagents import Agent
from praisonaiagents.agent.tools_placement import close_tools_sandbox, ensure_tools_placed
from praisonaiagents.managed._compute_bridge import available_providers, resolve_compute
from praisonaiagents.managed._sandbox_adapter import wrap_sandbox_instance
from praisonaiagents.sandbox import SandboxConfig, SandboxManager, SandboxProtocol

from praisonai_agent37 import Agent37Sandbox, _api


def test_protocol_and_names(cloud):
    assert isinstance(Agent37Sandbox(), SandboxProtocol)
    assert Agent37Sandbox().sandbox_type == "agent37" and "agent37" in available_providers()


def test_sandbox_manager(cloud):
    async def main():
        async with SandboxManager(SandboxConfig(sandbox_type="agent37")) as box:
            assert isinstance(box, Agent37Sandbox)
            return await box.execute("print(6 * 7)")
    assert asyncio.run(main()).stdout == "42\n"
    assert cloud.count("create") == 1 and cloud.alive == []


def test_sandbox_manager_deletes_after_an_error(cloud):
    async def main():
        async with SandboxManager(SandboxConfig(sandbox_type="agent37")):
            raise KeyError("x")
    with pytest.raises(KeyError):
        asyncio.run(main())
    assert cloud.count("create") == 1 and cloud.alive == []


@pytest.mark.parametrize("by_name", [True, False])
def test_compute_adapter(cloud, by_name):
    async def main():
        adapter = resolve_compute("agent37") if by_name else wrap_sandbox_instance(Agent37Sandbox())
        assert adapter.provider_name == "agent37" and adapter.is_available
        info = await adapter.provision(None)
        good = await adapter.execute(info.instance_id, "echo piped | tr a-z A-Z")
        bad = await adapter.execute(info.instance_id, "exit 7")
        await adapter.shutdown(info.instance_id)
        return good, bad["exit_code"]
    assert asyncio.run(main()) == ({"stdout": "PIPED\n", "stderr": "", "exit_code": 0}, 7)
    assert cloud.count("create") == 1 and cloud.alive == []


def test_agent_tools_run_on(cloud):
    agent = Agent(instructions="x", tools_run_on="agent37")
    ensure_tools_placed(agent)
    tools = {tool.__name__: tool for tool in agent.tools}
    try:
        assert "hi" in tools["execute_command"]("echo hi > f; cat f")
        tools["write_file"]("g.txt", "from the agent")
        assert "from the agent" in tools["read_file"]("g.txt")
        assert "g.txt" in tools["list_files"](".")
        assert [r["body"]["network"] for r in cloud.requests if r["what"] == "create"] == ["deny-all"]
    finally:
        close_tools_sandbox(agent)
    assert cloud.count("create") == 1 and cloud.alive == []


def test_a_program_that_never_closes_its_agent_leaves_nothing(cloud):
    code = f"""
from praisonai_agent37 import _api
_api.API_URL, _api.EXEC_URL = {_api.API_URL!r}, {_api.EXEC_URL!r}
from praisonaiagents import Agent
from praisonaiagents.agent.tools_placement import ensure_tools_placed
agent = Agent(instructions="x", tools_run_on="agent37")
ensure_tools_placed(agent)
print({{t.__name__: t for t in agent.tools}}["execute_command"]("echo hi"))
"""
    done = subprocess.run([sys.executable, "-c", code], check=False, capture_output=True, text=True, timeout=60)
    assert "hi" in done.stdout, done.stderr
    assert cloud.count("create") == 1 and cloud.alive == []
