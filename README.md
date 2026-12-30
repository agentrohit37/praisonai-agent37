# praisonai-agent37

This package lets [PraisonAI](https://github.com/MervinPraison/PraisonAI) agents run code in an [Agent37](https://www.agent37.com) sandbox. Agent37 maintains it.

## Install

```bash
pip install praisonai-agent37
export AGENT37_API_KEY=sk_live_...
```

Create the key in the [Agent37 dashboard](https://www.agent37.com/dashboard/cloud/api-keys). The workspace needs a balance, or the create fails with `insufficient_balance`.

## Use

Run the tools of an agent in the sandbox:

```python
from praisonaiagents import Agent

agent = Agent(instructions="You write and run Python.", tools_run_on="agent37")
agent.start("Compute the first 20 primes with a script.")
```

Or run code yourself:

```python
import asyncio
from praisonaiagents.sandbox import SandboxConfig, SandboxManager

async def main():
    async with SandboxManager(SandboxConfig(sandbox_type="agent37")) as sandbox:
        result = await sandbox.execute("print(6 * 7)")
        print(result.stdout, result.exit_code)

asyncio.run(main())
```

## What Agent37 receives

The code, the files, `SandboxConfig.env` and the `env` of a call are sent to the Agent37 sandbox. Pass only the secrets that the code needs.

## Lifetime

- `start()`, or the first call, creates one sandbox. `stop()` deletes it, with its files.
- If a delete fails, `stop()` raises an error with the sandbox id. Call `stop()` again to retry. `SandboxManager` logs this error instead of raising it.
- If your program crashes, the sandbox sleeps after 15 idle minutes. Agent37 deletes it after one more day.
- To use a sandbox you made yourself, pass its id: `Agent37Sandbox(sandbox_id="ab12cd34ef")` or `SandboxConfig(sandbox_type="agent37", metadata={"agent37_sandbox_id": "ab12cd34ef"})`. The package never deletes that sandbox. If it has internet access, also pass `ResourceLimits(network_enabled=True)`, or `start()` raises an error.
- `SandboxConfig(metadata={"agent37_metadata": {"team": "docs"}})` puts your own labels on a new sandbox.

## Network

Set `network_enabled` when the code needs the internet. It is off by default:

```python
from praisonaiagents.sandbox import ResourceLimits, SandboxConfig

SandboxConfig(sandbox_type="agent37", resource_limits=ResourceLimits(network_enabled=True))
```

If you also pass a `SecurityPolicy`, it needs `allow_network=True`. The network is set when the sandbox is created. A later call that allows no network fails in a sandbox that has it.

## Limits

- Languages: Python and bash.
- `timeout_seconds` can be 870 at most. A higher value, or 0, becomes 870 with a warning. A stopped command returns the status `TIMEOUT`.
- After a quiet minute, a call first wakes the sandbox. The wake can take up to 200 seconds and does not count as command time.
- A command runs at most once. If the answer is lost, the result says that the command may have run. Only a command that Agent37 refused to start is sent again.
- Agent37 returns at most 512 KB each of stdout and stderr. `max_output_size` can cut more. In both cases the text has a mark and `metadata["truncated"]` is `True`.
- The arguments and env values of one command can be 90 KB together. Longer Python or bash code goes through a temporary file.
- A program in the background holds the call open until it ends, unless you redirect its output: `server > server.log 2>&1 &`.
- Behind an HTTP proxy, a command that prints nothing for a minute or more can lose its answer, because the package cannot keep that connection alive.
- `write_file()` raises an error if it fails, and the old file stays as it was. One exception: if only the answer to the last step is lost, the new file is complete and in place.
- `execute_file()` runs a file that is already in the sandbox.
- These settings raise an error, because the package cannot enforce them: `allow_file_write=False`, `allowed_paths`, `allowed_commands`, `allowed_imports`, your own `blocked_*` entries, and `mount_paths`.
- These settings only log a warning: `memory_mb`, `cpu_percent`, `max_processes`, `max_open_files`, `disk_write_mb`, `image`, `persist_files`, `auto_cleanup=False`, and, in a policy you pass, `allow_subprocess=False` and the default `blocked_*` lists.

## Develop

```bash
pip install -e ".[dev]"
pytest
AGENT37_API_KEY=sk_live_... python tests/live_check.py  # makes two real sandboxes and deletes them
```

License: MIT
