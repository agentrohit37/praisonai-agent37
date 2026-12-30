import asyncio
import logging
import os
import threading
import time

import pytest
from conftest import KEY
from praisonaiagents.sandbox import ResourceLimits, SandboxConfig, SandboxStatus, SecurityPolicy

from praisonai_agent37 import Agent37Error, Agent37Sandbox, _api, sandbox

ONLINE = ResourceLimits(network_enabled=True)


def config(**kw):
    return SandboxConfig(sandbox_type="agent37", **kw)


def run(work, box=None):
    """Start a sandbox, run work(sandbox) and stop it."""
    async def main():
        sb = box or Agent37Sandbox()
        await sb.start()
        try:
            return await work(sb)
        finally:
            await sb.stop()
    return asyncio.run(main())


# Lifecycle


def test_start_creates_one_with_a_backstop_and_stop_deletes_it(cloud):
    async def main():
        sb = Agent37Sandbox(config(metadata={"agent37_metadata": {"purpose": "x"}}))
        await sb.start()
        await sb.start()
        assert cloud.alive == [sb.sandbox_id] and sb.get_status()["running"]
        await sb.stop()
        await sb.stop()
        assert sb.sandbox_id is None and not sb.get_status()["running"]
    asyncio.run(main())
    assert (cloud.count("create"), cloud.count("delete"), cloud.alive) == (1, 1, [])
    body = next(r["body"] for r in cloud.requests if r["what"] == "create")
    assert body["auto_sleep"] is True and body["idle_timeout_seconds"] == 900 and body["auto_delete_seconds"] == 86400
    assert body["metadata"] == {"created_by": "praisonai-agent37", "purpose": "x"}


def test_waits_until_the_sandbox_is_up(cloud):
    cloud.first_status = "provisioning"
    assert run(lambda sb: sb.execute("print(1)")).stdout == "1\n"
    assert cloud.count("get") >= 1


def test_many_first_calls_share_one_sandbox(cloud):
    async def main():
        sb = Agent37Sandbox()
        done = await asyncio.gather(*(sb.execute(f"print({n})") for n in range(6)))
        await sb.stop()
        return [d.stdout for d in done]
    assert asyncio.run(main()) == [f"{n}\n" for n in range(6)]
    assert cloud.count("create") == 1 and cloud.alive == []


def test_two_event_loops_share_one_sandbox(cloud):
    sb = Agent37Sandbox()
    threads = [threading.Thread(target=lambda: asyncio.run(sb.start())) for _ in range(4)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    asyncio.run(sb.stop())
    assert cloud.count("create") == 1 and cloud.alive == []


def test_a_failed_start_deletes_the_sandbox(cloud):
    cloud.fail("exec", 500, "internal", times=9)
    sb = Agent37Sandbox()
    with pytest.raises(Agent37Error):
        asyncio.run(sb.start())
    assert cloud.count("create") == 1 and cloud.alive == [] and sb.sandbox_id is None


def test_a_failed_start_and_a_failed_delete_name_the_id(cloud):
    cloud.fail("exec", 500, "internal", times=9)
    cloud.fail("delete", 500, "internal", times=3)
    sb = Agent37Sandbox()
    with pytest.raises(Agent37Error, match="box1"):
        asyncio.run(sb.start())
    asyncio.run(sb.stop())
    assert cloud.alive == []


def test_a_failed_delete_keeps_the_id_for_the_next_stop(cloud):
    async def main():
        sb = Agent37Sandbox()
        await sb.start()
        cloud.fail("delete", 503, "try_again", times=3)
        with pytest.raises(Agent37Error, match="box1"):
            await sb.stop()
        assert sb.sandbox_id == "box1"
        await sb.stop()
    asyncio.run(main())
    assert cloud.alive == []


def test_start_after_a_failed_delete_removes_the_old_sandbox_first(cloud):
    async def main():
        sb = Agent37Sandbox()
        await sb.start()
        old = sb.sandbox_id
        cloud.fail("delete", 500, "internal", times=3)
        with pytest.raises(Agent37Error, match=old):
            await sb.stop()
        await sb.start()
        assert cloud.alive == [sb.sandbox_id] and sb.sandbox_id != old
        await sb.stop()
    asyncio.run(main())
    assert cloud.alive == []


def test_cancel_while_creating_leaves_nothing(cloud):
    async def main():
        cloud.first_status = "provisioning"
        task = asyncio.create_task(Agent37Sandbox().start())
        while not cloud.alive:
            await asyncio.sleep(0.001)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    asyncio.run(main())
    assert cloud.count("create") == 1 and cloud.alive == []


def test_cancel_of_one_caller_keeps_the_sandbox_of_the_other(cloud):
    async def main():
        sb = Agent37Sandbox()
        first, second = asyncio.create_task(sb.start()), asyncio.create_task(sb.start())
        while not cloud.alive:
            await asyncio.sleep(0.001)
        first.cancel()
        await asyncio.gather(first, second, return_exceptions=True)
        assert cloud.alive == [sb.sandbox_id]
        await sb.stop()
    asyncio.run(main())
    assert cloud.alive == []


def test_a_lost_create_answer_makes_no_second_sandbox(cloud):
    cloud.fail("create", 0, after=True)
    assert run(lambda sb: sb.execute("print(1)")).exit_code == 0
    assert len(cloud.by_key) == 1 and cloud.alive == []


def test_a_create_that_never_answers_is_found_by_name_and_deleted(cloud):
    cloud.fail("create", 0, times=3, after=True)
    with pytest.raises(Agent37Error):
        asyncio.run(Agent37Sandbox().start())
    assert len(cloud.by_key) == 1 and cloud.alive == []


def test_a_create_that_cannot_be_cleaned_up_says_what_is_left(cloud):
    cloud.fail("create", 0, times=3, after=True)
    cloud.fail("list", 500, "internal", times=3)
    with pytest.raises(Agent37Error, match="may be left in your workspace: name praisonai-"):
        asyncio.run(Agent37Sandbox().start())


def test_a_late_command_does_not_bring_a_stopped_sandbox_back(cloud):
    async def main():
        sb = Agent37Sandbox()
        await sb.start()
        await sb.stop()
        return await sb.execute("print(1)")
    assert "stopped" in asyncio.run(main()).error
    assert cloud.count("create") == 1


def test_stop_while_starting_leaves_nothing(cloud):
    async def main():
        cloud.first_status = "provisioning"
        sb = Agent37Sandbox()
        task = asyncio.create_task(sb.start())
        while not cloud.alive:
            await asyncio.sleep(0.001)
        await sb.stop()
        await task
        assert not sb.get_status()["running"]
    asyncio.run(main())
    assert cloud.count("create") == 1 and cloud.alive == []


def test_stop_when_the_sandbox_is_already_gone(cloud):
    async def work(sb):
        cloud.boxes.clear()
        assert "does not exist" in (await sb.execute("print(1)")).error
        await sb.stop()
        assert sb.sandbox_id is None
    run(work)


def test_reset_gives_a_new_sandbox(cloud):
    async def work(sb):
        old = sb.sandbox_id
        await sb.reset()
        assert cloud.alive == [sb.sandbox_id] and sb.sandbox_id != old
    run(work)
    assert cloud.alive == []


@pytest.mark.parametrize("by_metadata", [True, False])
def test_your_own_sandbox_is_never_deleted(cloud, by_metadata):
    cloud.boxes["mine"] = {"id": "mine", "status": "sleeping", "network": "deny-all"}
    sb = (Agent37Sandbox(config(metadata={"agent37_sandbox_id": "mine"})) if by_metadata
          else Agent37Sandbox(sandbox_id="mine"))

    async def work(sb):
        with pytest.raises(RuntimeError):
            await sb.reset()
        return await sb.execute("print(1)")
    assert run(work, sb).stdout == "1\n"
    cloud.fail("exec", 500, times=9)
    with pytest.raises(Agent37Error):
        asyncio.run(sb.start())
    assert cloud.count("create") == cloud.count("delete") == 0 and cloud.alive == ["mine"]


# Network and settings


@pytest.mark.parametrize("kw, wanted", [
    ({}, "deny-all"),
    ({"resource_limits": ONLINE}, "allow-all"),
    ({"resource_limits": ONLINE, "security_policy": SecurityPolicy()}, "deny-all"),
    ({"resource_limits": ONLINE, "security_policy": SecurityPolicy(allow_network=True)}, "allow-all"),
    ({"security_policy": SecurityPolicy(allow_network=True)}, "deny-all"),
])
def test_the_create_request_carries_the_network(cloud, kw, wanted):
    async def work(sb):
        assert sb.get_status()["network"] is (wanted == "allow-all")
    run(work, Agent37Sandbox(config(**kw)))
    assert [r["body"]["network"] for r in cloud.requests if r["what"] == "create"] == [wanted]


def test_a_call_that_allows_no_network_does_not_run_in_an_online_sandbox(cloud):
    done = run(lambda sb: sb.execute("print('ran')", limits=ResourceLimits()),
               Agent37Sandbox(config(resource_limits=ONLINE)))
    assert done.status == SandboxStatus.FAILED and "network" in done.error and not cloud.commands("ran")


@pytest.mark.parametrize("change", [{"resource_limits": ResourceLimits()}, {"security_policy": SecurityPolicy()}])
def test_a_config_made_stricter_after_start_is_honoured(cloud, change):
    async def work(sb):
        for name, value in change.items():
            setattr(sb.config, name, value)
        return await sb.execute("print('ran')")
    done = run(work, Agent37Sandbox(config(resource_limits=ONLINE)))
    assert done.status == SandboxStatus.FAILED and not cloud.commands("ran")


def test_your_own_sandbox_with_network_is_refused_when_none_is_allowed(cloud):
    cloud.boxes["mine"] = {"id": "mine", "status": "running", "network": "allow-all"}
    with pytest.raises(Agent37Error, match="network"):
        asyncio.run(Agent37Sandbox(sandbox_id="mine").start())
    assert cloud.alive == ["mine"]


@pytest.mark.parametrize("kw, name", [
    ({"security_policy": SecurityPolicy(allow_file_write=False)}, "allow_file_write"),
    ({"security_policy": SecurityPolicy(allowed_commands=["ls"])}, "allowed_commands"),
    ({"security_policy": SecurityPolicy(blocked_imports=["socket"])}, "blocked_imports"),
    ({"mount_paths": ["/data"]}, "mount_paths"),
])
def test_a_restriction_it_cannot_keep_raises(kw, name):
    with pytest.raises(ValueError, match=name):
        Agent37Sandbox(config(**kw))


def test_settings_it_does_not_apply_are_logged(cloud, caplog):
    limits = ResourceLimits(memory_mb=64, timeout_seconds=5000)
    run(lambda sb: sb.execute("print(1)"), Agent37Sandbox(config(image="node:22", resource_limits=limits)))
    for text in ("image", "memory_mb", "after 870 s"):
        assert text in caplog.text
    assert "timeout -k 5 870" in cloud.commands("print(1)")[0]


# Commands


def test_python_bash_env_and_directory(cloud):
    async def work(sb):
        assert (await sb.execute("import os; print(os.environ['A'], os.environ['B'])", env={"B": "it's $B"})).stdout == "1 it's $B\n"
        assert (await sb.execute("echo a | tr a b", language="bash")).stdout == "b\n"
        assert (await sb.run_command(["printf", "%s", "a b; c"])).stdout == "a b; c"
        assert (await sb.run_command("printf %s 'x y'", shell=False)).stdout == "x y"
        await sb.run_command("mkdir -p sub")
        assert (await sb.run_command("pwd", working_dir="sub")).stdout.endswith("/sub\n")
        assert (await sb.execute("x", language="ruby")).status == SandboxStatus.FAILED
    run(work, Agent37Sandbox(config(env={"A": "1", "B": "2"})))


def test_exit_code(cloud):
    done = run(lambda sb: sb.execute("import sys; print('e', file=sys.stderr); sys.exit(3)"))
    assert (done.status, done.exit_code, done.stderr) == (SandboxStatus.FAILED, 3, "e\n")


def test_a_slow_command_is_stopped(cloud):
    async def work(sb):
        quick = await sb.run_command("exit 124", limits=ResourceLimits(timeout_seconds=30))
        assert (quick.status, quick.exit_code) == (SandboxStatus.FAILED, 124)
        return await sb.run_command("echo early; sleep 20; touch late", limits=ResourceLimits(timeout_seconds=1))
    done = run(work)
    assert (done.status, done.exit_code, done.stdout) == (SandboxStatus.TIMEOUT, 124, "early\n")
    assert "after 1 s" in done.error and not (cloud.root / "late").exists()


def test_no_answer_to_a_command(cloud, monkeypatch):
    monkeypatch.setattr(sandbox, "ANSWER_MARGIN_S", -5.5)
    done = run(lambda sb: sb.run_command("sleep 0.9; touch ran", limits=ResourceLimits(timeout_seconds=1)))
    assert done.status == SandboxStatus.TIMEOUT and "may still run" in done.error
    assert len(cloud.commands("touch ran")) == 1


@pytest.mark.parametrize("status, code", [(0, ""), (429, "rate_limited"), (500, "internal"), (502, "upstream_unreachable"),
                                          (504, "try_again")])
def test_a_command_is_sent_once(cloud, status, code):
    async def work(sb):
        cloud.fail("exec", status, code, after=True, match="echo x")
        return await sb.run_command("echo x >> once")
    done = run(work)
    assert done.status == SandboxStatus.FAILED and done.exit_code is None
    assert ("may have run" in done.error) is (status != 429)
    assert len(cloud.commands("echo x")) == 1 and (cloud.root / "once").read_text() == "x\n"


def test_output_is_cut_with_a_mark(cloud):
    async def work(sb):
        done = await sb.execute("print('é' * 600)")
        assert done.metadata["truncated"] and done.stdout.endswith("[output cut at 1001 bytes]")
        assert "\ufffd" not in done.stdout
        assert not (await sb.execute("print(1)")).metadata["truncated"]
    policy = SecurityPolicy(max_output_size=1001)
    run(work, Agent37Sandbox(config(security_policy=policy)))
    assert run(lambda sb: sb.execute("print('a' * 600_000)")).metadata["truncated"]


@pytest.mark.parametrize("language, code", [("python", "import sys\nprint(len(sys.argv))"), ("bash", "echo 1; exit 0")])
def test_long_code_runs_and_leaves_no_file(cloud, language, code):
    done = run(lambda sb: sb.execute(code + "\n#" + "x" * 200_000, language=language))
    assert (done.stdout, done.exit_code) == ("1\n", 0)
    script = cloud.commands("rm -f /tmp/praisonai-")[-1].split()[-1]
    from pathlib import Path
    assert not Path(script).exists()


def test_long_code_imports_from_the_working_directory(cloud):
    (cloud.root / "helper.py").write_text("x = 5")
    assert run(lambda sb: sb.execute("import helper; print(helper.x)\n#" + "x" * 100_000)).stdout == "5\n"


# Files


@pytest.mark.parametrize("content", ["", "héllo\n", b"\xff\x00\xfe", "x" * 200_000, bytes(range(256)) * 2000])
def test_files_come_back_as_written(cloud, content):
    async def work(sb):
        assert await sb.write_file("a dir/it's.txt", content) is True
        assert await sb.read_file("a dir/it's.txt") == content
        assert len(await sb.list_files("a dir")) == 1
    run(work)


def test_missing_paths(cloud):
    async def work(sb):
        assert await sb.read_file("none") is None
        assert await sb.list_files("none") == []
    run(work)


def test_write_keeps_mode_and_link(cloud):
    (cloud.root / "real.sh").write_text("old")
    (cloud.root / "real.sh").chmod(0o755)
    (cloud.root / "link.sh").symlink_to("real.sh")
    run(lambda sb: sb.write_file("link.sh", "echo new"))
    assert (cloud.root / "link.sh").is_symlink() and (cloud.root / "real.sh").read_text() == "echo new"
    assert (cloud.root / "real.sh").stat().st_mode & 0o777 == 0o755


@pytest.mark.parametrize("step", [0, 1, 2, 3])
@pytest.mark.parametrize("status", [0, 500])
def test_a_write_that_fails_at_any_step_keeps_the_old_file(cloud, step, status):
    (cloud.root / "f").write_text("old")

    async def work(sb):
        before = cloud.count("exec")
        real = cloud.fault

        def fault(what, body):
            if what == "exec" and cloud.count("exec") == before + step + 1:
                return {"status": status, "code": "internal", "after": False, "headers": {}, "raw": None}
            return real(what, body)
        cloud.fault = fault
        with pytest.raises(Agent37Error, match="could not write"):
            await sb.write_file("f", "n" * 180_000)
        assert cloud.count("exec") == before + step + 2  # the failed step was sent once, then the cleanup
        cloud.fault = real
    run(work)
    assert [(p.name, p.read_text()) for p in cloud.root.iterdir()] == [("f", "old")]


def test_a_lost_part_keeps_the_old_file(cloud):
    (cloud.root / "f").write_text("old")

    async def work(sb):
        cloud.fail("exec", 200, raw=b'{"exit_code": 0, "stdout": "", "stderr": "", "truncated": false}', match="base64 -d")
        with pytest.raises(Agent37Error, match="could not write"):
            await sb.write_file("f", "n" * 180_000)
    run(work)
    assert [(p.name, p.read_text()) for p in cloud.root.iterdir()] == [("f", "old")]


def test_a_lost_answer_to_the_last_step_leaves_the_whole_new_file(cloud):
    (cloud.root / "f").write_text("old")

    async def work(sb):
        cloud.fail("exec", 0, after=True, match="mv -fT")
        with pytest.raises(Agent37Error, match="could not write"):
            await sb.write_file("f", "n" * 180_000)
    run(work)
    assert [(p.name, p.read_text()) for p in cloud.root.iterdir()] == [("f", "n" * 180_000)]


def test_a_full_disk_keeps_the_old_file(cloud):
    (cloud.root / "f").write_text("old")

    async def work(sb):
        real = cloud.work

        def full(what, box_id, body, headers):
            if what == "exec" and "base64 -d" in body.get("command", ""):
                body = {"command": "ulimit -f 20; " + body["command"]}  # a file cannot grow past 10 KB
            return real(what, box_id, body, headers)
        cloud.work = full
        with pytest.raises(Agent37Error, match="could not write"):
            await sb.write_file("f", "n" * 50_000)
    run(work)
    assert [(p.name, p.read_text()) for p in cloud.root.iterdir()] == [("f", "old")]


def test_two_writers_never_mix(cloud):
    async def work(sb):
        texts = [c * 150_000 for c in "ab"]
        await asyncio.gather(*(sb.write_file("f", t) for t in texts))
        assert await sb.read_file("f") in texts
    run(work)
    assert [p.name for p in cloud.root.iterdir()] == ["f"]


def test_a_read_is_tried_again(cloud):
    async def work(sb):
        await sb.write_file("f", "x")
        cloud.fail("exec", 503, "try_again", times=2)
        assert await sb.read_file("f") == "x"
        cloud.fail("exec", 500, "internal", times=3)
        with pytest.raises(Agent37Error):
            await sb.read_file("f")
    run(work)


# Errors


@pytest.mark.parametrize("status, code, hint, calls", [
    (401, "invalid_api_key", "AGENT37_API_KEY", 1),
    (402, "insufficient_balance", "add funds", 1),
    (404, "not_found", "does not exist", 1),
    (409, "instance_limit_reached", "memory limit", 1),
    (429, "rate_limited", "429", 3),
    (500, "internal", "500", 3),
    (503, "no_capacity", "no room", 3),
])
def test_create_errors(cloud, status, code, hint, calls):
    cloud.fail("create", status, code, times=9)
    with pytest.raises(Agent37Error, match=hint) as info:
        asyncio.run(Agent37Sandbox().start())
    assert (info.value.status, info.value.code, cloud.count("create")) == (status, code, calls)
    assert len({r["headers"]["Idempotency-Key"] for r in cloud.requests if r["what"] == "create"}) == 1


def test_retry_after_is_honoured(cloud):
    cloud.fail("create", 429, "rate_limited", headers={"Retry-After": "1"})
    run(lambda sb: sb.execute("print(1)"))
    first, second = [r["at"] for r in cloud.requests if r["what"] == "create"]
    assert second - first >= 1


def test_no_server(cloud, monkeypatch):
    monkeypatch.setattr(_api, "API_URL", "http://127.0.0.1:1")
    with pytest.raises(Agent37Error, match="could not connect"):
        asyncio.run(Agent37Sandbox().start())


@pytest.mark.parametrize("raw", [b"<html>", b"[]", b"{}"])
def test_an_answer_that_is_not_the_documented_one(cloud, raw):
    async def work(sb):
        cloud.fail("exec", 200, raw=raw)
        return await sb.execute("print(1)")
    done = run(work)
    assert done.status == SandboxStatus.FAILED and done.exit_code is None and "may have run" in done.error


def test_key_is_needed(monkeypatch):
    monkeypatch.delenv("AGENT37_API_KEY", raising=False)
    sb = Agent37Sandbox()
    assert not sb.is_available
    with pytest.raises(RuntimeError, match="AGENT37_API_KEY"):
        asyncio.run(sb.start())


def test_two_accounts_keep_their_own_key(cloud):
    other = Agent37Sandbox(api_key="sk_live_other")
    with pytest.raises(Agent37Error, match="invalid_api_key"):
        asyncio.run(other.start())
    run(lambda sb: sb.execute("print(1)"))


@pytest.mark.parametrize("status", [0, 400, 401, 500])
def test_no_secret_in_errors_or_logs(cloud, caplog, status):
    caplog.set_level(logging.DEBUG)
    seen = []

    async def work(sb):
        cloud.fail("exec", status, "SECRET-code", times=9, match="SECRET")
        seen.append((await sb.execute("print('SECRET-cmd')", env={"T": "SECRET-env"})).error)
        cloud.fail("exec", status, "bad", times=1, match="base64 -d")
        for content in ("SECRET-file", "SECRET-\ud800"):
            with pytest.raises((Agent37Error, ValueError)) as info:
                await sb.write_file("f", content)
            seen.append(repr(info.value) + repr(info.value.__cause__))
        seen.append((await sb.execute("print(1)", env={"BAD SECRET": "x"})).error)
    run(work)
    text = "\n".join(seen) + caplog.text
    assert all(seen) and "SECRET" not in text and KEY not in text


# Findings of the second review


def test_a_full_disk_behind_a_link_keeps_the_old_file(cloud, tmp_path):
    other = tmp_path / "other"  # stands in for another disk
    other.mkdir()
    (other / "f").write_text("old")
    (cloud.root / "link").symlink_to(other / "f")

    async def work(sb):
        await sb.write_file("link", "new")
        assert (other / "f").read_text() == "new"
        cloud.fail("exec", 500, "internal", match="mv -fT")
        with pytest.raises(Agent37Error, match="could not write"):
            await sb.write_file("link", "newer")
    run(work)
    # The parts were beside the real file, so the last step is a rename on one disk.
    parts = [c for c in cloud.commands("base64 -d")]
    assert parts and all('part="${to%/*}/' in c for c in parts)
    assert [(p.name, p.read_text()) for p in other.iterdir()] == [("f", "new")]


def test_the_part_file_lies_beside_the_real_file(cloud, tmp_path):
    other = tmp_path / "other"
    other.mkdir()
    (other / "f").write_text("old")
    (cloud.root / "link").symlink_to(other / "f")
    seen = []

    async def work(sb):
        real = cloud.work

        def look(what, box_id, body, headers):
            if "mv -fT" in body.get("command", ""):
                seen.append([p.name.startswith(".praisonai-") for p in sorted(other.iterdir())])
            return real(what, box_id, body, headers)
        cloud.work = look
        await sb.write_file("link", "new")
    run(work)
    assert seen == [[True, False]] and [p.name for p in cloud.root.iterdir()] == ["link"]


def test_a_long_argument_of_another_program_is_refused(cloud):
    async def work(sb):
        long = await sb.run_command(["echo", "-c", "x" * 100_000])
        assert long.status == SandboxStatus.FAILED and long.exit_code is None and "longer than" in long.error
        assert (await sb.run_command(["echo", "-c", "abc"])).stdout == "-c abc\n"
    run(work)
    assert cloud.commands("base64 -d") == []


@pytest.mark.parametrize("kind", ["command", "write", "read", "list"])
def test_a_quiet_sandbox_is_woken_before_the_clock_starts(cloud, monkeypatch, kind):
    async def work(sb):
        await sb.write_file("f", "x")
        monkeypatch.setattr(sandbox, "QUIET_S", -1)
        before, real = cloud.count("exec"), cloud.work

        def slow(what, box_id, body, headers):
            if body.get("command") == "true":
                time.sleep(1.5)
            return real(what, box_id, body, headers)
        cloud.work = slow
        if kind == "command":
            done = await sb.run_command("exit 124", limits=ResourceLimits(timeout_seconds=1))
            assert (done.status, done.exit_code) == (SandboxStatus.FAILED, 124) and done.duration_seconds < 1
        else:
            await {"write": lambda: sb.write_file("f", "y"), "read": lambda: sb.read_file("f"),
                   "list": lambda: sb.list_files(".")}[kind]()
        sent = [r["body"]["command"] for r in cloud.requests if r["what"] == "exec"][before:]
        assert sent[0] == "true" and sent.count("true") == 1
    run(work)


def test_a_busy_sandbox_gets_no_extra_call(cloud):
    run(lambda sb: sb.execute("print(1)"))
    assert "true" not in cloud.commands()


@pytest.mark.parametrize("status", [409, 503])
def test_a_refused_command_is_sent_again(cloud, status):
    async def work(sb):
        cloud.fail("exec", status, "try_again", times=4, match="echo x")
        done = await sb.run_command("echo x")
        assert done.stdout == "x\n" and len(cloud.commands("echo x")) == 5
        cloud.fail("exec", status, "try_again", match="base64 -d")
        assert await sb.write_file("f", "y") and await sb.read_file("f") == "y"
        cloud.fail("exec", status, "try_again", times=9, match="echo z")
        done = await sb.run_command("echo z")
        assert done.status == SandboxStatus.FAILED and "may have run" not in done.error
        assert len(cloud.commands("echo z")) == _api.REFUSED_ATTEMPTS
    run(work)


def test_a_failed_wake_does_not_say_the_command_ran(cloud):
    async def work(sb):
        cloud.fail("exec", 503, "wake_failed", match="echo x")
        return await sb.run_command("echo x")
    done = run(work)
    assert "wake_failed" in done.error and "may have run" not in done.error


def test_a_long_retry_after_is_not_cut_short(cloud):
    cloud.fail("create", 429, "rate_limited", headers={"Retry-After": "120"})
    with pytest.raises(Agent37Error, match="wait 120 s"):
        asyncio.run(Agent37Sandbox().start())
    assert cloud.count("create") == 1


@pytest.mark.parametrize("name, on", [("NO_PROXY", True), ("HTTPS_PROXY", False)])
def test_keepalive_is_on_without_a_proxy(monkeypatch, name, on):
    for old in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"):
        monkeypatch.delenv(old, raising=False)
        monkeypatch.delenv(old.lower(), raising=False)
    monkeypatch.setenv(name, "http://localhost:1")
    assert (_api._transport() is not None) is on


@pytest.mark.skipif(not hasattr(os, "geteuid") or os.geteuid() == 0, reason="root reads everything")
def test_what_cannot_be_read_raises(cloud):
    (cloud.root / "d").mkdir()
    (cloud.root / "d" / "f").write_text("x")
    (cloud.root / "d").chmod(0)
    (cloud.root / "empty").touch(mode=0)

    async def work(sb):
        with pytest.raises(Agent37Error, match="could not list"):
            await sb.list_files("d")
        with pytest.raises(Agent37Error, match="could not read"):
            await sb.read_file("empty")
    try:
        run(work)
    finally:
        (cloud.root / "d").chmod(0o755)


def test_an_empty_file_is_read(cloud):
    (cloud.root / "empty").touch()
    assert run(lambda sb: sb.read_file("empty")) == ""


@pytest.mark.parametrize("command, shell", [([], True), ("", False), (["", "x"], True)])
def test_an_empty_command_does_not_print_the_environment(cloud, command, shell):
    done = run(lambda sb: sb.run_command(command, shell=shell))
    assert (done.status, done.stdout, done.error) == (SandboxStatus.FAILED, "", "the command is empty")


@pytest.mark.parametrize("command", [["A=1"], ["-u", "PATH"], ["--help"]])
def test_the_first_word_is_a_program(cloud, command):
    done = run(lambda sb: sb.run_command(command))
    assert done.status == SandboxStatus.FAILED and done.stdout == "" and "name of a program" in done.error


def test_status_shows_the_network_the_sandbox_has(cloud):
    async def work(first):
        own = Agent37Sandbox(config(resource_limits=ONLINE), sandbox_id=first.sandbox_id)
        await own.start()
        assert own.get_status()["network"] is False
        await own.stop()
    run(work)


@pytest.mark.parametrize("status, headers", [(429, {"Retry-After": "120"}), (402, {}), (429, {})])
def test_a_lost_create_answer_then_another_error_leaves_nothing(cloud, status, headers):
    cloud.fail("create", 0, after=True)
    cloud.fail("create", status, "rate_limited", times=9, headers=headers)
    with pytest.raises(Agent37Error):
        asyncio.run(Agent37Sandbox().start())
    assert cloud.count("list") == 1 and cloud.alive == []


def test_a_name_that_ends_in_a_newline(cloud):
    (cloud.root / "a").write_text("old")

    async def work(sb):
        await sb.write_file("a\n", "new")
        await sb.write_file("d\n/b", "deep")
        assert (await sb.read_file("a\n"), await sb.read_file("a"), await sb.read_file("d\n/b")) == ("new", "old", "deep")
    run(work)


def test_the_wait_for_a_refused_command_is_not_command_time(cloud, monkeypatch):
    async def work(sb):
        monkeypatch.setattr(_api, "RETRY_WAIT_S", 0.6)
        cloud.fail("exec", 409, "try_again", times=2, match="exit 124")
        return await sb.run_command("exit 124", limits=ResourceLimits(timeout_seconds=1))
    done = run(work)
    assert (done.status, done.exit_code) == (SandboxStatus.FAILED, 124) and done.duration_seconds < 1


def test_a_refused_command_is_tried_for_a_minute(cloud, monkeypatch):
    waits = []

    async def work(sb):
        monkeypatch.setattr(_api, "RETRY_WAIT_S", 1.0)
        monkeypatch.setattr(_api.time, "sleep", waits.append)
        cloud.fail("exec", 503, "try_again", times=99, match="echo x")
        return await sb.run_command("echo x")
    assert run(work).status == SandboxStatus.FAILED and sum(waits) >= 60


def test_a_wake_that_never_answers_has_one_limit(cloud, monkeypatch):
    async def work(sb):
        monkeypatch.setattr(sandbox, "QUIET_S", -1)
        monkeypatch.setattr(_api, "WAKE_WAIT_S", 1.5)
        real = cloud.work

        def never(what, box_id, body, headers):
            if body.get("command") == "true":
                time.sleep(4)
            return real(what, box_id, body, headers)
        cloud.work = never
        began = time.monotonic()
        done = await sb.run_command("echo x")
        assert done.status == SandboxStatus.FAILED and time.monotonic() - began < 3
    run(work)
    assert cloud.commands("echo x") == []


@pytest.mark.skipif(not hasattr(os, "geteuid") or os.geteuid() == 0, reason="root reads everything")
def test_a_folder_without_access_is_not_an_empty_one(cloud):
    (cloud.root / "h" / "sub").mkdir(parents=True)
    (cloud.root / "h" / "sub" / "f").write_text("x")
    (cloud.root / "h").chmod(0)

    async def work(sb):
        with pytest.raises(Agent37Error, match="could not list"):
            await sb.list_files("h/sub")
        with pytest.raises(Agent37Error, match="could not read"):
            await sb.read_file("h/sub/f")
    try:
        run(work)
    finally:
        (cloud.root / "h").chmod(0o755)


def test_refusals_do_not_use_up_the_tries_for_other_errors(cloud):
    async def work(sb):
        await sb.write_file("f", "x")
        cloud.fail("exec", 503, "try_again", times=3)
        cloud.fail("exec", 502, "upstream_unreachable", times=2)
        return await sb.read_file("f")
    assert run(work) == "x"


def test_a_relative_working_dir_is_refused():
    with pytest.raises(ValueError, match="absolute path"):
        Agent37Sandbox(config(working_dir="work"))
