import asyncio
from pathlib import PurePosixPath as Path
from unittest.mock import AsyncMock, Mock

import pytest

from app.domain.models import CodingExecutionContext
from app.worker import permissions as access
from app.worker.agents import cli_process
from app.worker.agents.agy import AgyAgent
from app.worker.agents.amp import AmpCodingAgent
from app.worker.agents.codex import CodexAgent
from app.worker.agents.process_identity import current_process, process_key


def test_path_precedence_and_boundaries():
    root = Path("/work")
    rules = (
        access.PathRule("workspace", Path("."), "write"),
        access.PathRule("workspace", Path("lib"), "deny"),
        access.PathRule("absolute", root / "lib", "write"),
        access.PathRule("workspace", Path("lib/x"), "read"),
    )
    for order in (rules, rules[::-1]):
        policy = access.RestrictedFileSystem(order)
        for name, expected in [("lib", "deny"), ("lib/x/file", "read"), ("library", "write")]:
            assert access.resolve_file_access(policy, root / name, workspace=root) == expected
        assert access.resolve_file_access(policy, Path("/other"), workspace=root) == "deny"
    assert access.resolve_file_access(access.RestrictedFileSystem(), root, workspace=root) == "deny"
    assert access.resolve_file_access(access.FULL_ACCESS.file_system, root, workspace=root) == "write"


def test_symlink_requires_both_path_and_target_permissions(tmp_path):
    # An alias must neither bypass a target restriction nor discard its own restriction.
    real = tmp_path / "work"
    real.mkdir()
    workspace = tmp_path / "workspace-alias"
    workspace.symlink_to(real)
    outside = tmp_path.resolve() / "outside"
    outside.mkdir()
    (real / "via").symlink_to("second")
    (real / "second").symlink_to(outside)
    path = workspace / "via/new/file"
    for link, target, expected in [
        ("write", "write", "write"),
        ("read", "write", "read"),
        ("write", "read", "read"),
        ("deny", "write", "deny"),
        ("write", "deny", "deny"),
    ]:
        policy = access.RestrictedFileSystem(
            (access.PathRule("workspace", Path("via"), link), access.PathRule("absolute", outside, target))
        )
        assert access.resolve_file_access(policy, path, workspace=workspace) == expected

    policy = access.RestrictedFileSystem((access.PathRule("workspace", Path("."), "write"),))
    assert access.resolve_file_access(policy, path, workspace=workspace) == "deny"
    assert access.resolve_file_access(policy, workspace / "new", workspace=workspace) == "write"
    (real / "broken").symlink_to("absent")
    (real / "loop").symlink_to("loop")
    for bad in ("broken/file", "loop/file"):
        assert access.resolve_file_access(policy, workspace / bad, workspace=workspace) == "deny"


def test_tcp_deny_overrides_allow_and_ports_are_exact():
    rules = (
        access.TcpRule("*.example.com", 443, "deny"),
        access.TcpRule("api.example.com", 443, "allow"),
        access.TcpRule("*.example.com", 80, "allow"),
        access.TcpRule("::1", 443, "allow"),
    )
    for order in (rules, rules[::-1]):
        policy = access.RestrictedNetwork(order)
        assert not access.allows_tcp(policy, "api.example.com", 443)
        assert access.allows_tcp(policy, "Deep.API.Example.Com.", 80)
        assert not access.allows_tcp(policy, "api.example.com", 22)
        assert not access.allows_tcp(policy, "example.com", 80)
        assert not access.allows_tcp(policy, "badexample.com", 80)
        assert access.allows_tcp(policy, "0:0:0:0:0:0:0:1", 443)
    assert not access.allows_tcp(access.RestrictedNetwork(), "localhost", 443)
    assert access.allows_tcp(access.FULL_ACCESS.network, "localhost", 443)


@pytest.mark.parametrize("path", ["relative", "/a/../b", "//host/a", "/a\0b"])
def test_full_access_validates_paths(path):
    with pytest.raises(access.PermissionPolicyError):
        access.resolve_file_access(access.FULL_ACCESS.file_system, Path(path), workspace=Path("/"))


@pytest.mark.parametrize(
    "host,port",
    [
        ("host..", 1),
        ("a:80", 80),
        ("[::1]", 1),
        ("::1%lo", 1),
        ("*.example.org", 1),
        ("K.example", 1),
        ("host", True),
        ("host", 0),
        ("host", 65536),
    ],
)
def test_full_access_validates_tcp(host, port):
    with pytest.raises(access.PermissionPolicyError):
        access.allows_tcp(access.FULL_ACCESS.network, host, port)


@pytest.mark.parametrize(
    "construct,args",
    [
        (access.PathRule, ("workspace", Path("/"), "deny")),
        (access.PathRule, ("absolute", Path("."), "deny")),
        (access.PathRule, ("cwd", Path("."), "read")),
        (access.PathRule, ("absolute", Path("/"), "rw")),
        (access.RestrictedNetwork, ([],)),
        (access.RestrictedFileSystem, ((None,),)),
        (access.TcpRule, ("Host.", 1, "allow")),
        (access.TcpRule, ("*.127.0.0.1", 80, "allow")),
        (access.TcpRule, ("example.com", 1, "read")),
    ],
)
def test_invalid_rules_are_rejected(construct, args):
    with pytest.raises(access.PermissionPolicyError):
        construct(*args)


@pytest.mark.parametrize("agent", [CodexAgent, AmpCodingAgent, AgyAgent])
@pytest.mark.parametrize(
    "permissions",
    [
        access.PermissionProfile(file_system=access.RestrictedFileSystem()),
        access.PermissionProfile(network=access.RestrictedNetwork()),
        access.PermissionProfile(access.RestrictedFileSystem(), access.RestrictedNetwork()),
    ],
)
def test_trusted_host_cannot_run_restricted_profile(agent, permissions):
    # A trusted host still has no backend that can enforce the requested restrictions.
    with pytest.raises(access.UnsupportedPermissionProfile):
        agent(trusted_host=True, permissions=permissions)


@pytest.mark.parametrize("agent,prefix", [(CodexAgent, ""), (AmpCodingAgent, "T-"), (AgyAgent, "agy-")])
async def test_each_cli_launch_receives_its_own_permissions(agent, prefix, tmp_path, monkeypatch):
    async def unavailable(*args, **kwargs):
        await asyncio.sleep(0)  # Keep all four calls in flight without starting a real CLI.
        raise OSError

    prepare = Mock(wraps=cli_process.prepare_cli_command)
    spawn = AsyncMock(side_effect=unavailable)
    monkeypatch.setattr(cli_process, "prepare_cli_command", prepare)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    profiles = {}

    async def invoke(mode):
        cwd = tmp_path / mode
        cwd.mkdir()
        profiles[cwd] = access.PermissionProfile()
        driver = agent(trusted_host=True, permissions=profiles[cwd])
        if mode == "resume":
            session = prefix + "12345678-1234-4123-8123-123456789012"
            await driver.resume(session, "continue", cwd=cwd, model="test")
        else:
            context = CodingExecutionContext(read_only=mode == "read_only")
            await driver.start([] if mode == "no_tools" else "task", cwd, context=context)

    await asyncio.gather(*(invoke(mode) for mode in ("write", "read_only", "no_tools", "resume")))
    assert prepare.call_count == spawn.await_count == 4
    for request, process in zip(prepare.call_args_list, spawn.await_args_list, strict=True):
        cwd = process.kwargs["cwd"]
        assert request.kwargs["cwd"] == cwd
        # Equality alone would also accept the launcher's FULL_ACCESS default.
        assert request.kwargs["permissions"] is profiles.pop(cwd)
        assert process.args == tuple(request.args[0])


async def test_restricted_launch_preserves_prior_process_evidence(tmp_path, monkeypatch):
    spawn = AsyncMock()
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    evidence = process_key(tmp_path, "run")
    evidence.set("previous")
    token = current_process.set(evidence)
    try:
        with pytest.raises(access.UnsupportedPermissionProfile):
            await cli_process.run_cli_process(
                ["codex"], cwd=tmp_path, env={},
                permissions=access.PermissionProfile(file_system=access.RestrictedFileSystem()),
            )
    finally:
        current_process.reset(token)
    spawn.assert_not_awaited()
    assert evidence.get() == "previous"
