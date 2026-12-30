# Worker 编码 CLI 的统一权限入口

## 目标和边界

本阶段只接通权限传递和平台兼容层的接口。Codex、Amp 和 Agy 继续使用同一份跨平台权限模型，**Worker 只在启动编码 CLI 时应用权限，现有执行效果保持不变**。

[运行时](../../app/worker/runtime.py#L216)继续为三个后端提供 `FULL_ACCESS`。它表示 Worker 不附加操作系统限制。各后端仍按本次调用模式执行原有的工具、审批和网络策略。普通编码、只读准备和纯文本 Ask 的行为都必须保持原样。

本阶段不增加部署开关、平台探测、CLI 版本限制、Seatbelt 或其他系统实现。沿用现有的路径和网络规则，不添加新规则语义。工作区准备与清理、Git 和 jj、文件传输、历史和用量查询、HOME 与凭据、进程监管和停止恢复均维持现状。没有新增隔离保证，也不向模型提示沙箱已开启。

## 权限如何到达启动入口

```text
WorkerRuntime 选择 PermissionProfile
    ↓
CliCodingAgent 为本次调用创建 CliRunContext
    ↓
Codex App Server / Amp / Agy 组装各自的原生命令
    ↓
run_cli_process 在创建子进程前调用平台兼容层
    ↓
asyncio.create_subprocess_exec 按原有方式启动
```

1. [权限模型](../../app/worker/permissions.py#L195)继续拥有不可变的 `PermissionProfile` 和权限判定逻辑，不依赖操作系统或 CLI。保留[构造期能力检查](../../app/worker/agents/base.py#L262)，现有调用方传入不支持的受限策略时仍在原处收到错误。构造期不探测平台或改变命令。
2. [公共调用上下文](../../app/worker/agents/base.py#L236)增加必填的 `permissions`，由 `CliCodingAgent._run` 从当前实例传入。已有 `access` 继续表示后端原生调用模式。两者分别传递，避免把 Codex 的只读命令当作 Worker 的全权限命令处理。
3. [Codex](../../app/worker/agents/codex/app_server.py#L178)、[Amp](../../app/worker/agents/amp/__init__.py#L357) 和 [Agy](../../app/worker/agents/agy/__init__.py#L156) 只转交本次调用的权限。新建、恢复和重试都走同一入口。驱动不选择宿主平台，不修改权限，也不把权限写入环境变量或会话。
4. [公共启动器](../../app/worker/agents/cli_process.py#L116)取得最终命令、工作目录和权限，在清空旧进程记录、创建子进程之前调用兼容层。已有的工作目录只传一次。进程启动、管道、超时和回收仍归启动器管理。模型目录查询、用量查询、线程维护和 Bub 等共享此函数的调用方保持原调用方式。

## 接口草图

```python
@dataclass(frozen=True, slots=True)
class CliRunContext:
    access: ExecutionAccess
    permissions: PermissionProfile
    # Existing per-invocation fields remain unchanged.

def prepare_cli_command(
    command: list[str], *, cwd: Path | None, permissions: PermissionProfile,
) -> list[str]: ...

async def run_cli_process(
    command: list[str], *, cwd: Path | None, env: dict[str, str],
    permissions: PermissionProfile = FULL_ACCESS, **options,
) -> ProcessResult: ...
```

兼容层位于 `app/worker/sandbox/`，对启动器仅提供 `prepare_cli_command`。当前所有平台对全权限请求直接返回原命令，不解析路径、不改写参数、不访问宿主能力。受限请求沿用 `UnsupportedPermissionProfile`，不得降级为全权限。以后接入具体平台时，选择与转换逻辑留在兼容层内。

默认参数兼容现有非编码调用。三个编码后端必须显式传入 `run.permissions`。工作目录、环境和调用模式继续使用现有字段，避免把同一信息分别保存在启动参数和另一个任务对象中。

## 验收示例

在临时检出目录中，用现有驱动测试的 CLI 替身记录最终进程参数。为每个后端提供一份独立构造、语义等同于 `FULL_ACCESS` 的权限对象。观察兼容层收到的对象，确保驱动没有遗漏传参后碰巧使用默认值。

```python
profile = PermissionProfile()
agent = CodexAgent(trusted_host=True, permissions=profile)
await agent.start("Summarize the checkout", cwd=checkout)
```

把示例中的后端换成 Amp 和 Agy，分别执行编码、只读准备、纯文本 Ask，并覆盖已有会话恢复和 Codex 启动重试。

- 每次真正创建编码 CLI 进程前，兼容层恰好收到一次本次调用的权限对象、最终命令和原工作目录。并发调用互不串用权限。命令、环境、提示词、进程组和启动次数与原有驱动一致。
- [Codex](../../app/worker/agents/codex/__init__.py#L95) 保留写任务的 `danger-full-access`、其余模式的 `read-only` 以及原有审批设置。[Amp](../../app/worker/agents/amp/__init__.py#L429) 和 [Agy](../../app/worker/agents/agy/__init__.py#L162) 保留各自的工具规则与原生参数。
- [原有构造期拒绝用例](../../tests/test_execution_permissions.py#L133)继续通过。另直接向启动入口传入受限策略，确认没有启动子进程，也没有清空已保存的进程记录。macOS 和 Linux 的结果相同，无需安装任何沙箱工具。
- 对照[首次交付流程](../feature-walkthroughs/first-delivery.md)和[恢复流程](../feature-walkthroughs/recovery.md)，确认现有调用者无需改配置。实现时只在[组件说明](../architecture/components.md)和相关流程文档中说明新的调用关系。

## 取舍

- 复用现有权限模型和公共启动器，三个驱动只负责各自的原生协议。把平台判断散布到驱动里会使恢复和重试路径各自维护一套逻辑。
- 先保留一个明确的命令准备接口。当前没有可选的平台实现，引入注册表、预检或返回成功的空沙箱都会增加没有执行效果的分支。
- 启动入口的范围仅覆盖编码 CLI。后续若引入实际隔离，需要单独评估 Worker 代办操作和受限进程的边界，不能从本阶段的接口推断整机或整个 Flow 已受保护。
