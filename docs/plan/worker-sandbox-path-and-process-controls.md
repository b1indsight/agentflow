# Worker 按任务绑定编码 CLI 的启动权限

## 目标和边界

Worker 为每次编码调用提供一个已绑定工作目录和权限的启动器。Codex、Amp 和 Agy 只组装原生命令、处理协议和结果。**只有启动器在启动 CLI 前应用 Worker 权限。** 将来增加平台实现时，三个驱动和公共进程执行代码都无需修改。

本阶段保持执行效果不变。任务策略统一选择 `FULL_ACCESS`，表示 Worker 不附加操作系统限制。各后端继续按 `write`、`read_only`、`no_tools` 执行原有的工具、审批和网络策略。现有可信主机检查和不支持受限策略时的拒绝行为都保留。

不实现 Seatbelt 或其他操作系统沙箱，不增加配置、平台探测、版本限制、路径或进程规则。不改变 HOME、凭据、Git 和 jj、工作区管理、附件、历史、进程监管和停止恢复。模型不会收到新的沙箱提示。

## 为什么要调整职责

[运行时](../../app/worker/runtime.py#L211)复用各后端实例，调用却可能属于不同任务。[公共调用入口](../../app/worker/agents/base.py#L312)目前从实例复制权限，由各驱动逐层转交。[Amp 的进程函数](../../app/worker/agents/amp/__init__.py#L358)和[公共启动器](../../app/worker/agents/cli_process.py#L118)都有全权限默认值。调用方漏传参数时，接口仍会接受请求。当前全权限配置下，仅比较执行结果无法发现遗漏。

解决办法是把**可启动本次 CLI 的对象**交给驱动。权限与工作目录在进入驱动前绑定，驱动调用时没有权限参数，也没有选择默认平台或修改目录的入口。

## 调用关系

```text
WorkerRuntime 组装任务策略和平台实现，注入启动器工厂
    │
    ├── WorkerExecutor 调用 start / resume
    └── AskRunner 调用 start
            ↓
CliCodingAgent._run 识别调用模式，为本次调用绑定 CliLauncher
            ↓
Codex / Amp / Agy 组装原生命令，调用 run.launcher.run(...)
            ↓
CliLauncher 每次启动前调用 SandboxPlatform.prepare(...)
            ↓
run_cli_process 执行返回的命令，沿用原有管道、超时和回收
```

### 任务策略与绑定

- [权限模块](../../app/worker/permissions.py#L195)保留不可变的 `PermissionProfile` 和跨平台规则判定。移除其中的后端名称枚举和平台能力判断。平台支持范围及拒绝原因由兼容层负责。
- [运行时](../../app/worker/runtime.py#L211)组装无调用状态的工厂。工厂根据本次工作目录和已有调用模式选择策略。当前默认策略始终返回 `FULL_ACCESS`，不从提示词、项目文件或环境读取额外授权。
- [编码和纠正回合](../../app/worker/execution/executor.py#L350)、[只读准备和独立 Ask](../../app/worker/execution/ask.py#L63)都经过 `CliCodingAgent._run`。在这里复用 `execution_access`，每次进入都调用工厂，生成独立的不可变启动器。独立 Ask 的 `context=None` 同样适用。无需给领域模型或自定义 `CodingAgent` 增加平台参数。
- 共享 Agent 只持有工厂，不保存当前任务的权限、目录或启动器。`CliRunContext.launcher` 取代 `CliRunContext.permissions`。驱动需要工作目录时读取 `launcher.cwd`，不再向内部 `_run_cli` 和启动函数重复传递目录。环境仍由本次调用持有，允许驱动完成原有环境设置后再启动。

### 平台与执行

```python
class SandboxPlatform(Protocol):
    def prepare(
        self, command: list[str], *, cwd: Path, permissions: PermissionProfile,
    ) -> list[str]: ...

class CliLauncher:
    @property
    def cwd(self) -> Path: ...
    async def run(
        self, command: list[str], *, env: dict[str, str], **io_options,
    ) -> ProcessResult: ...

class CliLauncherFactory:
    def bind(self, *, cwd: Path, access: ExecutionAccess) -> CliLauncher: ...
```

以上为接口草图。`io_options` 只代表现有的输入、输出、超时、回调和清理参数。实现须保留类型约束，禁止用这些参数覆盖工作目录、权限或平台。

- [平台兼容层](../../app/worker/sandbox/__init__.py)拥有 `SandboxPlatform` 契约和当前唯一的默认实现。全权限时原样返回命令，不解析路径或探测系统。受限策略抛出 `UnsupportedPermissionProfile`。不提供宣称已隔离的空实现。后续平台选择和命令转换留在这一层。
- `CliLauncher.run` 在每次实际启动前将最终命令、绑定目录和权限交给平台，使用平台**返回的命令**调用[进程执行函数](../../app/worker/agents/cli_process.py#L118)。平台拒绝时不进入进程执行函数，不清空原有进程证据，也不重试为无约束命令。
- `run_cli_process` 只负责进程执行，移除权限参数、默认权限和平台调用。既有模型目录、用量查询、线程维护和 Bub 继续直接使用进程执行路径。编码调用必须使用已绑定启动器。将来引入其他平台时无需改动进程执行函数。

### 后端迁移和兼容性

- [Codex App Server](../../app/worker/agents/codex/app_server.py#L179)接收启动器。一次调用中的启动重试复用同一绑定，每次重新准备命令。新的 `resume` 或纠正回合重新绑定。线程参数中的工作目录取自同一启动器。
- [Amp](../../app/worker/agents/amp/__init__.py#L446)编码路径组装完整命令后直接使用启动器。导出、下载和归档保留现有维护路径及资源限制。避免通过可选启动器参数在同一函数内回退到无绑定执行。
- [Agy](../../app/worker/agents/agy/__init__.py#L200)把最终参数交给启动器。各驱动继续处理原生只读和禁用工具选项，不导入具体平台实现。
- 直接构造 CLI Agent 时保留现有 `permissions=` 调用方式。显式传入的策略在构造时由兼容层校验，受限策略仍立即拒绝。有效策略转换成固定策略的工厂。工厂和显式策略不能同时指定。无参构造使用与运行时相同的默认工厂。移除作为授权来源的 `agent.permissions`，相应测试改为观察实际启动请求。

## 验收示例

用临时目录和现有 CLI 替身，让两个任务并发复用**同一个** Agent。测试策略为两个目录分别返回不同实例、语义相同的全权限对象。测试平台记录每次准备请求，并返回一条可辨认的替身命令。运行时不安装沙箱工具。

```python
agent = CodexAgent(trusted_host=True, launcher_factory=factory)
await asyncio.gather(
    agent.start("Summarize the checkout", cwd=checkout_a),
    agent.start("Review the changes", cwd=checkout_b),
)
```

1. 替换为 Amp 和 Agy 重复验证。两个任务各得到自己的目录和权限。每次启动恰好准备一次，进程收到替身返回的参数。换回默认平台后，命令、目录、环境、提示词和启动次数与原驱动一致。[权限行为测试](../../tests/test_execution_permissions.py#L144)应覆盖同实例并发、只读准备、独立 Ask 和恢复。
2. [Codex 启动重试](../../tests/test_codex_app_server.py#L252)首次在提交任务前失败时，绑定一次、准备两次、提交一次。随后恢复会话时重新选择策略。对同一个 Agent 切换测试策略结果，确认不复用上一次调用的权限。
3. 直接构造时传入受限策略仍被拒绝。另让测试工厂在某次调用返回受限策略，确认默认平台拒绝启动、旧进程记录保持原样、同一实例的其他调用仍能正常完成。测试不依赖 macOS 或 Linux 专用工具。
4. 核对 Codex 保留写任务的 `danger-full-access`、其他模式的 `read-only` 和现有审批设置，Amp 与 Agy 保留各自工具限制。用[模块依赖测试](../../tests/test_boundaries.py)检查规则层不依赖驱动和平台，编码路径不再向进程执行函数传递权限。
5. 沿[首次交付](../feature-walkthroughs/first-delivery.md)和[恢复流程](../feature-walkthroughs/recovery.md)确认无需改部署配置。实现时同步更新[组件说明](../architecture/components.md)和这两份流程文档，明确哪些调用经过绑定启动器。

## 取舍

- 在公共调用入口按次绑定，覆盖没有工作区分配的独立 Ask，也避免把 CLI 类型放进跨后端的任务契约。仅在 `WorkerExecutor` 中绑定会漏掉独立 Ask。
- 不向各驱动传递可选权限参数。遗漏参数不应改变编码调用的授权来源。也不使用进程全局变量或在共享 Agent 上临时切换策略。
- 平台处理命令转换，进程执行函数继续统一负责管道和生命周期。实际隔离仍需专门设计和验证，当前接口不保证 Worker 代办操作或整个 Flow 已受保护。
