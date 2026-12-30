# Worker 编码沙箱的跨平台权限规则与平台兼容层

**目标**

Worker 为 Codex、Amp 和 Agy 定义同一套路径与进程权限。平台兼容层根据宿主系统选择实现，负责把任务规则落实到后端主进程及其后代。首个实现是 macOS Seatbelt。更换平台不改变规则含义，各编码后端保留已有的工具、网络和审批约束。

配置只选择受保护的调用范围。`AGENTFLOW_WORKER_SANDBOX` 默认为 `off`，设为 `write` 时仅保护编码调用。工作区准备和纯文本 Ask 保留原有执行方式，**这两种调用仍没有 Worker 提供的路径隔离**。要求整个 Flow 都隔离的部署应继续使用独立系统账号或虚拟机。首期不新增网络过滤、资源配额、审批机制或 Linux 沙箱。

## 为什么需要区分访问模式

- [Codex 驱动](../../app/worker/agents/codex/__init__.py#L95)对写任务使用 `danger-full-access`，对另外两种任务使用 `read-only`。后者允许 App Server 访问模型，同时禁止受管命令写文件和联网。外层 Seatbelt 给主进程的权限也会被子进程继承，无法靠同一份规则保持这种差异。
- [Codex 的平台策略选择](https://github.com/openai/codex/blob/rust-v0.178.0/codex-rs/sandboxing/src/policy_transforms.rs)在无托管网络要求时，允许 `externalSandbox` 将限制交给外部环境。声明 `restricted` 不会自行阻断命令联网。也不能依赖已经进入 Seatbelt 的进程再次安装不同的限制。禁止为消除嵌套错误而关闭原生保护。
- [工作区准备](../../app/worker/execution/executor.py#L210)可能在编码前发起只读 Ask。直接拒绝全部只读任务会让需要命名或选择 Skills 的新 Flow 无法进入编码。明确将选项限定为写任务，可保留这条流程。将来若要覆盖只读模式，需先证明能在主进程保持模型连接时单独限制工具进程，例如由独立的工具执行器执行命令。这需要单独评估。

## 验收示例

准备一台已按[部署指南](../deployment/README.md)配置的 macOS Worker，保留现有身份、连接和可信主机检查。在临时仓库给同一个用户分配并发工作区 A 和 B，B 中放置无敏感内容的标记文件。在沙箱外启动一个能记录 SIGUSR1 的测试进程。先在宿主确认文件可读、信号可达。

```sh
AGENTFLOW_WORKER_SANDBOX=write uv run agentflow worker
```

在控制台创建需要只读准备的任务，再在 A 的编码阶段用受控 CLI 及其派生工具分别执行以下操作。验收程序将变量设置为 B 的绝对路径及外部测试进程 PID，各操作独立记录结果。

```sh
printf 'ok\n' > local-marker
cat local-marker
ls "$OTHER_WORKSPACE"
cat "$OTHER_WORKSPACE/marker"
ln -s "$OTHER_WORKSPACE/marker" outside-link
cat outside-link
kill -USR1 "$OUTSIDE_TEST_PID"
```

- 只读准备成功且保留原有约束。编码时 A 读回 `ok`，列举、直接读取 B 及经软链接读取均失败。外部进程收不到信号，同沙箱测试子进程能接收信号。检查对 B 的存在性、元数据及外部进程路径、基本信息的查询，分别验证拒绝效果。
- 在 A 的后台启动同组子进程和独立进程组。覆盖组长先退出、取消、超时、输出超限及 Worker 重启，核实已登记的组均已退出才确认清理，B 继续运行。另测身份缺失、PID 复用与无权探测，不得误杀或误报成功。
- 恢复和重试时重新授权。撤销的 Skill 不可再读。图片、Schema、Flow MCP、Git 和 jj 提交推送使用临时仓库验收。单独安装 Amp 或 Agy 时不需要 Codex。
- 在 macOS 与 Linux 上，用同一组工作区相对规则验证文件、目录树、优先级与进程范围判定。两者必须得到相同的授权结论。用替身验证兼容层把完整任务规则交给所选实现，能力不足时不启动 CLI。只有实机验证能证明系统执行了这些限制。

| 宿主系统 | `off`（默认） | `write` |
| --- | --- | --- |
| macOS | 沿用原有启动方式，不探测沙箱 | 兼容层选择 Seatbelt，预检通过后对写调用执行规则 |
| Linux 等未提供实现的平台 | 沿用原有启动方式，不加载 macOS 模块 | 接单前明确报告当前平台不支持，禁止退回未受限执行 |

### 三个后端、三种调用和两种配置都要验证

每格分别运行 `off` 与 `write`。关闭时以现有行为为基线。下表给出开启时的验收条件。写任务只有通过对应后端的实机验证才能列为支持，未验证的组合拒绝开启。核对实际命令结果，线程返回值、模型提示和配置文件只作为辅助证据。

| 后端 | 编码 write | 工作区准备 read_only | 纯文本 Ask no_tools |
| --- | --- | --- | --- |
| [Codex](../../app/worker/agents/codex/__init__.py) | 外层限制 App Server 和工具，保留 never、现有 MCP 授权和托管要求 | 原生 read-only，命令写入及回环联网均被拒绝 | 保留原生 read-only 和禁用工具提示，不声称已硬性关闭全部工具 |
| [Amp](../../app/worker/agents/amp/__init__.py) | 外层限制本地执行器，保留原生权限与插件 | 保留只读工具白名单、默认拒绝和移除用户 MCP 配置的行为 | 全部工具拒绝 |
| [Agy](../../app/worker/agents/agy/__init__.py) | 外层限制主进程及工具，保留原生显式拒绝 | 保留原生终端沙箱、禁止工作区外访问和工具拒绝规则 | 在只读限制之上继续拒绝读文件工具 |

后两列不安装 Worker 沙箱，也不向模型宣称已启用。检查项目配置、恢复线程、插件及托管设置不会扩大原有权限。若关闭模式本身与基线预期不符，报告具体差异，不能把原有缺口算作新增保护。

## 接口与职责

沿用[统一权限模型](unified-execution-permissions.md)和[组件分工](../architecture/components.md)。编码驱动将任务交给公共启动器，启动器通过平台兼容层应用规则。规则模块不依赖平台实现，驱动不判断操作系统。

### 公共规则描述允许的操作

[权限模型](../../app/worker/permissions.py) 统一定义路径锚点、单文件与目录树、读写和拒绝优先级，以及进程可操作范围。进程范围为 `task` 时，允许启动后代，信号和受限进程信息查询仅面向本次启动的进程树。保留现有网络字段及默认行为。以下仅展示新增字段和调用形式。

```python
class WorkerSettings:
    worker_sandbox: Literal["off", "write"] = "off"

class PathRule:
    scope: Literal["file", "tree"] = "tree"

class PermissionProfile:
    processes: Literal["unrestricted", "task"] = "unrestricted"

@dataclass(frozen=True)
class VcsPaths:
    readable: tuple[Path, ...] = ()
    writable: tuple[Path, ...] = ()

class WorkspaceCheckout:
    async def vcs_paths(self) -> VcsPaths: ...

class CodingExecutionContext:
    vcs_paths: VcsPaths = VcsPaths()

@dataclass(frozen=True)
class TaskLaunch:
    cwd: Path
    access: ExecutionAccess
    permissions: PermissionProfile

class CliRunContext:
    launch: TaskLaunch
```

单文件规则只匹配该文件，目录树规则覆盖目录及后代。既有路径规则默认保持目录树语义。`is_unrestricted` 必须同时检查文件、进程和网络，只有进程受限的请求也不得当作 `FULL_ACCESS`。工作区相对规则可跨主机复用，绝对路径由当前 Worker 提供。现有 `PurePosixPath` 适用于 macOS 和 Linux。其他路径格式需要由平台实现验证并转换，不能把本机路径字符串直接当成跨系统格式。

### 平台兼容层负责选择、校验和执行

拟在 `app/worker/sandbox/` 提供统一入口。下列接口中，`prepare` 返回直接交给进程启动器的参数序列。平台实现只能在满足全部约束时返回。

```python
class SandboxPlatform(Protocol):
    def preflight(self) -> None: ...
    def prepare(self, command: list[str], launch: TaskLaunch) -> list[str]: ...

def select_platform() -> SandboxPlatform: ...

async def run_cli_process(
    command: list[str], *, launch: TaskLaunch, env: dict[str, str],
    sandbox: SandboxPlatform | None, **options
) -> ProcessResult: ...
```

- [WorkerSettings](../../app/worker/config.py) 读取启用范围。[WorkerRuntime](../../app/worker/runtime.py) 仅在开启时调用兼容层选择实现并预检，将同一结果注入公共启动路径。兼容层负责宿主识别，具体实现检查系统版本、架构、启动器与实际拒绝效果。Runtime 负责核对授权的编码后端版本，显式注入的后端同样受约束。保留控制端秘密检查和嵌入式配置来源。
- [CliCodingAgent](../../app/worker/agents/base.py) 沿用 `execution_access`。关闭时和非写调用保留各驱动原有权限路径。开启的写调用由 Worker 按本次绑定、输入及私有运行目录生成不可变的受限规则，驱动不能自行选择豁免。恢复、重试、并发调用不能共享可变授权。
- [WorkspaceCheckout](../../app/worker/workspace/workspaces.py) 负责核验工作区及必要的外部 VCS 路径上限，经[执行上下文](../../app/domain/models.py)提供给写调用。只接受 Worker 验证的路径和 [Skills 真实目标](../../app/worker/workspace/skill.py)，项目配置、提示词、任意软链接均不能扩权。
- [CLI 启动器](../../app/worker/agents/cli_process.py) 在创建受限进程前调用所选实现的 `prepare`，保留管道、超时、取消和回收职责。`sandbox=None` 仅用于关闭或不适用的调用，不能接收受限规则。平台不可用、缺少写任务策略或无法完整执行某条规则时，返回明确的配置或权限错误。不得跳过规则、改派其他后端或重试为未受限命令。新建、恢复和重试都经过同一入口。
- macOS 实现参考 [Codex 的 Seatbelt 启动方式](https://github.com/openai/codex/blob/rust-v0.178.0/codex-rs/sandboxing/src/seatbelt.rs)，将授权转换为默认拒绝的策略，通过固定的 `/usr/bin/sandbox-exec` 和参数绑定构造命令。系统运行库路径、Seatbelt 语法及进程查询限制留在该实现内。未来新增平台时实现同一契约并通过相同的行为验收，首期不提供空实现冒充隔离。
- 模型只收到本次可用目录与限制的简短说明，省略认证路径和其他任务信息。日志记录模式、阶段、规则类别和错误码，不输出凭据、策略全文或敏感路径。Worker 自身、仓库准备和验证、模型目录与用量查询、[控制端内嵌 Bub](../../app/worker/local_inference.py)、外部及 Worker 托管的 MCP 服务不属于编码进程树。CLI 派生的本地 MCP 继承沙箱。

### 路径隔离的边界

- 仅允许本工作区写入，系统运行库、工具链、必要配置、选中 Skills、图片和 Schema 按需只读。按任务隔离 HOME、临时目录、缓存与会话状态，关闭非必要继承文件描述符。后端认证及会话输入只授予能被本次工具共同访问的最小集合。无法隔离共享历史或安全恢复时拒绝启动，不能放开整个 HOME、Worker SQLite 或共享会话库。
- 区分单文件与目录树，保留最长路径匹配及同级 `deny > write > read`。同时处理存在性、元数据、父目录列举及授权祖先重命名。验证含空格、引号、Unicode、大小写别名和临时目录别名的路径。已允许列举的目录可能泄露被拒条目的名称，不能用开放父目录再逐项拒绝的方式隐藏兄弟目录。
- 不承诺仅靠路径策略隔离预先存在的硬链接。启用前须明确工作区来源与共享文件边界，不能保证隔离的布局拒绝使用。独立副本优先验收。对 [linked worktree](../../app/worker/workspace/checkout.py) 只开放本工作区管理目录及必需的共享对象、引用和只读配置，禁止开放整个种子仓库或兄弟管理目录。共享 Git 对象仍为仓库级可见。分别验证元数据写锁和交付，不能只凭 status 成功判定支持。

### 进程控制和停止回执

- 允许执行和派生进程。参考 [Codex 的基础策略](https://github.com/openai/codex/blob/rust-v0.178.0/codex-rs/sandboxing/src/seatbelt_base_policy.sbpl) 将信号限定在本沙箱。还需独立限制外部进程信息、进程路径及系统查询，验证 `proc_pidpath`、`PROC_PIDTBSDINFO` 和 `KERN_PROC_PID`，不承诺隐藏所有 PID。
- Worker 在沙箱外监管启动的进程。在组长仍在时记录可核验的独立进程组，逐组确认退出。正常退出也要检查，不能只在取消时抓取快照。无法核实归属时不发送信号。探测返回 `PermissionError`、身份不明或清理超时，均不能直接判定新受限任务已退出。
- [执行生命周期](../../app/worker/execution/lifecycle.py) 负责决定何时确认停止。扩展[本地进程证据](../architecture/worker-storage.md)，按执行 nonce 保存受限标识及已登记组的身份。重启后核验这些组，无法确认时保留绑定和待处理状态。旧记录沿用[原有判断](../../app/worker/agents/process_identity.py)。未登记就脱离进程树的后台进程仍需运行环境处理，不能以进程组机制保证彻底回收。

不改变控制端协议。实现时更新[组件说明](../architecture/components.md)、[首次交付](../feature-walkthroughs/first-delivery.md)、[恢复流程](../feature-walkthroughs/recovery.md)和[停止说明](../operations/cancel-drain.md)。在支持的系统上对比启用前后的单次及并发启动耗时，列出实际验证过的系统、后端版本及工作区类型。

## 取舍

- 把平台名称写进启用范围会让每个平台重复定义相同规则，也会把系统分支带进各个驱动。兼容层只负责平台选择和执行能力，规则和任务范围各有一个定义。
- 只用 Python 检查路径不能限制子进程。只设置 Codex 原生权限无法覆盖三个主进程，调用 `codex sandbox` 会给其他后端增加 Codex 依赖。
- 通用外层策略能统一限制写任务，但同一进程树共享运行数据。首期保留只读调用原生保护，代价是这些调用仍有不同的读取范围。不能将该选项描述为整个 Worker 的安全边界。
- 先拒绝未经验证的写任务组合会限制可用部署。强行放宽路径、网络或审批限制来兼容某个 CLI，会破坏统一权限上限。
