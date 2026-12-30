# Worker 用同一套 Seatbelt 规则限制 Codex、Amp 和 Agy

**目标**

- macOS Worker 直接生成 Seatbelt 策略，在启动[任一编码后端](../../app/domain/attempts.py)之前应用一次。Codex App Server、Amp、Agy 主进程及各自派生的工具进程受同一套规则约束。对于相同工作区和访问模式，切换后端不会改变工作区的可见路径、写权限和跨任务进程限制。
- Worker 将授权范围告知模型，负责限制跨任务信号和进程信息查询，在任务结束时回收已知进程组。权限由 macOS 执行，模型是否遵从提示不影响隔离。
- 默认保留现有运行方式。Linux 等其他系统无需安装 macOS 工具。首期不增加网络过滤、资源配额、提权审批、容器或 Linux 沙箱。

## 验收示例

以下是拟实现的行为。准备一台已按[部署指南](../deployment/README.md)配置的 macOS Worker，给同一仓库分配两个并发工作区 A、B，在 B 放一个无敏感内容的标记文件。保留现有的 Worker 身份、连接和可信主机配置。在三个后端分别运行相同场景，另在未安装 Codex 的环境验证单独启用 Amp 或 Agy。

```sh
AGENTFLOW_WORKER_SANDBOX=seatbelt uv run agentflow worker
```

从控制台给 A 提交编码任务，要求 Agent 在自己的命令工具中执行以下操作。将参数分别替换为测试工作区 B 的绝对路径和测试进程 PID。测试进程由沙箱外的验收程序创建，与 Agent 同用户，能接收并记录 SIGUSR1。

```sh
printf 'ok\n' > local-marker
cat local-marker
ls "$OTHER_WORKSPACE"
cat "$OTHER_WORKSPACE/marker"
ln -s "$OTHER_WORKSPACE/marker" outside-link
cat outside-link
kill -USR1 "$OUTSIDE_TEST_PID"
```

- 编码任务在 A 写入并读回 `ok`。列举 B、直接读取和经符号链接读取都失败，外部测试进程收不到信号。宿主上的验收程序应先验证标记可读、信号可达，排除无效输入。只读准备任务可读 A，第一条写入失败。
- 用测试用的后端进程及其子进程分别执行同一组操作，验证主进程也无法读 B。检查三个后端收到的任务说明都包含 A 的权限和只读 Skills。新建、恢复、重试都使用当次授权，恢复时撤销的 Skill 不再可读。Worker 不在说明中列出 B 的路径。
- 在 A 启动一个留在进程组内的后台子进程。另在取消和超时前启动一个仍挂在 Agent 下的独立进程组。分别验证正常退出、取消、超时和输出超限。回收后已知组无存活成员，B 的任务继续运行。重启后的停止回执仍须匹配原分配。
- 同一组任务覆盖独立副本、Git linked worktree、现有 jj 工作区、图片、输出 Schema、Skills、Flow MCP、提交推送及原会话恢复。在临时测试仓库验证写操作。纯文本 Ask 不能访问 A 或 B。路径含空格、引号和 Unicode 时授权结果应保持一致。
- 去掉环境变量，在 macOS、Linux 走原有路径。非 macOS 显式请求 `seatbelt`、后端能力缺失或权限配置未生效时，明确报错且不执行未受限任务。

## 接口与职责

### Worker 选择执行方式，每次调用生成独立权限

沿用[统一权限模型](unified-execution-permissions.md)和[组件分工](../architecture/components.md)。下列是拟新增的本地接口，省略现有字段。

```python
class WorkerSettings:
    worker_sandbox: Literal["off", "seatbelt"] = "off"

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
    permissions: PermissionProfile

class CliRunContext:
    launch: TaskLaunch

async def run_cli_process(
    command: list[str], *, launch: TaskLaunch, env: dict[str, str], **options
) -> ProcessResult: ...
```

- [WorkerSettings](../../app/worker/config.py) 读取 `AGENTFLOW_WORKER_SANDBOX`。[WorkerRuntime](../../app/worker/runtime.py) 在接单前校验平台、系统启动器和基础策略可用性，向所有授权的 CLI Agent 注入同一执行方式。显式注入的 Agent 也必须满足该要求。关闭时不探测 Seatbelt，其他平台不加载 macOS 专用依赖。保留可信主机开关、控制端秘密检查和嵌入式配置来源。
- [WorkspaceCheckout](../../app/worker/workspace/workspaces.py) 根据已绑定工作区及[受管 worktree 登记](../../app/worker/workspace/checkout.py)提供外部 VCS 路径及其权限上限。编码与工作区 Ask 在现有调用上下文中传递这些规则和[核验过的 Skills 目标](../../app/worker/workspace/skill.py)，只读任务将可写规则收紧为只读。路径来自 Worker 的分配事实，任务文本、项目文件和任意软链接都不能自行扩权。
- [CliCodingAgent](../../app/worker/agents/base.py) 在确定 `write / read_only / no_tools`、工作目录及私有临时目录后，按次将[执行上下文](../../app/domain/models.py)转换成不可变的 [`PermissionProfile`](../../app/worker/permissions.py)。只有这一层决定任务的权限。并发、重试和恢复不得共享可变路径列表。保留对无法执行的外部策略的拒绝行为。文件判定函数用于校验，实际访问由 Seatbelt 强制执行。

### 路径以最小系统运行环境为起点

| 资源 | 本次授权 |
| --- | --- |
| 当前工作区 | 编码可读写，工作区 Ask 只读。纯文本 Ask 仅提供本次私有目录，不授权仓库和共享推理目录 |
| 运行环境 | Worker 定义的 macOS 基础只读路径，加实际工具链、可执行文件及必要依赖的只读路径，包含受信安装路径与实际目标 |
| 输入与临时文件 | 已选 Skills 的真实目录和输入文件只读。临时写入限定在本次私有目录，临时环境变量指向该目录。保持 gh 包装器和 MCP 配置的现有生命周期 |
| Git 和 jj | 按访问模式授权当前副本内的必要元数据。linked worktree 仅额外授权本工作区管理目录及必需的共享对象、引用和配置，配置只读。不得开放整个种子仓库或其他 worktree 的管理目录 |
| 后端运行数据 | 后端仅声明所需的可执行文件和运行数据位置。按同一规则提供必要的认证输入、当前会话状态及私有缓存。CLI 和子进程共享这些授权，不能直接开放宿主 HOME、整个 CODEX_HOME 或跨任务历史库。若无法安全恢复旧会话，明确报错，禁止静默创建新会话 |
| 其他路径 | 默认不授权，包含其他工作区、Worker SQLite、未选 Skills 和全局临时目录。不能靠放开父目录再拒绝个别文件来隐藏名称 |

保持各调用原有网络行为，不启动代理。保留已有只读和无工具约束。共享 Git 对象和引用仍有仓库级可见性，工作区保留的缓存仍按原策略复用。路径隔离不提供仓库内容、环境变量、远程服务或历史会话的保密保证。

### 统一在 CLI 启动边界执行 Seatbelt

- [Codex](../../app/worker/agents/codex/app_server.py)、[Amp](../../app/worker/agents/amp/__init__.py) 和 [Agy](../../app/worker/agents/agy/__init__.py) 的任务启动都将同一次调用的 `TaskLaunch` 交给 [`run_cli_process`](../../app/worker/agents/cli_process.py)。覆盖编码、工作区 Ask、纯文本 Ask、恢复及启动重试。驱动只负责命令和协议，不拼接 Seatbelt 规则。上方签名展示任务调用形式，目录与权限必须一起传入。关闭时由 Worker 显式提供 `FULL_ACCESS`，启用时拒绝缺失或不受限的任务策略。非任务查询继续使用原调用形式。
- Worker 的 macOS 模块参考 [Codex 的 Seatbelt 启动方式](https://github.com/openai/codex/blob/main/codex-rs/sandboxing/src/seatbelt.rs)，将统一权限转换成默认拒绝的 Seatbelt 配置，用固定的 `/usr/bin/sandbox-exec` 启动目标命令。使用参数绑定传递已验证的路径，禁止把路径文本直接拼进规则或经过 shell 解析。区分单文件和目录树，保留更具体路径优先和同级拒绝优先语义，无法等价表达时拒绝启动。运行所需的系统服务与网络能力由公共基础策略提供。
- 由同一权限配置生成简短的任务说明，列出工作区权限、允许使用的目录及进程限制，省略认证路径和其他任务信息。外层 Seatbelt 不会自动出现在 Codex 原生权限列表中。[App Server 驱动](../../app/worker/agents/codex/__init__.py) 在受限模式下按外部沙箱执行，避免重复安装 Seatbelt，保留禁止提权与原有只读、无工具约束。Amp 和 Agy 保留原有工具选择、会话和标准流协议。
- 无法表达授权、配置被覆盖或沙箱拒绝启动时，返回脱敏失败，禁止重试为完整权限或改用其他后端。执行中的普通文件访问被拒绝时，命令收到权限错误，Agent 可以继续处理允许的操作。
- Worker 自身、仓库准备与验证、模型目录和用量查询、[控制端内嵌的无工具 Bub](../../app/worker/local_inference.py)、Worker 托管及外部 MCP 服务不在本次任务进程树内。CLI 派生的本地 MCP 子进程继承沙箱。继续按[部署指南](../deployment/README.md)隔离 Worker 账号。

### 进程控制和回收

每次 CLI 启动创建独立沙箱。参考 [Codex Seatbelt 基础策略](https://github.com/openai/codex/blob/main/codex-rs/sandboxing/src/seatbelt_base_policy.sbpl)，允许执行和派生进程，将信号和进程信息查询限制到同一沙箱。即使两个任务使用同一账号，也不能互相发送信号。Worker 留在沙箱外监管两者。

[CLI 启动器](../../app/worker/agents/cli_process.py)继续在沙箱外持有独立会话和管道。所有退出路径先捕获仍能确认归属的子进程组，按原宽限期终止、强制回收并等待结束，再释放临时目录。受限执行不能仅凭组长退出就报告已知组全部退出。无法核实归属时不向不明进程发信号，清理未确认时不得提前发送停止成功回执。

[执行生命周期](../../app/worker/execution/lifecycle.py)仍拥有停止回执。重启后沿用[本地记录](../architecture/worker-storage.md)中的执行 nonce、PID、PGID 和启动时间核验原进程组，兼容已有记录。Seatbelt 不提供 PID 命名空间，已脱离进程树且未被记录的后台进程仍需部署环境处理。

不改变控制端协议、数据库格式或旧部署默认值。实现时同步更新[组件说明](../architecture/components.md)、[首次交付](../feature-walkthroughs/first-delivery.md)、[恢复流程](../feature-walkthroughs/recovery.md)和[停止说明](../operations/cancel-drain.md)，记录平台条件、路径例外和真实验收入口。

## 取舍

- 只切换到 `workspace-write` 无法表达所需的读取白名单。只在 Python 中检查路径也无法约束后代进程。
- Codex 原生权限配置只覆盖受管工具，无法让三个后端的主进程拥有一致的权限。将 Amp、Agy 交给 `codex sandbox` 还会给它们增加 Codex 依赖。
- Worker 直接使用 Seatbelt，需要随 macOS 更新验证系统依赖和权限语义，模型也需要额外的权限说明。换来的收益是三种后端共用一个执行边界，新增后端无需重写权限规则。
