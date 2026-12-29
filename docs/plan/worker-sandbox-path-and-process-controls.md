# Worker 首期沙箱采用 macOS Seatbelt

**目标**

- macOS Worker 可按次限制 Agent 能读、写和列举的路径，约束工具对其他任务进程的操作，并在任务结束时回收已知进程组。Codex 模型能看到本次实际配置的文件权限。
- 默认保留现有运行方式。Linux 等其他系统无需安装 macOS 工具。首期不增加网络过滤、资源配额、提权审批、容器或 Linux 沙箱。

## 验收示例

以下是拟实现的行为。准备一台已按[部署指南](../deployment/README.md)配置的 macOS Worker，使用支持命名权限配置的 Codex。给同一仓库分配两个并发工作区 A、B，在 B 放一个无敏感内容的标记文件。保留现有的 Worker 身份、连接和可信主机配置。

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
- 通过 Codex 的模型输入检查本次读写根和只读 Skills。新建线程、恢复线程都使用当次授权，B 的路径不会出现在自动生成的权限配置中。示例中人为提供的路径不属于隐藏保证。
- 在 A 启动一个留在进程组内的后台子进程。另在取消和超时前启动一个仍挂在 Agent 下的独立进程组。分别验证正常退出、取消、超时和输出超限。回收后已知组无存活成员，B 的任务继续运行。重启后的停止回执仍须匹配原分配。
- 同一组任务覆盖独立副本、Git linked worktree、现有 jj 工作区、图片、输出 Schema、Skills、Flow MCP、提交推送及原会话恢复。在临时测试仓库验证写操作。对启用的 Amp、Agy 分别验证启动、恢复和工具调用。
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

class CliRunContext:
    permissions: PermissionProfile
```

- [WorkerSettings](../../app/worker/config.py) 读取 `AGENTFLOW_WORKER_SANDBOX`。[WorkerRuntime](../../app/worker/runtime.py) 在接单前校验平台和所授权后端需要的能力，向共享 Agent 注入执行方式。关闭时不探测 Seatbelt、不要求 Amp/Agy 主机安装 Codex。保留可信主机开关、控制端秘密检查和嵌入式配置来源。
- [WorkspaceCheckout](../../app/worker/workspace/workspaces.py) 根据已绑定工作区及[受管 worktree 登记](../../app/worker/workspace/checkout.py)提供外部 VCS 路径及其权限上限。编码与工作区 Ask 在现有调用上下文中传递这些规则和[核验过的 Skills 目标](../../app/worker/workspace/skill.py)，只读任务将可写规则收紧为只读。路径来自 Worker 的分配事实，任务文本、项目文件和任意软链接都不能自行扩权。
- [CliCodingAgent](../../app/worker/agents/base.py) 在确定 `write / read_only / no_tools`、工作目录及私有临时目录后，将[执行上下文](../../app/domain/models.py)携带的路径转换为 Worker 的规则，按次构造不可变的 `PermissionProfile`。同一实例的并发任务、重试和恢复不得共享可变路径列表。保留对任意外部受限配置的拒绝行为，只接受后端可完整执行的策略。文件判定函数用于校验，实际访问由 Seatbelt 强制执行。

### 路径以最小系统运行环境为起点

| 资源 | 本次授权 |
| --- | --- |
| 当前工作区 | 编码可读写，工作区 Ask 只读。纯文本 Ask 仅提供本次私有目录，不授权仓库和共享推理目录 |
| 运行环境 | Codex 的 `:minimal` 加实际工具链、可执行文件及其必要依赖的只读路径，包含受信安装路径与实际目标 |
| 输入与临时文件 | 已选 Skills 的真实目录和输入文件只读。临时写入限定在本次私有目录，临时环境变量指向该目录。保持 gh 包装器和 MCP 配置的现有生命周期 |
| Git 和 jj | 按访问模式授权当前副本内的必要元数据。linked worktree 仅额外授权本工作区管理目录及必需的共享对象、引用和配置，配置只读。不得开放整个种子仓库或其他 worktree 的管理目录 |
| 后端运行数据 | 外层包装的 CLI 仅授权自身启动、认证和恢复所需的具体路径。不得把整个用户目录或所有任务的历史库授权给工具。无法满足时报告不支持 |
| 其他路径 | 默认不授权，包含其他工作区、Worker SQLite、未选 Skills 和全局临时目录。不能靠放开父目录再拒绝个别文件来隐藏名称 |

保持各调用原有网络行为，不启动代理。保留已有只读和无工具约束。共享 Git 对象和引用仍有仓库级可见性，工作区保留的缓存仍按原策略复用。路径隔离不提供仓库内容、环境变量、远程服务或历史会话的保密保证。

### 每条执行路径只应用一次 Seatbelt

- **Codex** 使用[原生命名权限配置](https://developers.openai.com/codex/permissions/)。[App Server 驱动](../../app/worker/agents/codex/app_server.py) 按[协议](https://developers.openai.com/codex/app-server/)启用 `experimentalApi`，为本次调用提供独立配置，`thread/start` 和 `thread/resume` 传 `permissions`，省略旧 `sandbox`，保留 `approvalPolicy=never`。在 `turn/start` 前核对实际生效的配置标识和工作区根。禁止项目配置合并扩大授权，不以旧的 `workspaceWrite` 摘要作为读取范围的证明。保护范围为 Codex 受管工具及其后代，App Server 本身仍属受信进程。
- **Amp、Agy** 使用同一份按次策略，经 [`codex sandbox -P`](https://learn.chatgpt.com/docs/cli/reference#codex-sandbox) 启动 CLI 和子进程。只包装任务执行，保留各自的工具规则、会话和标准流协议。受信配置必须独立于项目内容。模型不会自动获得 Codex 的权限上下文。
- 无法表达授权、配置被覆盖或沙箱拒绝启动时，返回脱敏失败，禁止重试为完整权限或改用其他后端。执行中的普通文件访问被拒绝时，命令收到权限错误，Agent 可以继续处理允许的操作。
- Worker 自身、仓库准备与验证、目录和用量查询、Bub、Worker 托管及外部 MCP 服务不在本次隔离范围内。继续按[部署指南](../deployment/README.md)隔离 Worker 账号。

### 进程控制和回收

[Codex Seatbelt 基础策略](https://github.com/openai/codex/blob/main/codex-rs/sandboxing/src/seatbelt_base_policy.sbpl)限制跨沙箱的信号和进程信息访问。Codex 原生工具的沙箱粒度可小于一次任务，不保证两个工具调用能互相管理进程。

[CLI 启动器](../../app/worker/agents/cli_process.py)继续在沙箱外持有独立会话和管道。所有退出路径先捕获仍能确认归属的子进程组，按原宽限期终止、强制回收并等待结束，再释放临时目录。受限执行不能仅凭组长退出就报告已知组全部退出。无法核实归属时不向不明进程发信号，清理未确认时不得提前发送停止成功回执。

[执行生命周期](../../app/worker/execution/lifecycle.py)仍拥有停止回执。重启后沿用[本地记录](../architecture/worker-storage.md)中的执行 nonce、PID、PGID 和启动时间核验原进程组，兼容已有记录。Seatbelt 不提供 PID 命名空间，已脱离进程树且未被记录的后台进程仍需部署环境处理。

不改变控制端协议、数据库格式或旧部署默认值。实现时同步更新[组件说明](../architecture/components.md)、[首次交付](../feature-walkthroughs/first-delivery.md)、[恢复流程](../feature-walkthroughs/recovery.md)和[停止说明](../operations/cancel-drain.md)，记录平台条件、路径例外和真实验收入口。

## 取舍

- 只切换到 `workspace-write` 无法表达所需的读取白名单。只在 Python 中检查路径也无法约束后代进程。
- 统一在 App Server 外包一层会让模型继续看到原有完整权限，macOS 上再次加载 Seatbelt 还可能失败。采用原生配置可向模型传递规则，代价是必须信任 App Server，并校验实验性接口的兼容性。
- 自行维护一套 Seatbelt 规则需要跟踪系统运行库、进程和工具链差异。首期复用 Codex 的平台实现，接受启用时对 Codex CLI 的依赖。显式要求沙箱的部署不允许静默降级。
