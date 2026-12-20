# Worker 按分配目标统一领取和打开工作区

**目标**　让 `RepositoryWorkspaces` 统一判断这次分配可以使用哪个目录。先合并 Worker 内部的职责，保持现有清理时机和重试行为。随后再单独讨论怎样判断目录已经准备完成。控制端的分配、停止、释放和代次推进均保持不变。

## 1. 初始方案

### 先把分配目标传到底

[接单日志](../../app/worker/state/execution.py#L157-L198)已经保存完整的 [`WorkspaceBinding`](../../app/domain/models.py#L296-L300)，包含仓库、Flow、位置和代次。现在 [INITIAL](../../app/worker/execution/executor.py#L206-L218) 将这四项拆开交给工作区池。[ASK](../../app/worker/execution/executor.py#L220-L230) 和 [CODING](../../app/worker/execution/executor.py#L323-L336) 则先按仓库和 Flow 查找，再各自比较位置和代次，最后取路径。

拟让三个入口都使用当前分配的完整目标。工作区池负责核对目录，执行器只在核对成功后记录绑定并使用返回的路径。第一步审查所有权检查是否完整保留，第二步再处理准备失败后的误判。

### 验收示例

假设本地测试仓库的工作区池 `pool` 属于 `worker-a`，`previous` 是第 5 代绑定。控制端已释放该绑定，将同一位置的第 6 代分给 Flow 42。Worker 已确认没有旧执行器能继续写入。下面用拟议的接口演示一次初始化和后续打开。

```python
target = WorkspaceBinding(
    repository="owner/repo", flow_id=42, workspace=previous.workspace, generation=6,
)
path = await pool.claim(target, base_branch="main", remote="origin", push_token=None)
(path / "README.md").write_text("ongoing edit")
(path / "draft.txt").write_text("untracked draft")

restarted = RepositoryWorkspaces(root, "worker-a")
assert restarted.open_existing(target) == path
assert await restarted.claim(target, base_branch="main", remote="origin", push_token=None) == path
assert (path / "README.md").read_text() == "ongoing edit"
assert (path / "draft.txt").read_text() == "untracked draft"

stale = target.model_copy(update={"generation": 5})
with pytest.raises(VcsVerificationError):
    restarted.open_existing(stale)
```

预期完整副本和 Git worktree 都满足以下条件。

- 第 6 代首次领取会清除第 5 代遗留的已跟踪修改和普通未跟踪文件，保留忽略规则覆盖且与新基线无冲突的缓存。成功后再次领取同一绑定，保留新编辑、分支和基线。参见[重复领取](../../tests/test_worker_workspaces.py#L350-L369)。
- ASK、CODING 只打开精确匹配的已有目录。即使同一 Flow 已经移到另一个位置，旧任务也无法跟过去。仓库、Flow、位置或代次任一不符时，拒绝交付路径，不启动 agent，不刷新 seed 或改写清单。参见[位置变更](../../tests/test_workspace_inventory.py#L108-L129)。
- 旧执行器仍在取消或退出情况不明时，Runtime 拒绝交接。编码验证过程中分配失效时，执行器不得继续纠错或接受成功结果。参见[交接保护](../../tests/test_workspace_inventory.py#L567-L622)和[验证期间失去授权](../../tests/test_worker_executor.py#L345-L377)。

### 模块接口和责任

以下为 Worker 内部接口草案。沿用已有的绑定类型，路径只在本机传递。

```python
class RepositoryWorkspaces:
    async def claim(
        self, target: WorkspaceBinding, *, base_branch: str, remote: str,
        push_token: PushCapability | None,
    ) -> Path: ...

    def open_existing(self, target: WorkspaceBinding) -> Path: ...
```

| 责任方 | 保留或接手的判断 |
| --- | --- |
| [WorkerRuntime](../../app/worker/runtime.py#L330-L371) | 接单前核对重复派发、任务类型和活跃执行。只有 INITIAL 可以接管更高代次。 |
| [ExecutionState](../../app/worker/state/execution.py#L234-L240) | 提供当前接单记录中的目标，保留 Job、token 和执行状态检查。收到分配与实际绑定目录仍是两个时点。 |
| [RepositoryWorkspaces](../../app/worker/workspace/workspaces.py#L276-L379) | 按完整目标校验清单、受管路径及仓库归属。只有 `claim` 能准备目录。`open_existing` 只读，原位置不可用时直接失败。 |
| [WorkerExecutor](../../app/worker/execution/executor.py#L408-L412) | 按任务选择领取或打开，保存已绑定证据，继续编排 Skill 和 agent。异步验证后重新核对当前分配和原目标，不能靠之前拿到的路径证明仍有权限。 |
| [VCS](../../app/worker/workspace/vcs.py#L215-L252) | 继续执行 Git 和 jj 清理及基线对齐，不负责选择 Flow 或代次。 |

迁移 Worker 调用和测试夹具后，移除拆参数领取、按 Flow 反查后再比较位置的执行路径。测试中需要观察分配归属时使用库存或已知目标。保留仓库锁内复核、目录身份检查和跨异步操作的重新校验。无需修改协议 v53、SQLite 格式、历史记录读取或控制端事务。

实施时在[架构导读](../architecture/roadmap.md#L13-L15)说明执行器与工作区池的边界，在[恢复走查](../feature-walkthroughs/recovery.md#L17-L23)补充同一绑定重开和新代领取的可观察差异。沿用[停止后由下一代清理的联合测试](../../tests/test_archive_worker_recovery.py#L135-L192)。

### 第二步需要解决的准备失败问题

本次职责合并不改变[现有提前返回条件](../../app/worker/workspace/workspaces.py#L345-L349)。[新绑定先落盘，基线随后写入](../../app/worker/workspace/workspaces.py#L365-L379)，所以清理或对齐失败可能留下非空目录和空基线。重试时目录里有仓库元数据，仍可能错误返回成功。

后续简化时要同时验证两个方向。确知准备中断的绑定，应在同代重试准备，持续的缓存冲突应继续报错。已经成功初始化的绑定，重连必须保留编辑。对已有非空目录且缺少基线的历史记录，需要先明确如何区分中断和已经投入使用的目录，不能仅凭空基线授权清理。

### 取舍

- **继续由每个执行入口比较位置和代次**会让调用方各自决定哪些条件足够交付路径。统一传入完整目标，需要迁移内部调用，但核对规则可以在工作区池直接验收。
- **将领取和打开合并成一个自动准备接口**会让 ASK 或 CODING 在目录缺失时也有机会触发清理。保留两个入口，使写入权限在调用处明确。
- **把执行日志和目录清单合并**会混淆单次 Job 的执行证据与跨 Job 保留的仓库状态。保留两者及各自的持久化时点，避免改变断线恢复和停止回执语义。

## 2. PR 变更记录

### 001 按完整分配目标打开工作区（第一步已实施）

- **验收行为**　[重启后重复领取](../../tests/test_worker_workspaces.py#L352-L372)保留编辑。[原位置失效](../../tests/test_worker_executor.py#L588-L613)时，ASK 和 CODING 在启动 agent 前失败，不碰新目录。
- **接口和职责**　按初始方案落地 `claim(target, …)` 和 `open_existing(target)`。执行器从接单日志取得目标，移除了按 Flow 反查绑定和绕过归属检查直接取路径的接口。[架构导读](../architecture/roadmap.md#L13-L17)和[恢复走查](../feature-walkthroughs/recovery.md#合并后如何回收工作区)记录了各方职责。
- **保留的边界**　原有停止、释放和清理时机不变。第二步仍需处理空基线与非空目录并存时的同代重试，尚未实施。

### 002 用一个管理类和一个操作类收拢 Worker 工作区接口（提议，待确认）

[第一步](#001-按完整分配目标打开工作区第一步已实施)统一了目标校验，但[执行器](../../app/worker/execution/executor.py#L207-L246)仍需同时传递绑定、路径和 Skill 安装记录。[读取基线和配置 Git](../../app/worker/execution/executor.py#L338-L354)时又要把绑定传回管理类。本修订将单个目录的操作集中到 `Workspace`，替换第一步返回 `Path` 的接口。

#### 验收示例

沿用初始示例的本地仓库和第 6 代分配。INITIAL 已记录 started，工作区中已有未提交的编辑时，后续 CODING 应能原样打开。两次调用可以返回不同的 Python 对象，操作的都是同一次分配。

```python
workspace = await workspaces.claim(target, base_branch="main", remote="origin", push_token=None)
state.bind_workspace(workspace.binding)
await workspace.install_always_on_skills()
baseline = workspace.baseline
(workspace.path / "draft.txt").write_text("ongoing edit")

current = workspaces.open_existing(target)
assert current.baseline == baseline
assert (current.path / "draft.txt").read_text() == "ongoing edit"
assert await current.diff() is not None
```

控制端确认旧执行停止、释放绑定并把原位置分给第 7 代后，模拟新 INITIAL 已完成接单检查。第 6 代对象即使仍在内存中，也不能操作第 7 代目录。

```python
next_target = target.model_copy(update={"flow_id": 43, "generation": 7})
successor = await workspaces.claim(next_target, base_branch="main", remote="origin", push_token=None)
(successor.path / "draft.txt").write_text("new work")

with pytest.raises(WorkspaceOwnershipError):
    await current.diff()
with pytest.raises(WorkspaceOwnershipError):
    await current.configure_git_identity("example-app[bot]", 7654321)
assert (successor.path / "draft.txt").read_text() == "new work"
```

完整副本和 worktree 都要覆盖同代重开和换代拒绝。旧对象取路径、读基线和修改 Skill 链接也应失败，新目录的 Git 配置、Skill 和相邻位置不变。保留[执行交接保护](../../tests/test_workspace_inventory.py#L567-L622)及[迟到任务拒绝](../../tests/test_worker_executor.py#L588-L613)。

#### 两个类的接口和职责

以下草案只列与仓库工作区有关的接口。管理类按 Worker 共享，操作类固定到一次分配。

```python
class RepositoryWorkspaces:
    def inventory(self) -> list[WorkspaceInventory]: ...
    async def provision(self, repository: str) -> list[WorkspaceInventory]: ...
    async def claim(
        self, target: WorkspaceBinding, *, base_branch: str, remote: str,
        push_token: PushCapability | None,
    ) -> "Workspace": ...
    def open_existing(self, target: WorkspaceBinding) -> "Workspace": ...

class Workspace:
    @property
    def binding(self) -> WorkspaceBinding: ...
    @property
    def path(self) -> Path: ...
    @property
    def baseline(self) -> str: ...
    def verify(self) -> None: ...
    async def diff(self, *, previous: bool = False) -> tuple[WorkspaceDiff, bytearray] | None: ...
    async def configure_git_identity(self, bot_login: str, bot_user_id: int) -> None: ...
    async def install_always_on_skills(self) -> None: ...
    def optional_skills(self) -> list[SkillMetadata]: ...
    def link_skills(self, selected: list[str]) -> None: ...
    def skill_dirs(self) -> tuple[Path, ...]: ...
```

- **管理类**负责根目录、库存、配额、清单、仓库锁、seed 刷新和分配交接。只有 INITIAL 的 `claim` 可以安排清理和准备目录，成功后再写入基线。`open_existing` 在返回前核对完整目标和目录，不创建或修复目录。共享 Skill 快照的同步和回收仍由管理端协调。
- **单目录准备**由 `Workspace` 在管理类取得独占后执行，包含清理旧链接、复用完整副本或 worktree、调用 VCS 清理与对齐。对外不提供能绕过 `claim` 的清理入口。
- **操作类**负责当前目录的基线、差异、Git 身份和 Skill 操作。它复用管理类持有的清单与锁，使用现有 VCS 和 [Skill 快照服务](../../app/worker/workspace/skill.py#L167-L206)。安装记录和固定的快照路径留在操作内部。ASK 选择后只交回名称，链接仍使用同一固定快照。移除管理类对外的 `baseline(binding)`、`diff(binding)`、`configure_git_identity(binding, …)` 和 `skill_receipt(binding)`，不保留双套接口。
- **执行器**从日志取目标，领取或打开成功后记录 `workspace.binding`。之后只传一个 `Workspace`，在调用 agent 或 VCS 时取 `workspace.path`。已有的 Job、令牌、执行退出检查继续生效。异步验证后检查当前分配并调用 `workspace.verify()`。历史路径无法自行失效，旧对象每次访问目录都须核对归属，等待锁后也须复核。
- **差异查询**通过 `workspaces.open_existing(call.binding)` 打开目标，再调用 `workspace.diff(previous=call.previous)`。维持[查询失败时返回 workspace_unavailable](../../app/worker/transport/business.py#L130-L140)及编码完成后差异不可用不影响结果的语义。

[`WorkspaceBinding`](../../app/domain/models.py#L285-L300) 仍是协议和日志共用的不可变身份数据。Worker 本地对象不跨进程，也不写入 SQLite。控制端、协议 v53、停止释放流程和初始化中断后的重试策略保持原样。实施时同步更新[架构导读](../architecture/roadmap.md#L13-L17)和[恢复走查](../feature-walkthroughs/recovery.md#合并后如何回收工作区)。

#### 取舍

- 将操作直接放到 `WorkspaceBinding` 会让共享数据模型依赖 Worker 本地目录、锁和 Skill 服务。保留这个数据模型，Worker 侧只增加一个操作类。
- 只将绑定和路径包装成返回值，仍会让每个调用方自行拼装操作参数。让 `Workspace` 负责操作，同时保留按次校验的成本，避免长期持有的对象误用已换代的目录。

### 003 管理类与单次分配操作分离（已实施）

- **决定**　已确认修订 002。执行器原先需要分别传递目标、目录、Skill 安装记录和快照，现在通过一个 [`Workspace`](../../app/worker/workspace/workspaces.py#L359-L418) 完成单目录操作。
- **落地**　[`RepositoryWorkspaces`](../../app/worker/workspace/workspaces.py#L295-L356) 统一管理位置和交接，`claim` 与 `open_existing` 都返回绑定到一次分配的对象。执行器只在调用 agent 或 VCS 时取路径。差异查询与 Git 身份配置在取得仓库锁后复核归属。ASK 在同一个对象上列出并链接选中的 Skill，选择期间固定的快照发生变化时拒绝链接。
- **边界**　[同代重开](../../tests/test_worker_workspaces.py#L360-L385)保留已有编辑，[换代](../../tests/test_worker_workspaces.py#L388-L441)后旧对象失效。协议、执行日志和控制端释放流程未变。初始化失败后空基线与非空目录并存的重试问题仍待单独处理，见[恢复走查](../feature-walkthroughs/recovery.md#合并后如何回收工作区)。

### 004 收拢 Skill 依赖（已实施）

`Workspace` 曾直接管理安装记录、快照路径和链接清理。沿用修订 002 的对外接口和归属检查，将这些规则集中到 [Skill 模块](../../app/worker/workspace/skill.py#L300-L342)。`SkillSnapshots` 负责共享快照的同步和回收，`WorkspaceSkills` 负责一次打开期间的选择及链接操作。[同一位置的两次选择](../feature-walkthroughs/workspace-skills.md)各自保留列出候选时的快照，较早的选择无法覆盖换版后的链接。

### 005 工作区管理统一注册库存，只交付可用的 Workspace（提议，待确认）

修订 002 统一了操作入口，但[连接层还在构造默认库存并找出默认位置](../../app/worker/transport/state.py#L180-L222)，[Runtime 仍遍历库存判断能否接单](../../app/worker/runtime.py#L330-L370)。[同代领取](../../app/worker/workspace/workspaces.py#L319-L350)可能在清理中断后仅凭目录非空就成功，[执行器还需补装常驻 Skill](../../app/worker/execution/executor.py#L207-L217)。本修订把判断能否交付工作区的责任交给 `RepositoryWorkspaces`。

#### 注册和使用分开

| 调用方 | 工作区管理提供什么 | 调用方保留什么职责 |
|---|---|---|
| 启动、重连、扩容 | `initialize()` 登记默认位置，`provision(repository)` 按配额登记仓库目录。`registration()` 从同一份清单生成默认 ID、仓库上限和库存条目。禁用执行时提供原有占位信息，不访问仓库目录 | 连接层组装协议消息、分页、发送，仍先上报位置再恢复执行。扩容部分成功时先上报已登记位置再返回结果 |
| Runtime 接单 | `validate_assignment(target, *, initial)` 只读核对仓库、位置、代次和 Flow。只有 INITIAL 可以接收更新代次。实际领取和打开时重新核对 | 核对 Job、令牌和重复接单，确认旧执行器已经退出。接单检查本身不分配目录、不清理 |
| INITIAL | `await claim(target, …) -> Workspace` 在目录、基线和常驻 Skill 准备完成后返回。未配置 Skill 来源也可成功 | 执行器提供凭据，成功后才调用 `state.bind_workspace(workspace.binding)`，无需再补装常驻 Skill |
| ASK、CODING、差异查询 | `open_existing(target) -> Workspace` 只打开已完成准备的精确绑定，不能创建、清理或补齐目录 | ASK 按任务选择可选 Skill，CODING 按本次凭据配置提交身份。差异不可用时保持原有错误语义 |

把[库存内部模型](../../app/worker/state/inventory.py#L13-L117)归入工作区包，仓库名校验供凭据模块共用。保留协议的 `WorkspaceInventory` 和 `WorkspaceBinding`。注册可以包含尚未分配的空目录，只有领取和打开会返回可操作的对象。SQLite 仍是唯一持久化依据，不增加第二份库存缓存。控制端分配、停止、释放和推进代次的职责不变。

#### 何时可用

新一代 INITIAL 先刷新 seed，成功后将“准备中”标记与完整绑定、空基线一起写入本地槽位。清理和对齐成功后记录基线，常驻 Skill 安装成功后再次核对绑定、目录和仓库，再清除标记并交付。等待首次 Skill 同步时不占用仓库锁，安装前在锁内复核归属。准备中的对象不能通过公开操作绕过检查。已交付的对象仍须在每次访问和等待锁后核对归属。

| 同一绑定的持久化记录 | INITIAL 重试 | 打开已有目录 |
|---|---|---|
| 准备中，基线为空 | 在旧执行退出且目录身份可核实后，重试清理和对齐。持续冲突仍报错 | 拒绝 |
| 准备中，基线已写入 | 只补完常驻 Skill 和最终验证，保留仓库内容 | 拒绝 |
| 已完成，基线存在 | 复核后直接复用，保留分支、编辑、可选链接和原快照 | 允许 |
| 历史记录没有准备标记，基线为空且目录非空 | 无法证明从未交付，报错并保留现场 | 拒绝 |

旧版本有基线且目录有效的绑定按已交付处理，无法从旧基线推断当时常驻 Skill 安装是否成功。历史空目录和已登记的未完成创建沿用受控重试，目录被替换、意外缺失或旧释放凭据仍有效时不能擅自接管。新标记只用于本地恢复，升级需覆盖旧记录读取和旧版对新增字段的兼容边界。

#### 验收示例

沿用第 5 代到第 6 代的本地仓库。旧目录有修改过的 `README.md`、普通未跟踪文件 `old.txt` 和忽略的 `.venv/keep`。让第一次清理在触碰文件前抛出一次 I/O 错误，重启 Worker 并恢复正常 I/O。完整副本和 Git worktree 都应满足下列结果。

```python
with pytest.raises(OSError):
    await pool.claim(target, base_branch="main", remote="origin", push_token=None)

restarted = RepositoryWorkspaces(root, "worker-a")
with pytest.raises(VcsVerificationError):
    restarted.open_existing(target)
workspace = await restarted.claim(target, base_branch="main", remote="origin", push_token=None)
assert workspace.binding == target and workspace.baseline == expected_revision
assert (workspace.path / "README.md").read_text() == "base\n"
assert not (workspace.path / "old.txt").exists()
assert (workspace.path / ".venv/keep").read_text() == "warm"

(workspace.path / "draft.txt").write_text("ongoing edit")
again = await restarted.claim(target, base_branch="main", remote="origin", push_token=None)
assert (again.path / "draft.txt").read_text() == "ongoing edit"
assert restarted.open_existing(target).baseline == expected_revision
```

补充验证首次 Skill 安装失败后重试不再清理仓库，成功返回时已能读取常驻目录。未知历史空基线保留草稿，已完成的绑定重连不重装 Skill。保留 [jj 缓存和冲突保护](../../tests/test_worker_workspaces.py#L600-L633)、[执行交接保护](../../tests/test_workspace_inventory.py#L568-L624)、[库存登记与并发更新](../../tests/test_workspace_inventory.py#L75-L195)及无执行能力、分页重连和扩容部分失败的注册行为。

**取舍**　目录非空只能证明有文件，基线为空也不能证明旧版本从未把目录交给执行器。显式记录未完成的准备能区分这两种情况，代价是增加本地持久化状态。分配给具体 Flow 前无法确定目标和基线，因此注册阶段只提供库存数据。保留两个操作入口，让只读打开始终没有清理权限。

### 006 通过完整绑定获取可用工作区（第 1 至 18 项已讨论，第 19 项待确认）

调用方只需提供这次分配的 `WorkspaceBinding`。工作区管理负责判断能否交付目录。以下接口和示例取代修订 005 中的注册、分配校验和双入口设计。修订 005 的历史数据保护和缓存保留规则继续适用。

#### 正常使用

Worker 获得根目录锁后初始化。控制端发出仓库扩容请求时，Worker 按配额补齐位置。即使只完成了部分扩容，通信层也能重新读取库存，先上报已登记的位置，再发送扩容结果。

```python
workspaces.initialize()
await workspaces.provision("owner/repo")
inventory = workspaces.inventory()
```

在一个已获授权的 INITIAL 任务中，执行器从接单日志取得完整绑定。成功返回后直接使用工作区，无需检查基线是否为空、调用校验方法或补装常驻 Skill。

```python
binding = state.workspace_target(assignment)
workspace = await workspaces.get(binding)
state.bind_workspace(workspace.binding)
```

后续 CODING 任务从自己的日志取得同一绑定。即使当前分支已有新提交，基线仍是这次分配初始化时检出的提交。查询没有修改的目录会得到零变更统计和空补丁。

```python
workspace = await workspaces.get(binding)
counts, patch = await workspace.diff()
```

#### 对外接口

| 所有者 | 接口 | 约定 |
|---|---|---|
| `RepositoryWorkspaces` | `initialize() -> None`、只读 `inference_path: Path` | 加载并核对本地库存，创建或核验默认推理目录。推理目录无需仓库绑定或基线 |
| `RepositoryWorkspaces` | `async provision(repository: str) -> None` | 幂等补齐空目录，不绑定 Flow，不下载仓库，保留已有位置 |
| `RepositoryWorkspaces` | `inventory() -> tuple[WorkspaceInventory, ...]` | 返回一次读取的完整只读快照，复用现有条目。通信层负责注册、分页和发送，不新增 `registration()` |
| `RepositoryWorkspaces` | `async get(binding: WorkspaceBinding) -> Workspace` | 唯一获取入口。归属、代次、交接和准备检查由内部完成，不公开 `validate_assignment()`、`claim()` 或 `open_existing()` |
| `Workspace` | 只读 `binding: WorkspaceBinding`、`path: Path`、`baseline: str` | 身份固定到一次分配。当前执行期间可直接使用，目录访问由内部保护，不公开 `verify()` |
| `Workspace` | `async diff(*, previous: bool = False) -> tuple[WorkspaceDiff, bytearray]` | 读取失败抛出异常。查询端仍返回 `workspace_unavailable`，编码完成后附带的差异读取失败不改变执行结果 |
| `Workspace` | `async configure_git_identity(bot_login: str, bot_user_id: int) -> None` | 由需要提交的编码任务单独调用，获取目录不会改写提交身份 |

**初始化权限。** [接单日志](../../app/worker/state/execution.py#L96-L111)把当前任务与绑定对应起来。只允许已启动且授权仍有效的 INITIAL 使用本次任务的基线分支和凭据初始化目录。权限只在该次调用的执行上下文中生效。即使并发差异查询携带相同绑定，也不能借用 INITIAL 的权限。ASK、CODING 和差异查询只能获得已完成准备的工作区。仅按 Flow ID 查询可能让迟到任务跟随 Flow 进入另一个目录。

**Skill 的归属。** Worker 共享的 `SkillService` 管理快照、安装记录和链接。通信层直接请求同步。工作区模块仅在初始化时调用它，复用前清理旧链接，仓库准备好后安装常驻项。ASK 由执行器通过服务列出候选并链接同一快照的选择，CODING 只读取已安装目录。工作区管理类不公开 `skills`，操作类不保留 Skill 方法。

#### 初始化中断与重试验收

常驻 Skill 安装正常返回才允许持久化整体初始化完成状态。未配置来源时正常跳过。安装记录[可能早于软链接写入](../../app/worker/workspace/skill.py#L478-L482)，不能用它推断安装已完成。沿用修订 005 的“准备中”标记与基线区分重试阶段，无需额外的 `skill_installed` 字段。

| 独立场景 | 预期结果 |
|---|---|
| 第 6 代清理第 5 代目录时首次 I/O 失败，重启后重试同一 INITIAL | 完整副本与 Git worktree 都重新完成清理和对齐。旧的已跟踪修改和普通未跟踪文件消失，保留无冲突的忽略缓存。持续冲突继续报错 |
| 基线已经落盘，安装记录已写入，创建软链接时中断 | 本次获取失败，普通任务拿不到工作区。同代 INITIAL 只重试常驻安装并完成最终检查，不重新清理或对齐仓库 |
| 常驻安装成功后、整体完成状态落盘前退出 | 重试安装可重复执行，不覆盖项目自有同名项。整体完成状态持久化后才能交付 |
| 已经交付，随后编辑文件、选择可选 Skill 或断线重连 | 同代再次获取保留基线、分支、编辑和原有链接，不重新安装。历史非空目录缺少基线且无法证明准备中断时保留现场并报错 |

#### 第 19 项建议沿用现有停止和释放职责

Runtime 负责执行授权、取消和等待旧执行器退出，包括等待异步验证结束。断线和发出取消请求都不能证明已经停止。[控制端](../../app/persistence/flows.py#L395-L428)核对停止回执及待结算任务，在同一事务中释放绑定并推进代次。工作区管理类不新增 `stop()`、`release()` 或公开清理入口。

验收时让旧执行器在收到取消后暂缓退出，再派发同一位置的新一代 INITIAL。[退出前必须拒绝交接](../../tests/test_workspace_inventory.py#L591-L622)。释放后原目录仍在，只有获授权的新一代 INITIAL 才准备该目录，旧对象不能操作新一代目录，相邻工作区不受影响。合并通知和会话归档继续独立处理。见[合并与复用测试](../../tests/test_archive_worker_recovery.py#L135-L193)。

### 007 按修订 006 交付已完成初始化的工作区

第 19 项沿用原有职责。Runtime 确认旧执行器退出，控制端负责停止确认、释放和推进代次。断线、取消请求和合并通知都不能单独允许目录交接。

已将库存模型移入工作区模块，通信层从只读快照注册库存。执行器和差异查询统一通过完整绑定取得工作区，只有当前 INITIAL 可启动或继续准备。[工作区管理](../architecture/roadmap.md)在仓库对齐和常驻 Skill 安装后分阶段持久化。清理失败后同代重试会再次对齐，基线已写入时只补装 Skill，已完成的目录保留编辑和原快照。共享服务负责安装和 ASK 选择，工作区对象仅提供该次分配的目录与版本控制操作。

[恢复说明](../feature-walkthroughs/recovery.md#合并后如何回收工作区)列出旧记录的兼容边界和回退限制。[安装中断示例](../feature-walkthroughs/workspace-skills.md)说明为何不能仅凭安装记录交付目录。

### 008 收拢接单、打开目录和结果查询

修订 007 后，Runtime 与初始化逻辑分别判断仓库和代次，编码结束后又从日志打开一次工作区。按修订 006 的完整绑定约定，派发消息统一生成 `WorkspaceBinding`，接单和初始化共用库存匹配规则。接单仍在写日志前检查位置和旧执行器，INITIAL 在仓库锁内按最新清单复核。

[执行器](../../app/worker/execution/executor.py#L176-L240)统一取得工作区并记录绑定，ASK 和 CODING 接收已准备好的对象。结果查询复用编码时取得的对象。独立差异请求仍按自身携带的绑定获取工作区。[交接与恢复说明](../feature-walkthroughs/recovery.md#合并后如何回收工作区)列出接单拒绝、差异读取和换代时的行为。对外接口和通信格式保持不变。

### 009 工作区直接承担单个位置的状态与操作

修订 008 仍让 Runtime 遍历上报库存，单个工作区的状态和操作分属两个类型。本次移除 `WorkspaceSlot` 和 `assigned_slot()`。[`RepositoryWorkspaces`](../architecture/roadmap.md) 直接管理 `Workspace` 集合，负责注册、查找、跨位置交接和持久化。`Workspace` 保存自身状态并准备目录。SQLite 键、序列化字段和通信格式保持兼容。

[接单示例](../../tests/test_workspace_inventory.py#L569-L604)中，未登记的位置和要求换代的 CODING 都会被拒绝，SQLite 中查不到新任务日志。合法的新一代 INITIAL 通过 `for_assignment` 取得已登记的位置，Runtime 只需确认其他执行器已经退出。此时接单日志记录新代次，库存尚未改变。发送 Started 后，执行器才通过 `await workspaces.get(binding)` 取得可用目录。这样接单不需要自行判断库存，也不会提前清理旧目录。见[交接与中断恢复](../feature-walkthroughs/recovery.md#合并后如何回收工作区)。

### 010 将初始化权限限定到一次工作区获取

修订 009 后，执行器仍需先用 `initial_checkout` 在工作区管理类中登记异步任务的初始化权限。该任务内的其他读取也会看到这份权限。这次移除登记和撤销步骤。已启动的 [INITIAL](../../app/worker/execution/executor.py#L223-L242) 在一次 `get` 调用中传入实时日志目标、分支、凭据和 Skill 服务。管理类在取得锁和完成异步准备后复核目标。ASK、CODING 和差异查询仍只传 `binding`。

[验收示例](../../tests/test_worker_workspaces.py#L579-L620)在 INITIAL 刷新仓库时，从子任务读取尚未就绪的目标，预期读取失败。同一异步任务嵌套读取另一个已就绪的工作区，预期成功。首次 Skill 同步期间，其他工作区仍能查询差异。详见[工作区恢复说明](../feature-walkthroughs/recovery.md#合并后如何回收工作区)。

### 011 删除独立库存模块，合并目录检查

修订 010 仍把 SQLite 记录组装成旧版清单，再逐条查找位置。现在 [RepositoryWorkspaces](../../app/worker/workspace/workspaces.py#L95-L140) 直接按 ID 管理工作区，检查位置和 Flow 绑定的唯一性。[Workspace](../../app/worker/workspace/workspace.py#L93-L111) 读取自身状态时检查路径。首次获取和后续访问共用[就绪检查](../../app/worker/workspace/workspaces.py#L295-L308)。只有[离线迁移脚本](../../scripts/migrate_worker_storage.py#L90-L109)解析旧版清单，现有 SQLite 键和通信格式保持不变。

[扩容中断示例](../../tests/test_workspace_provision.py#L166-L200)中，预留的位置在目录登记完成前既不上报，也不接受 INITIAL。[迁移示例](../../tests/test_worker_sqlite.py#L83-L110)中，推理目录与仓库位置重名、一个 Flow 绑定两个位置或路径与 ID 不符时，迁移会中止，原目录中不会出现半成品数据库。

在临时目录运行 `uv run pytest tests/test_worker_sqlite.py -k legacy_inventory_conflicts`，三种冲突均被拒绝。仅把 `RepositoryWorkspaces.index` 换成按 ID 构造字典的表达式，再跑相同样例，路径错配仍被拒绝，另外两种冲突却会写入数据库。因此保留集合校验。该对照只覆盖旧库存导入。

### 012 收回默认目录登记和 INITIAL 授权

[工作区管理类](../../app/worker/workspace/workspaces.py#L81-L136)直接读取默认目录的登记信息，和[离线迁移](../../scripts/migrate_worker_storage.py#L88-L111)共用字段校验，保留旧版 `slot_id` 兼容。默认目录不参与仓库分配。移除 `InferenceWorkspace` 和 `_Initialization` 后，[INITIAL](../../app/worker/workspace/workspaces.py#L335-L409) 只在本次调用中读取授权，刷新仓库后才写入绑定，仓库准备完成后再安装常驻 Skill。对外获取方式和 SQLite 格式不变。

在临时副本中运行 `uv run pytest tests/test_workspace_inventory.py tests/test_worker_workspaces.py -k 'resume_reserved_default or losing_authority'`。三个样例通过。仅去掉刷新后的授权复核，旧绑定便会在授权失效后被替换。仅允许创建默认目录时使用 `exist_ok=True` 并跳过同名检查，未登记的目录就会被接管。对照覆盖[默认目录创建中断和授权变化](../feature-walkthroughs/recovery.md#合并后如何回收工作区)，未模拟真实进程崩溃。

用 `e1df9ef1` 的默认目录模型与新读取逻辑对比 341 条 JSON 样例，覆盖 ID 格式、目录身份和额外字段。36 条差异都来自同时含 `workspace` 和 `slot_id` 的记录。旧模型读取 JSON 时会优先选取 `workspace`，即使两个值冲突。当前实现要求只出现一个字段，迁移和运行时遵循同一规则。
