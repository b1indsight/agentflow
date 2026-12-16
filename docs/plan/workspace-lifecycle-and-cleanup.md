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
- ASK、CODING 只打开精确匹配的已有目录。即使同一 Flow 已经移到另一个位置，旧任务也无法跟过去。仓库、Flow、位置或代次任一不符时，拒绝交付路径，不启动 agent，不刷新 seed 或改写清单。参见[位置变更](../../tests/test_workspace_inventory.py#L98-L119)。
- 旧执行器仍在取消或退出情况不明时，Runtime 拒绝交接。编码验证过程中分配失效时，执行器不得继续纠错或接受成功结果。参见[交接保护](../../tests/test_workspace_handoff.py#L26-L81)和[验证期间失去授权](../../tests/test_worker_executor.py#L345-L377)。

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

完整副本和 worktree 都要覆盖同代重开和换代拒绝。旧对象取路径、读基线和修改 Skill 链接也应失败，新目录的 Git 配置、Skill 和相邻位置不变。保留[执行交接保护](../../tests/test_workspace_handoff.py#L26-L81)及[迟到任务拒绝](../../tests/test_worker_executor.py#L588-L613)。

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
