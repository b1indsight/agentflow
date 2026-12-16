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
