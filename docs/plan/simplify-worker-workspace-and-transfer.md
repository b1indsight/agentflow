# 简化 Worker 工作区、Skill、VCS 与文件传输架构

**目标**

- 面向 Worker 维护者，消除工作区清单与实时句柄混用、Skill 多层透传、`workspace_diff` 混用 `anyio`、重复 `O_NOFOLLOW` 目录遍历以及跨包私有提示词导入，在不改变任何对外功能、协议与安全约束的前提下精简 `app/worker/workspace/`、`app/worker/transfer.py` 及提示词边界。
- 明确留在本次改动之外的部分：
  - 保留 [权限策略模块](../../app/worker/permissions.py) 及其 `FULL_ACCESS` 注入链路，作为未来受限沙箱的预留契约。
  - 保持本地 Worker SQLite 为 v9（包括既有的 `Workspace._legacy_record` / `decode_inference` 兼容读取），与 `executions` 死列清理一起在后续单次 v9→v10 升级中统一收口。
  - 其余两个独立重构单元已拆分为顺序依赖的子 Flow 并互链：
    - Flow #285（单元 A，依赖本 Flow #283 合并到 `main`）：执行与状态主链路精简及本地 Worker SQLite v10 升级。
    - Flow #286（单元 C，依赖 Flow #285 合并到 `main`）：Agent 驱动与历史子系统精简。

## 方案

### 验收示例

在已有 Worker 根目录与注册仓库槽位上，初始化（`INITIAL`）与只读查询（`CODING` / `worker.workspace_diff`）使用明确分开的入口，且返回独立于持久化清单的实时句柄：

```python
checkout = await workspaces.prepare(
    binding,
    current_target=lambda: state.workspace_target(assignment),
    base_branch="main",
    skills=skills,
)
readonly = workspaces.get(binding)
counts, patch = await readonly.diff(previous=False)

skill_dirs = skills.directories(readonly)
handle = await files.register_workspace("report.md", access)
console_handle = await files.register_console(local_path, "codex")
```

- 改造前 `RepositoryWorkspaces.get()` 用可选关键字参数同时承担只读查找和破坏性初始化，并在 `frozen=True` 的持久化 `Workspace` 记录上事后写 `_locate` / `_lock` 私有属性；`executor.py` 为读已链接 Skill 目录临时构造 `WorkspaceSkills`；`WorkerFileService.register()` 按联合类型运行时分支。改造后只读与初始化拆为 `get()` 与 `prepare()`，`Workspace` 保持纯持久化记录、`WorkspaceCheckout` 承担实时读写与锁保护，文件注册拆为 `register_workspace()` 与 `register_console()`。
- 关键边界与失败场景行为保持一致：
  - 槽位换代交接后，旧 `WorkspaceCheckout` 再次访问 `.path`、`.baseline`、`.diff()` 或 `.configure_git_identity()` 仍立即复核 SQLite 归属并抛出 `WorkspaceOwnershipError`（对照[工作区生命周期说明](workspace-lifecycle-and-cleanup.md)）。
  - `ASK` 期间若槽位固定快照被更新，`WorkspaceSkills.link_selected()` 仍拒绝链接并保持原工作区与回执一致（对照[工作区技能演练](../feature-walkthroughs/workspace-skills.md)）。
  - `workspace_diff` 不再依赖 `anyio`，统一通过 `asyncio` 与 `vcs._run` 执行子进程并在超时或取消时按进程组回收；8 秒超时、`MAX_WORKSPACE_DIFF_BYTES` 流式上限与不触碰真实 Git 索引 / jj `@` 的语义保持不变。
  - `transfer.py`、`artifacts.py`、`workspaces.py` 与 `history_file.py` 共用同一份 `O_NOFOLLOW` 锚定目录描述符遍历，`artifacts.remove()` 继续强制校验同挂载设备（`st_dev`）、`ctime_ns`/`atime_ns` 与 `st_nlink == 1`。
  - 仓库 [包依赖边界测试](../../tests/test_boundaries.py) 保持全部通过，`app/worker/workspace/` 不再存在 `anyio` 或提示词模块，`app/worker/agents/` 不再依赖 `app/worker/workspace/prompts.py`，`app/contracts/turn_content.py` 不引入任何 `app.worker` 依赖。

### 跨模块接口与行为

核心公开边界调整示意如下：

```python
# app/worker/workspace/workspaces.py（删除 app/worker/workspace/workspace.py）
class Workspace(BaseModel): ...          # 纯持久化清单模型，无 PrivateAttr 回调与实时 IO 方法
class WorkspaceCheckout:                 # 实时工作区句柄，每次操作复核 SQLite 归属与仓库锁
    @property
    def binding(self) -> WorkspaceBinding: ...
    @property
    def path(self) -> Path: ...
    @property
    def baseline(self) -> str: ...
    async def diff(self, *, previous: bool = False, delivered: str | None = None) -> tuple[WorkspaceDiff, bytearray]: ...
    async def configure_git_identity(self, bot_login: str, bot_user_id: int) -> None: ...

class RepositoryWorkspaces:
    def registered_paths(self) -> Iterator[Path]: ...
    def get(self, binding: WorkspaceBinding) -> WorkspaceCheckout: ...
    async def prepare(
        self, binding: WorkspaceBinding, *, current_target: Callable[[], WorkspaceBinding],
        base_branch: str, base_sha: str | None = None, remote: str = "origin",
        push_token: PushCapability | None = None, skills: SkillService,
    ) -> WorkspaceCheckout: ...

# app/worker/workspace/vcs.py
def git_args(*args: str, allow_credentials: bool = False) -> tuple[str, ...]: ...
async def git_dir(repo_path: Path, *, stage: str = "workspace") -> Path: ...
async def head_snapshot(repo_path: Path, *, stage: str = "workspace") -> tuple[str | None, str | None]: ...
async def prepare_checkout(kind: Literal["copy", "worktree"], path: Path, seed: Path, revision: str, *, discard: Callable[[], Awaitable[None]]) -> None: ...
@contextmanager
def open_directory(root: Path, path: Path, *, create: bool = False, identity: tuple[int, int] | None = None, same_device: bool = False) -> Iterator[int]: ...

# app/worker/workspace/skill.py
class SkillService:
    def directories(self, workspace: WorkspaceCheckout) -> tuple[Path, ...]: ...

# app/worker/transfer.py
class WorkerFileService:
    async def register_workspace(self, source: str, access: WorkspaceAccess) -> str: ...
    async def register_console(self, source: Path | dict[str, JsonValue], backend: str) -> str: ...
```

- **工作区清单与实时句柄（[workspaces.py](../../app/worker/workspace/workspaces.py)、[vcs.py](../../app/worker/workspace/vcs.py)）**：
  - 删除 [workspace.py](../../app/worker/workspace/workspace.py)，将 `Workspace` 与 `WorkspaceOwnershipError` 收拢至 [workspaces.py](../../app/worker/workspace/workspaces.py)，分离持久化清单 `Workspace` 与实时句柄 `WorkspaceCheckout`，彻底移除 `PrivateAttr` 事后回调注入。
  - 将 `Workspace._prepare` 与 `_verify_worktree` 迁入 [vcs.py](../../app/worker/workspace/vcs.py) 的 `prepare_checkout`，与 `ensure_seed`、`clean_repository`、`align_repository`、`worktree_registered` 同处一处；移除 `RepositoryWorkspaces._initialize` 中在锁内无 `await` 间隔的重复 `_owned` / `_directory` / `require_repository` 重载。
  - 拆分只读 `get(binding)` 与变更 `prepare(...)`，同步更新 [executor.py](../../app/worker/execution/executor.py) 与 [business.py](../../app/worker/transport/business.py) 的调用点。
- **VCS 与工作区 Diff（[vcs.py](../../app/worker/workspace/vcs.py)、[workspace_diff.py](../../app/worker/workspace/workspace_diff.py)）**：
  - 用 `asyncio` 与 `vcs._run` 替换 [workspace_diff.py](../../app/worker/workspace/workspace_diff.py) 中的全部 `anyio` 子进程/线程调用，移除 `app/worker/workspace/` 对 `anyio` 的依赖以及调用方针对 `subprocess.CalledProcessError` 的分支。
  - 统一 `git_args(..., allow_credentials=...)`（涵盖 `ensure_seed`、`merge_conflict` 与 `skill.clone_skills`，补齐 `clone_skills` 缺失的 `core.fsmonitor=false` 与 `protocol.ext.allow=never`）、统一 `git_dir` / `head_snapshot`（消除 `executor.py` 对私有 `vcs._required_stdout` 的导入）、删除无引用异常子类 `PendingLocalWork`、消除 `verify_revision_outcome` 与 `verify_vcs_outcome` 的重复后端分发。
- **Skill 链接管理（[skill.py](../../app/worker/workspace/skill.py)）**：
  - 将 5 个零生产外部调用的自由函数（`clear_skill_links`、`skill_link_dirs`、`link_always_on_skills`、`list_optional_skills`、`link_selected_skills`）收拢为 `SkillLinks` 的方法，消除重复的 `.agents/skills` 软链检查并将 `clear` / `install_always_on` 的多次 SQLite 写入合并为单事务。
  - 在 `SkillService` 增加 `directories(workspace)` 供 [executor.py](../../app/worker/execution/executor.py) 直接调用，`WorkspaceSkills` 仅负责单轮 `ASK` 的快照固定校验；`SkillService.for_pool` 改为调用 `RepositoryWorkspaces.registered_paths()` 公开方法，不再访问私有 `_registered_paths`。
- **文件传输与防符号链接目录遍历（[transfer.py](../../app/worker/transfer.py)、[artifacts.py](../../app/worker/workspace/artifacts.py)、[runtime.py](../../app/worker/runtime.py)）**：
  - 由 [vcs.py](../../app/worker/workspace/vcs.py) 导出统一的 `open_directory` 上下文管理器，供 [transfer.py](../../app/worker/transfer.py)、[artifacts.py](../../app/worker/workspace/artifacts.py)、[workspaces.py](../../app/worker/workspace/workspaces.py) 与 `agents/history_file.py` 复用。
  - 将 `WorkerFileService.register()` 拆分为 `register_workspace()` 与 `register_console()`，把透传包装 `WorkerFileService.share()` 内联至 [runtime.py](../../app/worker/runtime.py) 的 `_transfer_file`，删除只写不读的 `RegisteredFile.size_bytes`（保持 `extra="ignore"` 兼容既有 SQLite 记录）。保留 [permissions.py](../../app/worker/permissions.py) 及其在 `transfer.py` 中的既有调用不变。
- **CDATA 封包与编码提示词归属（[turn_content.py](../../app/contracts/turn_content.py)、`app/worker/execution/prompts.py`）**：
  - 将纯字符串 CDATA 辅助函数（`revision_markdown_parts`、`history_text`、`add_backend_instructions`）迁入 [turn_content.py](../../app/contracts/turn_content.py)，消除 [prompts.py](../../app/worker/workspace/prompts.py) 对 `turn_content` 的 5 个 `_` 私有符号导入，同时断开所有 `agents/* → workspace.prompts` 依赖。
  - 将工作区与编码提示词组装（`build_initial_prompt`、`build_resume_prompt`、`build_initial_correction_prompt`、`vcs.agent_guidance` 以及 [executor.py](../../app/worker/execution/executor.py) 内联编码提示词模板）统一收归 `app/worker/execution/prompts.py`，删除 [prompts.py](../../app/worker/workspace/prompts.py)。
- **兼容与迁移边界**：
  - 不修改跨进程协议与 SQLite 版本（保持 v9）；历史 `backend == "workspace"` 文件句柄读取与旧版 `Workspace._legacy_record` / `decode_inference` 兼容暂留至 Flow #285 的 SQLite v10 升级一并处理。
  - 实施时同步更新[模块职责](../architecture/components.md)、[模块依赖方向](../architecture/import-direction-audit.md)、[工作区存储](../architecture/worker-storage.md)与[工作区技能演练](../feature-walkthroughs/workspace-skills.md)。

### 否决方案与取舍

- **删除 `app/worker/permissions.py`**：虽然其中网络策略当前无生产调用，但用户已明确要求保留作为未来受限沙箱的预留契约，因此不在本次及后续 PR 中移除。
- **在本 PR 顺带升级 SQLite 到 v10 以移除 `Workspace._legacy_record`**：会导致单元 B（v9→v10）与单元 A（v10→v11）连续两次升级数据库结构并扩大本 PR 的跨包影响面；留待 Flow #285 一次性完成 v9→v10 升级更干净。
- **保留单类 `Workspace` + `PrivateAttr` 回调**：虽可少改测试中的 monkeypatch 路径，但会继续让不可变持久化记录隐式持有运行时回调和锁；拆为 `Workspace` 与 `WorkspaceCheckout` 代价很小，且彻底消除“未就绪对象”状态。
- **完全删除 `WorkspaceSkills`**：`ASK` 轮次需要在列举候选与链接结果之间固定同一快照 SHA，保留极薄的 `WorkspaceSkills` 作用域可防止把单轮状态泄漏到共享的 `SkillService`。
