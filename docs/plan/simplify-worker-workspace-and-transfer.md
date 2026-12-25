# 简化 Worker 工作区、Skill、VCS、文件传输与提示词边界

**目标**

让调用方能从接口区分读取与初始化、持久化记录与实时操作、工作区文件与后端附件。保持用户可见行为、跨进程协议、权限检查和目录隔离不变。

本方案是从 `main` 开始的第一个独立单元。按控制台路由依次追踪，前一单元合并到 `main` 后启动下一单元。

| 单元 | Flow | 范围 |
| --- | --- | --- |
| B | Flow #287（`#flow/287/conversation`） | 工作区和传输边界，沿用 #410 的 SQLite v10 |
| [A](worker-execution-state-and-sqlite-v10.md) | Flow #288（`#flow/288/conversation`） | 执行与状态主链路，清理 `executions` 死列并规范化 `kv` |
| [C](simplify-worker-agents-and-history.md) | Flow #289（`#flow/289/conversation`） | Agent 驱动与历史子系统 |

保留 [权限策略模块](../../app/worker/permissions.py) 和 `permissions=FULL_ACCESS` 注入链路，供未来沙箱使用。

## 方案

### 验收示例

假设已启动的 INITIAL 持有当前绑定，目标仓库含可读的 `report.md`，`access` 对应该绑定，`local_path` 是允许访问的本地附件。初始化（`INITIAL`）与只读查询（`CODING` / `worker.workspace_diff`）使用明确分开的入口，且返回独立于持久化清单的实时句柄：

```python
checkout = await workspaces.prepare(
    binding,
    current_target=lambda: state.workspace_target(assignment),
    base_branch="main",
    skills=skills,
)
readonly = workspaces.get(binding)
assert readonly.baseline == checkout.baseline
counts, patch = await readonly.diff(previous=False)

skill_dirs = skills.directories(readonly)
handle = await files.register_workspace("report.md", access)
console_handle = await files.register_console(local_path, "codex")
```

- 改造前 `RepositoryWorkspaces.get()` 用可选关键字参数同时承担只读查找和破坏性初始化，并在 `frozen=True` 的持久化 `Workspace` 记录上事后写 `_locate` / `_lock` 私有属性。`executor.py` 为读已链接 Skill 目录临时构造 `WorkspaceSkills`。`WorkerFileService.register()` 按联合类型运行时分支。改造后只读与初始化拆为 `get()` 与 `prepare()`，`Workspace` 保持纯持久化记录、`WorkspaceCheckout` 承担实时读写与锁保护，文件注册拆为 `register_workspace()` 与 `register_console()`。
- 预期两个句柄指向同一就绪目录。只读查询不刷新种子、不重装 Skill、不清理未提交修改。目录列表只包含有效的已托管链接。两个文件句柄分别按绑定和后端读取，失败仍返回原错误。
- 关键边界与失败场景行为保持一致：
  - 首次抓取失败时旧分配仍可用。若基线已保存而常驻 Skill 安装中断，`get` 拒绝半成品，同代授权重试从安装继续。已就绪的同代重试保留本地修改。
  - 修订正文含 `]]>` 和 Markdown 文件链接时，跨 CDATA 分段的字符和链接位置仍能还原。后端追加指令后，历史仍只展示原先可见的正文。
  - 槽位换代交接后，旧 `WorkspaceCheckout` 再次访问 `.path`、`.baseline`、`.diff()` 或 `.configure_git_identity()` 仍立即复核 SQLite 归属并抛出 `WorkspaceOwnershipError`（对照[工作区生命周期说明](workspace-lifecycle-and-cleanup.md)）。
  - `ASK` 期间若槽位固定快照被更新，`WorkspaceSkills.link_selected()` 仍拒绝链接并保持原工作区与回执一致（对照[工作区技能演练](../feature-walkthroughs/workspace-skills.md)）。
  - `workspace_diff` 不再依赖 `anyio`，统一通过 `asyncio` 与 `vcs._run` 执行子进程并在超时或取消时按进程组回收。8 秒超时、`MAX_WORKSPACE_DIFF_BYTES` 流式上限与不触碰真实 Git 索引 / jj `@` 的语义保持不变。
  - `transfer.py`、`artifacts.py`、`workspaces.py` 与 `history_file.py` 共用同一份 `O_NOFOLLOW` 锚定目录描述符遍历，`artifacts.remove()` 继续强制校验同挂载设备（`st_dev`）、`ctime_ns`/`atime_ns` 与 `st_nlink == 1`。
  - 仓库 [包依赖边界测试](../../tests/test_boundaries.py) 保持全部通过，`app/worker/workspace/` 不再存在 `anyio` 或提示词模块，`app/worker/agents/` 不再依赖 `app/worker/workspace/prompts.py`，`app/contracts/turn_content.py` 不引入任何 `app.worker` 依赖。

### 跨模块接口与行为

核心公开边界调整示意如下：

```python
# app/worker/workspace/workspaces.py
class Workspace(BaseModel): ...          # Persistent inventory only
class WorkspaceCheckout:                 # Live checkout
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
async def head_snapshot(repo_path: Path, *, check_git: bool = True, check_jj: bool = True) -> tuple[str | None, str | None]: ...
async def prepare_checkout(kind: Literal["copy", "worktree"], path: Path, seed: Path, revision: str) -> None: ...

# app/worker/workspace/filesystem.py
@contextmanager
def open_directory(root: Path | int, path: Path, *, create: bool = False, identity: tuple[int, int] | None = None, same_device: bool = False) -> Iterator[int]: ...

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
  - 首次复制由工作区池负责，只有复制失败或取消时才复核归属并回滚未完成的目录。已有目录清理或对齐失败时保留目录。将仓库对齐与 worktree 校验迁入 [vcs.py](../../app/worker/workspace/vcs.py) 的 `prepare_checkout`，与 `ensure_seed`、`clean_repository`、`align_repository`、`worktree_registered` 同处一处。移除 `RepositoryWorkspaces._initialize` 中在锁内无 `await` 间隔的重复 `_owned` / `_directory` / `require_repository` 重载。
  - 拆分只读 `get(binding)` 与变更 `prepare(...)`，只有已启动的 INITIAL 可传入实时日志目标。仓库锁内核对目标，抓取成功后才写准备标记，旧代清理完成后落基线。等待 Skill 快照时释放仓库锁，重新取锁后复核目标、归属、目录身份和仓库，再安装并清除准备标记。路径和基线每次从池复核绑定及原基线，Diff 与身份配置先取得仓库锁再复核。同步更新 [executor.py](../../app/worker/execution/executor.py) 与 [business.py](../../app/worker/transport/business.py) 的调用点。
- **VCS 与工作区 Diff（[vcs.py](../../app/worker/workspace/vcs.py)、[workspace_diff.py](../../app/worker/workspace/workspace_diff.py)）**：
  - 用 `asyncio` 与 `vcs._run` 替换 [workspace_diff.py](../../app/worker/workspace/workspace_diff.py) 中的全部 `anyio` 子进程/线程调用，移除 `app/worker/workspace/` 对 `anyio` 的依赖以及调用方针对 `subprocess.CalledProcessError` 的分支。
  - 短命令用 `_run` 检查退出码并映射为现有 VCS 错误。最终 Diff 用 asyncio 子进程按块读取原始字节，避免 `communicate()` 全量缓冲。预览超限即失败，交付统计只计数、返回空补丁。超限、取消或超时均终止并等待回收，取消继续向上传播。
  - 统一 `git_args(..., allow_credentials=...)`（涵盖 `ensure_seed`、`merge_conflict` 与 `skill.clone_skills`，补齐 `clone_skills` 缺失的 `core.fsmonitor=false` 与 `protocol.ext.allow=never`）、统一 `git_dir` / `head_snapshot`（消除 `executor.py` 对私有 `vcs._required_stdout` 的导入）、删除无引用异常子类 `PendingLocalWork`、消除 `verify_revision_outcome` 与 `verify_vcs_outcome` 的重复后端分发。
- **Skill 链接管理（[skill.py](../../app/worker/workspace/skill.py)）**：
  - 将仅在模块内部使用的 5 个函数（`clear_skill_links`、`skill_link_dirs`、`link_always_on_skills`、`list_optional_skills`、`link_selected_skills`）收拢为 `SkillLinks` 的方法，消除重复的 `.agents/skills` 软链检查。清理完成后在一个事务内删除回执和固定记录。新槽位安装时一次提交回执和固定记录。替换时保留旧回执，直到磁盘更新完成才移除过期项。文件系统不随 SQLite 回滚，保留中断修复路径，只删除与回执匹配的链接，保留项目自有文件。
  - 在 `SkillService` 增加 `directories(workspace)` 供 [executor.py](../../app/worker/execution/executor.py) 直接调用，`WorkspaceSkills` 仅负责单轮 `ASK` 的快照固定校验。`SkillService.for_pool` 改为调用 `RepositoryWorkspaces.registered_paths()` 公开方法，不再访问私有 `_registered_paths`。
- **文件传输与防符号链接目录遍历（[transfer.py](../../app/worker/transfer.py)、[artifacts.py](../../app/worker/workspace/artifacts.py)、[runtime.py](../../app/worker/runtime.py)）**：
  - 由 [filesystem.py](../../app/worker/workspace/filesystem.py) 导出统一的 `open_directory` 上下文管理器，供 [transfer.py](../../app/worker/transfer.py)、[artifacts.py](../../app/worker/workspace/artifacts.py)、[workspaces.py](../../app/worker/workspace/workspaces.py) 与 `agents/history_file.py` 复用。逐段相对已打开的目录描述符访问，拒绝越界、符号链接和身份不符，按调用方要求限制设备或创建目录，异常时关闭描述符。保留各入口的叶文件校验和错误映射。
  - 将 `WorkerFileService.register()` 拆分为 `register_workspace()` 与 `register_console()`，把透传包装 `WorkerFileService.share()` 内联至 [runtime.py](../../app/worker/runtime.py) 的 `_transfer_file`，仍在请求 Controller 授权前检查 `access.active()`。分享权限仍由 Controller 决定。保留传输响应中的大小，仅删除只写不读的 `RegisteredFile.size_bytes`（保持 `extra="ignore"` 兼容既有 SQLite 记录）。保留 [permissions.py](../../app/worker/permissions.py) 及其在 `transfer.py` 中的既有调用不变。
- **CDATA 封包与编码提示词归属（[turn_content.py](../../app/contracts/turn_content.py)、`app/worker/execution/prompts.py`）**：
  - 将纯字符串 CDATA 辅助函数（`revision_markdown_parts`、`history_text`、`add_backend_instructions`）迁入 [turn_content.py](../../app/contracts/turn_content.py)，消除 [prompts.py](../../app/worker/workspace/prompts.py) 对 `turn_content` 的 5 个 `_` 私有符号导入，同时断开所有 `agents/* → workspace.prompts` 依赖。
  - 将工作区与编码提示词组装（`build_initial_prompt`、`build_resume_prompt`、`build_initial_correction_prompt`、`vcs.agent_guidance` 以及 [executor.py](../../app/worker/execution/executor.py) 内联编码提示词模板）统一收归 `app/worker/execution/prompts.py`，删除 [prompts.py](../../app/worker/workspace/prompts.py)。
- **兼容与迁移边界**：
  - 不修改跨进程协议与 SQLite 版本（沿用 #410 的 v10）。历史 `backend == "workspace"` 文件句柄读取与旧版 `Workspace._legacy_record` / `decode_inference` 兼容读取继续可用。
  - 实施时同步更新[模块职责](../architecture/components.md)、[模块依赖方向](../architecture/import-direction-audit.md)、[工作区存储](../architecture/worker-storage.md)与[工作区技能演练](../feature-walkthroughs/workspace-skills.md)。

### 否决方案与取舍

- **删除 `app/worker/permissions.py`**：删除会切断未来沙箱需要的权限注入链路。
- **在本 PR 顺带升级 SQLite 以移除 `Workspace._legacy_record`**：会把存储迁移拆到两个单元，增加升级与回滚成本。单元 B 继续承担旧记录读取成本，单元 A 统一处理后续存储变更。
- **保留单类 `Workspace` + `PrivateAttr` 回调**：虽可少改测试中的 monkeypatch 路径，但会继续让不可变持久化记录隐式持有运行时回调和锁。拆为 `Workspace` 与 `WorkspaceCheckout` 代价很小，且让只有就绪的工作区才能取得实时句柄。
- **完全删除 `WorkspaceSkills`**：`ASK` 轮次需要在列举候选与链接结果之间固定同一快照 SHA，保留极薄的 `WorkspaceSkills` 作用域可防止把单轮状态泄漏到共享的 `SkillService`。
