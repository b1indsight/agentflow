# 简化 Worker 工作区、VCS、文件传输与自更新

**目标**

在第二轮 Worker 架构简化单元 1（[Flow #293 方案](simplify-worker-runtime-transport-execution.md)，已通过 PR #418 合入 `refactor/further-simplify-worker`）的基础上，本单元面向维护者与评审者进一步收口 `app/worker/workspace/`、`app/worker/transfer.py`、`app/worker/self_update.py` 与 `app/releases.py` 中的职责混杂、跨模块私有导入、重复外部命令/裸仓封装及冗余本地读写。本单元不改变任何对外功能、跨进程协议、SQLite v11 表结构、错误语义与安全防线。

第二轮按子域顺序拆分为三个独立交付单元，一单元对应一份方案、一个书签与一个合并回 `refactor/further-simplify-worker` 的 PR：

| 单元 | Flow | 状态 | 书签 / 范围 |
| --- | --- | --- | --- |
| [单元 1](simplify-worker-runtime-transport-execution.md) | Flow #293 | 已合入（PR #418） | `refactor/simplify-worker-runtime-core`：运行时、传输连接、执行编排、本地状态主链路与 `async_utils.shield_join` |
| **单元 2（本 PR）** | Flow #294 | 当前计划 | `refactor/simplify-worker-workspace-vcs-files`：工作区、VCS、文件服务与自更新（拆解 `vcs.py`、消除跨模块私有导入、统一命令/孤立裸仓、精简 `provision()`/`prepare()`/`skill._prune`、迁出 `write_images`、收口 `transfer.py` 与 `self_update.py`） |
| 单元 3（后续 PR） | Flow #295 | 待启动 | Agent 驱动与历史子系统（Amp 单遍流解析、`amp/history.py` 拆解、`CliCodingAgent` 统一执行信封、`codex/converter.py` 拆离实时与回放、统一历史脱敏与空 span 短路） |

**前后置与排除边界**：

- **前置基线**：基于已包含单元 1 的 `refactor/further-simplify-worker`，直接复用单元 1 提供的零内部依赖叶子模块 [`app/worker/async_utils.py`](../../app/worker/async_utils.py)（`shield_join`）。
- **显式排除**：不包含单元 3（`app/worker/agents/` 驱动与历史子系统重构），仅将 `write_images()` 迁入 [`app/worker/agents/base.py`](../../app/worker/agents/base.py) 并更新 `agents/{agy,amp,codex}` 对应导入；不修改 `app/contracts/`、`app/communication/`、`app/controler/` 或 SQLite 表结构。
- **严格保留**：
  - [`app/worker/permissions.py`](../../app/worker/permissions.py) 及 `permissions=FULL_ACCESS` 注入链路；
  - [`app/worker/workspace/artifacts.py`](../../app/worker/workspace/artifacts.py) 的产物优先级、忽略文件复核、`open_directory` 逐级无跟随打开与 inode/ctime/atime/`st_nlink == 1` 校验；
  - [`app/worker/workspace/git_identity.py`](../../app/worker/workspace/git_identity.py) 在 `configure_git_identity` 中读取原始 Git 全局配置（`inherited_agent_environment`）与 `disables_amp_coauthor` 不继承父仓库配置的语义；
  - [`app/worker/workspace/skill.py`](../../app/worker/workspace/skill.py) 中 `SkillLinks._replace` 三段崩溃恢复事务与 `WorkspaceSkills` 单轮 ASK 快照固定；
  - [`app/worker/transfer.py`](../../app/worker/transfer.py) 的 `backend == "workspace"` 历史只读兼容，以及全部不可信入口的 `O_NOFOLLOW`、`O_NONBLOCK`、`st_nlink == 1`、`st_dev` 与目录身份校验；
  - [`app/worker/self_update.py`](../../app/worker/self_update.py) 全部 PEP 610、`RECORD` SHA-256、目录/文件属主权限、入口脚本校验、环境过滤与凭据隔离；
  - [`tests/test_boundaries.py`](../../tests/test_boundaries.py) 全部包边界与运行时无环约束（并新增禁止 `worker/workspace` 导入 `app.contracts.input_images`）。

## 方案

### 验收示例

假设 Worker 已在共置 `jj + git` 仓库上完成一次推送交付，同时池中已有 1 个就绪未绑定工作区槽位，需要按配额 `target_count=2` 补齐槽位并执行一次 `prepare()`，并在只读文件传输与自更新校验中核验现有环境：

```python
from app.worker.workspace import checkout, vcs, vcs_cmd
from app.worker.workspace.workspaces import RepositoryWorkspaces

# 1. Colocated jj+git delivery verification queries remote ref once per (remote_url, branch).
ls_remote_calls = 0
outcome = await vcs.verify_pushed_outcome(colocated_context)
assert outcome.commit_sha == outcome.remote_sha
assert ls_remote_calls == 1

# 2. Provisioning an existing ready unbound slot + 1 new slot avoids double _load() and no-op writes.
await pool.provision("owner/repo", target_count=2)
assert sqlite_loads == 1
assert sqlite_writes_for_existing_ready_slot == 0

# 3. Copy checkout preparation validates repo cleanliness once inside the repository lock,
#    while standalone align_repository still validates both seed and repo.
await checkout.prepare_checkout("copy", copy_path, seed_path, target_sha)
assert idle_checks_on_copy == 1
```

- **改造前**：
  - [`app/worker/workspace/vcs.py`](../../app/worker/workspace/vcs.py)（783 行）同时承担底层子进程/隔离环境、种子与检出操作、上下文与结果验证、冲突分析与产物忽略扫描；`workspace_diff.py`、`skill.py` 与 `git_identity.py` 共存在 8 处对其私有符号（`_run`、`_required_stdout`、`_vcs_environment`、`_kill_group`）的跨模块导入。
  - `merge_conflict` 缺少 `git init --bare --template=`，`workspace_diff` 缺少 `GIT_ALTERNATE_OBJECT_DIRECTORIES` 的 C-quoting；`jj log` 拼接散落在 10 余处；共置 `jj + git` 仓库在 `verify_pushed_outcome` 中对同一 `(remote_url, branch)` 执行两次 `git ls-remote`；`prepare_checkout("copy", ...)` 在同一锁内背靠背调用两次 `require_idle_repository(path)`。
  - `filesystem.py:filesystem_operation` 与 `vcs._kill_group` 各自手写不可中断 `asyncio.shield` 循环，未复用单元 1 的 `shield_join`。
  - `RepositoryWorkspaces.provision()` 连续两次 `_load()`，用混杂三种职责的 `index == len(registered)` 循环遍历并对已就绪未绑定槽位重复执行空写 SQLite 事务；`prepare()` 在零 `await` 同步路径上重复调用 `self.get(binding)` 再次全量读库。
  - `SkillService._prune()` 为 `latest`、`version` 与 `skill/pin/*` 打开三次 SQLite 事务；`SkillLinks.entries()` 未统一将非法回执转为 `VcsVerificationError`；`credentials.py` 持有仅由 `agents/{agy,amp,codex}` 调用的 `write_images()`，使 `worker/workspace` 无关依赖 `app.contracts.input_images`。
  - `transfer.py` 在每次 `_check_console` 调用时重建私有集合与策略对象，在 `_register_console` 中对已覆盖 `resolve()` 的路径重复执行第二次 `_check_console(resolved)`，并对 `_publish` 内部 `uuid4().hex` 生成路径执行形式化写策略检查。
  - `self_update.py` 重复定义仓库路径和 2 MiB 有界 GitHub 流式 GET，`installed_package()` 过长且在校验 `RECORD` 全部文件时反复对相同父目录执行 `lstat()`。
- **预期结果**：
  - `vcs.py` 拆分为严格单向的三层模块：`vcs_cmd.py` ← `checkout.py` / `vcs.py` / `workspace_diff.py` / `skill.py` / `git_identity.py`，8 处跨模块私有导入清零；`isolated_bare_repo` 统一同时启用 `--template=` 与 `GIT_ALTERNATE_OBJECT_DIRECTORIES` JSON/C-quoting；`verify_pushed_outcome` 在共置仓库同远端分支下仅执行 1 次 `git ls-remote`；`prepare_checkout("copy", ...)` 消除对 `path` 的重复空闲检查，独立 `align_repository` 仍检查 `seed` 与 `repo` 两端。
  - `filesystem_operation` 与 `kill_process_group` 复用 `shield_join`，在反复取消冲击下仍完成线程/进程组收尾再传播 `CancelledError`。
  - `RepositoryWorkspaces.provision()` 仅执行 1 次 `_load()`、跳过已就绪未绑定槽位的空写事务；`prepare()` 消除零 `await` 重复 `self.get(binding)` 重读，同时保留 `WorkspaceCheckout` 每次属性与方法访问的归属校验及全部 `await` 后校验。
  - `SkillService._prune()` 合并为单 SQLite 事务；`SkillLinks.entries()` 对损坏回执统一抛出 `VcsVerificationError("bootstrap", ...)`；`write_images()` 迁入 `app/worker/agents/base.py`，`worker/workspace` 与 `app.contracts.input_images` 彻底解耦。
  - `transfer.py` 使用模块级常量与策略对象，去除冗余检查而不放松任何外部路径、符号链接或 inode 校验；`self_update.py` 复用 `releases.REPOSITORY` 与 `releases.fetch_github_json()`，拆分后的 `installed_package()` 通过单次调用内局部目录集合缓存已验父目录 `lstat()`，保持原有更新、故障隔离与安全断言不变（对照[首次交付演练](../feature-walkthroughs/first-delivery.md)、[工作区技能演练](../feature-walkthroughs/workspace-skills.md)、[恢复演练](../feature-walkthroughs/recovery.md)与[Worker 自更新契约](../deployment/worker-update.md)）。
  - 关键边界与失败场景行为保持一致：
    - 非共置 `jj` 仓库、`git` 与 `jj` 远端 URL 不同的仓库、以及其中一个后端失败时的错误汇总与远端复核语义不变；
    - 路径含冒号/引号或特殊字符的仓库对象目录经 `isolated_bare_repo` 统一 C-quoting 后在 `workspace_diff` 与 `merge_conflict` 中均正常可读；
    - `provision()` 在 `mkdir` 失败时仍预先持久化未物化槽位 ID，确保重试复用原槽位而非消耗额外配额；
    - `SkillLinks._replace` 在中途崩溃重启后仍可按原有三段事务清理旧链接与 `.gitignore`；
    - `transfer.py` 对 `backend == "workspace"` 旧句柄、符号链接逃逸指向 Worker 私有目录、`st_nlink > 1` 硬链接及替换文件均维持原有 `FileFailure` 映射；
    - `self_update.py` 对符号链接、属主不符、组/全局可写、未记录文件、修改后的 `RECORD` 哈希或降级提交均维持原有 `UpdateError` 拒绝行为。

### 跨模块接口与行为

核心跨模块公开契约调整如下（不改变任何跨进程协议、数据库结构或控制端调用面）：

```python
# app/worker/workspace/vcs_cmd.py  (low-level VCS command & isolated bare repo leaf; imports errors & async_utils)
VCS_COMMAND_TIMEOUT_SECONDS = 30.0
def vcs_environment(source: Mapping[str, str] | None = None) -> dict[str, str]: ...
def git_args(*args: str, allow_credentials: bool = False) -> tuple[str, ...]: ...
async def kill_process_group(proc: asyncio.subprocess.Process) -> None: ...
async def run_vcs(
    *args: str, cwd: Path | None = None, timeout: float = VCS_COMMAND_TIMEOUT_SECONDS,
    stage: str = "discovery", environment: dict[str, str] | None = None,
) -> tuple[int, str, str]: ...
async def vcs_stdout(
    stage: str, *args: str, cwd: Path, environment: dict[str, str] | None = None,
    allow_credentials: bool = False, error_message: str | None = None,
) -> str: ...
def jj_log_args(
    revset: str, template: str = 'commit_id ++ "\\n"', *, ignore_working_copy: bool = False,
) -> tuple[str, ...]: ...
async def jj_log(
    stage: str, revset: str, template: str = 'commit_id ++ "\\n"', *,
    cwd: Path, ignore_working_copy: bool = False,
) -> str: ...
def require_repository(repo_path: Path) -> None: ...
async def require_clean(*args: str, cwd: Path) -> None: ...
async def git_dir(repo: Path, *, stage: str = "workspace", prefer_jj: bool = False) -> Path: ...
def canonical_remote_url(url: str, repo_path: Path) -> str: ...
@asynccontextmanager
async def isolated_bare_repo(
    *, stage: str, object_format: Literal["sha1", "sha256"],
    prefix: str = "agentflow-git-", alternate_objects: Path | None = None,
    work_tree: Path | None = None,
) -> AsyncIterator[tuple[Path, dict[str, str]]]: ...

# app/worker/workspace/checkout.py  (seed, cleanliness, alignment, checkout & ignored files; imports vcs_cmd)
def verify_checkout(revision: str | None, expected: str | None, *, stage: str = "bootstrap") -> None: ...
async def ensure_seed(...) -> str: ...
async def require_idle_repository(repo: Path) -> None: ...
async def clean_repository(repo: Path) -> None: ...
async def align_repository(repo: Path, seed: Path, revision: str) -> None: ...
async def worktree_registered(seed: Path, repo: Path) -> bool: ...
async def require_copy_seed(seed: Path) -> None: ...
async def prepare_checkout(
    kind: Literal["copy", "worktree"], path: Path, seed: Path, revision: str,
) -> None: ...
async def ignored_files(directory: Path, relative: Path = Path(".")) -> set[Path]: ...

# app/worker/workspace/vcs.py  (context capture, verification, local_commit, head_snapshot, merge_conflict)
async def local_commit(repo_path: Path, *, stage: str = "commit") -> str: ...

# app/worker/agents/base.py  (moved from app/worker/workspace/credentials.py)
def write_images(images: tuple[str, ...], directory: Path) -> list[Path]: ...

# app/releases.py  (shared bounded 2 MiB public GitHub JSON fetch)
MAX_RESPONSE_BYTES = 2 * 1024 * 1024
def fetch_github_json(path: str) -> bytes: ...
```

#### 工作区 VCS 分层与公共命令归口

涉及新增的 `workspace/vcs_cmd.py`、`workspace/checkout.py`，以及 [`workspace/vcs.py`](../../app/worker/workspace/vcs.py)、[`workspace/workspace_diff.py`](../../app/worker/workspace/workspace_diff.py)、[`workspace/git_identity.py`](../../app/worker/workspace/git_identity.py)、[`workspace/skill.py`](../../app/worker/workspace/skill.py)、[`workspace/filesystem.py`](../../app/worker/workspace/filesystem.py) 与 [`execution/executor.py`](../../app/worker/execution/executor.py)：

- **三模块单向拆分**：
  - `workspace/vcs_cmd.py` 作为 `workspace/` 内的底层命令与裸仓原语模块，仅依赖 `app.worker.errors` 与 `app.worker.async_utils`，公开 `vcs_environment`、`git_args`、`kill_process_group`、`run_vcs`、`vcs_stdout`、`jj_log_args`/`jj_log`、`require_repository`、`require_clean`、`git_dir`、`canonical_remote_url` 与 `isolated_bare_repo`。
  - `workspace/checkout.py` 承担种子克隆刷新与工作区检出维护（`verify_checkout`、`ensure_seed`、`require_idle_repository`、`clean_repository`、`align_repository`、`worktree_registered`、`require_copy_seed`、`prepare_checkout`、`ignored_files`），单向依赖 `vcs_cmd`、`credentials` 与 `filesystem`；`workspaces.py` 与 `execution/executor.py` 直接从 `checkout.py` 导入上述函数。
  - `workspace/vcs.py` 收敛为交付上下文采集与结果校验（`VcsExecutionContext`、`VcsOutcome`、`prepare_vcs_context`、`prepare_pr_context`、`verify_vcs_outcome`、`verify_pushed_outcome`、`verify_revision_outcome`、`local_commit`、`head_snapshot`、`merge_conflict`），单向依赖 `vcs_cmd` 与 `credentials`，并继续导出 `VcsVerificationError` 保持既有调用兼容。
- **消除 8 处跨模块私有导入与命令漂移**：
  - `workspace_diff.py` 改从 `vcs_cmd` 导入 `git_args`、`git_dir`、`isolated_bare_repo`、`jj_log`、`kill_process_group`、`run_vcs`、`vcs_stdout`，并在 `_branch_base` 直接复用 `vcs.local_commit(repo, stage="workspace")`，移除局部 `_checked` 包装。
  - `skill.py` 改从 `vcs_cmd` 导入 `vcs_environment` 与 `vcs_stdout`，`clone_skills` 改用 `vcs_stdout(..., allow_credentials=True, error_message="skill repository clone failed")`。
  - `git_identity.py` 改从 `vcs_cmd` 导入公开的 `run_vcs`，完整保留 `configure_git_identity` 传入 `inherited_agent_environment(os.environ)` 读取原始 Git 全局配置以及 `disables_amp_coauthor` 使用默认隔离环境的语义。
  - `isolated_bare_repo` 统一采用 `git init --bare --template=` 与 `json.dumps(str(alternate_objects), ensure_ascii=False)` C-quoting，在 `cwd=Path(scratch)` 内初始化裸仓，消除 `merge_conflict` 与 `workspace_diff` 之间的配置漂移。
- **复用 `shield_join` 与去除重复检查**：
  - `filesystem.py:filesystem_operation` 与 `vcs_cmd.py:kill_process_group` 均改用 `app.worker.async_utils.shield_join` 等待执行器 Future / 子进程 `communicate()` 结束后再按取消标记重抛 `CancelledError`，移除两处手写 `while not ... asyncio.shield` 循环。
  - `vcs.py` 移除 `_verify_git`/`_verify_jj` 冗余的 `require_new` 参数（直接读取 `context.require_new_commit`），内联 `_require_jj_working_at`、`_outcome` 等单调用微包装；`verify_pushed_outcome` 在单次调用内维护局部 `(remote_url, branch) -> sha` 字典，共置 `jj + git` 仓库同远端分支只执行一次 `git ls-remote`。
  - `checkout.py` 在 `prepare_checkout("copy", ...)` 调用 `clean_repository(path)`（其尾部已执行 `require_idle_repository(path)`）后进入内部已验空闲对齐路径，避免同一仓库锁内对 `path` 重复执行 `require_idle_repository`；`seed` 空闲检查及公开 `align_repository(repo, seed, revision)` 的双端前置检查完全不变。

#### 工作区池初始化、供给与准备路径

涉及 [`app/worker/workspace/workspaces.py`](../../app/worker/workspace/workspaces.py)：

- 抽取共享 `_create_directory(relative, *, exists_message)`，统一 `initialize()` 与 `_materialize()` 中「校验路径不存在 → `mkdir(0o700)` → `sync_directory` → 刷新目录身份缓存」流程，保留各自错误信息与拒绝收养语义。
- `initialize()` 委托内部加载并返回最新 `workspaces` 映射的初始化方法，使 `provision()` 仅执行 1 次 `_load()` 而非连续两次读库。
- `provision()` 将原 `index == len(registered)` 单循环拆为两段遍历：第一段仅处理已有未绑定槽位——对已物化槽位只校验目录身份而不执行空写 `self._save()`，对未完成预留按剩余配额物化并保存；第二段仅在 `remaining > 0` 时分配新槽位（仍先持久化预留 ID，再物化并写入目录身份）。
- 抽取共享 `_ready_workspace(workspace)` 供 `_ready(binding)` 与 `prepare()` 复用，消除 `prepare()` 三处零 `await` 路径上的重复 `self.get(binding)` 重读；`WorkspaceCheckout` 每次属性与方法访问仍经 `self._pool._ready(self.binding)` 重新校验归属与基线，`prepare()` 中每个 `await` 后仍保留 `authorize()` 与 `self._owned(binding)` 复核。

#### Skill、凭据边界、文件传输与自更新收口

涉及 [`app/worker/workspace/skill.py`](../../app/worker/workspace/skill.py)、[`app/worker/workspace/credentials.py`](../../app/worker/workspace/credentials.py)、[`app/worker/workspace/__init__.py`](../../app/worker/workspace/__init__.py)、[`app/worker/agents/base.py`](../../app/worker/agents/base.py)、[`app/worker/agents/{agy,amp,codex}/__init__.py`](../../app/worker/agents/codex/__init__.py)、[`app/worker/transfer.py`](../../app/worker/transfer.py)、[`app/releases.py`](../../app/releases.py) 与 [`app/worker/self_update.py`](../../app/worker/self_update.py)：

- **`skill.py`**：
  - `SkillService._prune()` 合并为单 SQLite 事务读取 `latest`、当前仓库 `version` 与 `skill/pin/*`；
  - 抽取 `_validate_sha(sha, message)` 统一 `SkillLinks.pinned()`、`install_always_on()`、`SkillService._version()` 与 `_prune()` 的提交哈希校验；
  - 在 `SkillLinks.entries()` 统一捕获回执反序列化 `ValueError` 并转为 `VcsVerificationError("bootstrap", "invalid skill link receipt")`，移除 `directories()` 中的局部转换包装，完整保留 `SkillLinks._replace` 三段崩溃恢复事务与 `WorkspaceSkills`。
- **`credentials.py` 与 `workspace/__init__.py`**：
  - 将 `write_images()` 从 `app/worker/workspace/credentials.py` 迁入 `app/worker/agents/base.py`，同步更新 `agents/agy`、`agents/amp`、`agents/codex` 的导入；移除 `credentials.py` 对 `app.contracts.input_images` 的导入，并在 `tests/test_boundaries.py` 为 `worker/workspace` 增加 `app.contracts.input_images` 禁导规则；
  - 修正 `app/worker/workspace/__init__.py` 过时 docstring（移除已迁至 `execution/prompts.py` 的 prompts 描述，准确反映当前职责）。
- **`transfer.py`**：
  - 将 `_PRIVATE_ENTRIES`、`_CONSOLE_POLICY` 与只读工作区策略提升为模块级不可变常量；
  - 移除 `_register_console` 中重复的第二次 `_check_console(resolved)`（`_check_console(source)` 内部已通过 `_worker_entries` 同时核验 `source.absolute()` 与 `source.resolve()`）；
  - 移除 `_publish` 中对内部 `uuid4().hex` 生成路径的形式化 `_require_access(directory, path, write=True)` 检查（并去掉 `_require_access` 不再被变化使用的 `write` 参数），继续保留外部/不可信路径入口的全部策略、符号链接与 `O_NOFOLLOW`/`O_NONBLOCK`/`st_nlink == 1`/inode 校验以及 `backend == "workspace"` 只读兼容。
- **`releases.py` 与 `self_update.py`**：
  - `app/releases.py` 公开有界 2 MiB 的 `fetch_github_json(path)` 供自身 `_get` 与 `self_update._require_forward` 共用，`self_update.py` 复用 `releases.REPOSITORY` 构造仓库源地址并移除重复的 `httpx` 流式拉取逻辑（保持既有错误语义与响应大小上限不变）；
  - 将过长的 `installed_package()` 拆分为职责清晰的环境/分发包校验、PEP 610 来源校验、RECORD 与属主校验、导入路径与入口脚本校验四个私有步骤；在单次 `installed_package()` 调用内向 `_owned(path, prefix, *, verified=...)` 传入局部已验目录集合，仅缓存目录 `lstat()` 结果而仍对每个文件单独执行 `lstat()`，不放松任何安全防线。

#### 兼容、迁移与文档同步边界

- **测试接缝迁移**：既有测试对 `app.worker.workspace.vcs` 私有符号（`_run`、`_required_stdout`、`_vcs_environment`）与已迁移公开函数（`clean_repository`、`ensure_seed`、`align_repository`、`require_idle_repository`）以及 `skill._vcs_environment` 的导入和 `monkeypatch` 目标同步更新至规范归属模块（`vcs_cmd`、`checkout`、`skill.vcs_environment`），不再在 `vcs.py` 保留误导性的私有转发垫片。
- **保留兼容**：`vcs.py` 继续导出 `VcsVerificationError`；SQLite v11 表结构、KV 键格式、`file_links` 的 `backend == "workspace"` 只读路径、跨进程协议与退出码完全不变。
- **架构与变更文档**：实施阶段同步更新[模块职责](../architecture/components.md)、[模块依赖方向](../architecture/import-direction-audit.md)、[Worker 存储](../architecture/worker-storage.md)（若受影响）与 [`CHANGELOG.md`](../../CHANGELOG.md)。

### 否决方案与取舍

- **在 `vcs.py` 保留 `_run` / `_required_stdout` / `_vcs_environment` 兼容转发以维持旧测试 monkeypatch**：`checkout.py`、`workspace_diff.py`、`skill.py` 与 `git_identity.py` 改为单向导入 `vcs_cmd.py` 后，给 `vcs._run` 打桩并不会拦截 `vcs_cmd.run_vcs`；若反向让 `vcs_cmd` 回调 `vcs` 又会立即制造循环依赖并违背边界测试。选择显式同步测试接缝至规范模块，换取严格无环的单向依赖。
- **给 `align_repository` 增加公开布尔参数（如 `skip_repo_idle_check=False`）来去重**：会向外部调用者暴露跳过安全前置检查的危险开关，违背「不变参数/安全不变量不外露」原则。改为在 `checkout.py` 内通过私有对齐核心供 `prepare_checkout("copy", ...)` 在 `clean_repository` 之后调用，对外 `align_repository` 始终强制双端空闲校验。
- **用进程级全局缓存保存 `self_update._owned` 的目录 `lstat()` 结果**：虚拟环境权限在两次调用之间可能发生变化，跨调用缓存会引入陈旧权限误放行风险。改为仅在单次 `installed_package()`（且由 `installation_lock(updating=True)` 保护）生命周期内缓存已验目录集合，每个文件本身仍逐一 `lstat()`，在零安全退化的前提下消除重复父目录系统调用。
- **一并重写 `transfer.py` 的 `backend == "workspace"` 历史兼容路径或重构 `artifacts.py`**：两者已由存量只读回放与产物防误删测试严格守护且当前逻辑紧凑，改动风险高于收益，明确保留不动。
- **将 `write_images()` 移入 `app/contracts/input_images.py`**：`write_images()` 负责在 Worker 本地临时目录写盘，属于 Worker 侧 IO 行为而非跨进程契约。放入 `app/worker/agents/base.py` 既准确归属唯一调用群组（`agents/{agy,amp,codex}`），又完全断开 `worker/workspace` 对 `app.contracts.input_images` 的无关依赖。
