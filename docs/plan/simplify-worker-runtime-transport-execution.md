# 简化 Worker 运行时、传输与执行状态主链路

**目标**

在首轮三单元简化（[#413](simplify-worker-workspace-and-transfer.md)、[#414](worker-execution-state-and-sqlite-v10.md)、[#415](simplify-worker-agents-and-history.md)）及 #416 之后，父 Flow #292 统领的第二轮 Worker 架构简化进一步压减 `app/worker/` 内部的跨层重复状态、热路径重复读库与隐式多字段状态机。本轮不改变任何对外功能、跨进程协议、SQLite v11 表结构、错误语义与安全边界，也不修改 `app/contracts/`、`app/communication/` 或 `app/controler/`。

第二轮按相互独立的子域拆为三个顺序交付单元，一单元对应一份方案、一个书签与一个合并回 `refactor/further-simplify-worker` 的 PR：

| 单元 | Flow | 状态 | 书签 / 范围 |
| --- | --- | --- | --- |
| **单元 1（本 PR）** | Flow #293 | 当前计划 | `refactor/simplify-worker-runtime-core`：运行时、传输连接、执行编排、本地状态主链路与零依赖异步收尾原语 |
| 单元 2（后续 PR） | Flow #294 | 待启动 | 工作区、VCS、文件服务与自更新（拆分 `vcs.py`、消除跨模块私有导入、统一命令/裸仓封装、精简 `provision()` 与 `skill._prune`、迁出 `write_images`） |
| 单元 3（后续 PR） | Flow #295 | 待启动 | Agent 驱动与历史子系统（Amp 单遍流解析并移除 `observe_stdout`、拆解 `amp/history.py` 修复闭包、`CliCodingAgent` 统一执行信封、`codex/converter.py` 拆离实时与回放、统一历史条目脱敏与空 span 短路） |

**前后置与排除边界**：

- **前置基线**：基于 `refactor/further-simplify-worker`（已包含 #413–#416 及 SQLite v11），不引入新的数据库版本或协议版本。
- **本单元产出的后续基石**：提供零内部依赖叶子模块 `app/worker/async_utils.py`（`shield_join`）以及归口后的 `app/worker/state/inventory.py` 清单校验契约，供后续单元 2、单元 3 直接复用。
- **显式排除**：不包含单元 2（`workspace/vcs.py`、`workspace/skill.py`、`transfer.py`、`self_update.py` 内部重构）与单元 3（`agents/` 子包重构），仅在 `workspace/workspaces.py` 做调用 `read_inventory` 归口签名的最小适配。
- **严格保留**：[权限策略模块](../../app/worker/permissions.py) 及 `permissions=FULL_ACCESS` 注入链路、SQLite v3–v10 自动升级路径、`ExecutionRecord.archive_task`/`acknowledged_terminal` 与 `Workspace.release_*` 历史兼容字段、`WorkerRuntime.executions` 对已结算 Flow 的索引、不跨 `await` 缓存 `ExecutionRecord` 的不变量，以及 [包依赖边界测试](../../tests/test_boundaries.py) 全部包边界与无环约束。

## 方案

### 验收示例

假设 Worker 已连接并完成注册，本地持有 20 个已确认结算的历史 Flow（`acknowledged=1`）以及 1 个运行中的 `CodingTask`（Flow 30、Job 300）。连接事件循环触发 `prepare()`，随后该编码任务发起 `RegisterFile` 工具调用，控制端请求查找该 Job，另有一条任务尝试向空闲槽位派单：

```python
from app.contracts.protocol.tools import RegisterFile

# 1. Idle connection hot-loop reconciliation reads no SQLite rows for settled Flows.
reads_before = sqlite_read_count()
await business.prepare()
assert sqlite_read_count() == reads_before

# 2. Live MCP file calls reuse the verified execution lease and verify only the target Flow row once.
outcome = await runtime.executions[30].live_call(RegisterFile(path="report.md"))
assert "file_ref" in outcome
assert sqlite_read_count() - reads_before == 1

# 3. Job lookup hits the in-memory assignment fast path (or falls back to one targeted
#    scalar SQL query after restart) and decodes only the target row once.
execution, record = runtime.execution_for(300, assignment.assignment_token)
assert execution is runtime.executions[30] and record.job_id == 300
assert sqlite_read_count() - reads_before == 2
```

- **改造前**：
  - 每次事件循环唤醒 `WorkerBusinessCallbacks.prepare()` 都会遍历全部 `runtime.executions` 并逐一执行 `execution.state.load()`；`WorkerExecution.live_call()` 丢弃已校验的自身与租约，由 `_transfer_file()` 再次全量扫描并解码全部 Flow 日志；`runtime._match()`、`runtime.receive()`、`state._authorize_reported_executions()` 与 `state.flush_execution()` 同样按 Flow 数量线性打开 SQLite 连接并反序列化整行日志。
  - 连接就绪态同时维护在 `WorkerStateCallbacks.ready`、`WorkerRuntime._connected` 与 `_ready_or_closed` 三处，并通过提前捕获未赋值局部变量的 `lambda: state.ready` 传递。
  - `WorkerStateCallbacks` 混杂 9 处 `settings.execute` 分支，并在 `on_changed()` 中调用已验证为空操作的 `await self.session.unwatch("executions")`；`WorkerBusinessCallbacks.on_flow_archived()` 占用全局上限为 4 的 `Session._watches` 槽位。
- **预期结果**：
  - 空闲 `prepare()` 零 SQLite 读；真正派发排队交付工具（`send_tool`）与实时 MCP 工具（`live_call`）仅对当前目标 Flow 执行 1 次单行日志与固定根目录核验（不扫描已结算历史 Flow）；`execution_for()` 优先命中内存 `assignment`，重启恢复场景回退为按 `job_id` 单条标量 SQL 查询后仅解码目标行一次；`receive()` 仅检查内存中存在活跃任务的其它执行，并配合标量 SQL 筛出极少数非终态候选行后调用规范解码 `read_execution` 校验工作区与停止证据；`_authorize_reported_executions()` 与 `flush_execution()` 仅针对本连接活跃/待确认的 `_jobs` 项操作。
  - `WorkerStateCallbacks` 仅管理连接注册、代次与执行/停止关联，工作区供给（`worker.provision`）、库存上报、技能同步（`worker.sync_skills`）与周期资源采样迁入仅在 `execute=True` 时挂载的 `WorkerWorkspaceCallbacks`，消除 9 处散落的 `settings.execute` 分支、无效果的 `session.unwatch("executions")` 与 `business.py` 中不可达的 `if not self.runtime.settings.execute:`。
  - `worker.flow_archived` 改由独立有界 `ConnectionTaskPool` 执行，不再占用 `Session._watches` 槽位；容量满、返回失败或抛出异常时仍按原格式回报 `worker could not archive session`。
  - 关键边界与失败场景行为保持一致：
    - 重连与恢复期间，未确认终态、并发停止与结果确认交错顺序、重复/冲突 ACK 缓存及 `ValidationErrorResult` 触发恢复的条件完全不变（对照[恢复演练](../feature-walkthroughs/recovery.md)与[首次交付演练](../feature-walkthroughs/first-delivery.md)）。
    - `WorkerBusinessCallbacks.prepare()` 仍保留「正常完成后在 `assignment` 退休前保持已发工具调用、停止/退休/替换后立即撤回」的语义。
    - `WorkerExecution` 取消、停止或关机后，历史结果在 `result_for_registration()` 中继续受栅栏屏蔽；正常退出的任务不会遗留旧取消标记影响下一次状态判断；`WorkerRuntime.receive()` 通过 `has_active_task` 与 `ExecutionState.has_unsettled_workspace()` 在运行、停止或关机任务未结束前始终拒绝并发派单复写工作区，即使 `reject_recovery` 已清空内存 `assignment` 而清理任务仍在退出中亦然。
    - `WorkerExecutor` 的编码任务在首次启动、凭据续期、PR 冲突回灌与纠错续跑中保持相同的 `AgentInvocationRecord` 序列、`SessionUnavailable`/`SessionBusy` 映射、图片首轮清空规则、前置失败跳过 `diff`/`read_usage` 以及 `push_redactions` 在 `diff`/`read_usage` 前释放的顺序。
    - `WorkerRuntime.run()` 在重复 `CancelledError` 冲击下仍按「封锁并等待连接任务 → 关闭网关 → 并行清理执行 → 停健康探针 → 释放根锁」顺序完成不可中断收尾，且主动 `stop()` 抑制取消传播、外部取消继续传播。
    - [包依赖边界测试](../../tests/test_boundaries.py) 全部通过，运行时模块图无环且 `app.worker.*` 子包无双向边。

### 跨模块接口与行为

核心内部模块边界调整如下（不改变任何跨进程协议字段、SQLite v11 表结构或控制端接口）：

```python
# app/worker/async_utils.py  (leaf module; zero app.* imports)
class Joinable[T_co](Protocol): ...
async def shield_join[T](task: Joinable[T]) -> tuple[T | None, bool]: ...

# app/worker/errors.py  (leaf module; zero app.* imports)
class WorkerStartupError(RuntimeError): ...  # moved from runtime.py; re-exported there

# app/worker/transport/framing.py  (shared transport leaf; no imports from runtime or agents)
class WorkerConnectionState:
    @property
    def connected(self) -> bool: ...
    def set_connected(self, connected: bool) -> None: ...
    async def wait_change(self) -> None: ...

def control_ack(ack_id: str) -> WorkerMessageUnion: ...
def server_control_ack(ack_id: str) -> ServerMessage: ...
def worker_payload(epoch: str | None, *items: WorkerPayload) -> WorkerMessage: ...
def heartbeat_message(epoch: str | None, job_id: int, assignment_token: str) -> Heartbeat: ...

# app/worker/transport/client.py  (owns Gateway, reconnect loop & outbound RPCs; no runtime or agents imports)
@dataclass(frozen=True)
class WebSocketConfig: ...

class WorkerTransportClient:
    def __init__(self, *, execute: bool, files: Callable[[], WorkerFileService]) -> None: ...
    @property
    def connected(self) -> bool: ...
    @property
    def shutdown_requested(self) -> bool: ...
    async def request_server[R: ToolResult](...) -> R: ...
    async def renew_push_credential(
        self, assignment: AssignmentArguments, *, is_active: Callable[[], bool],
    ) -> PushCapability: ...
    async def dispatch_live(
        self, execution: WorkerExecution, assignment: AssignmentArguments, query: LiveQuery,
    ) -> LiveOutcome: ...
    async def register_file(self, prepare: Callable[[], Awaitable[str]]) -> str: ...
    async def publish_files(self, handle: str) -> str: ...
    async def serve(self, transport: Transport, build_callbacks: CallbackBuilder) -> None: ...
    async def run(
        self, transport: Transport | None = None, *, build_callbacks: CallbackBuilder,
        ws: WebSocketConfig | None = None, on_handshake: Callable[[str], None] | None = None,
    ) -> None: ...
    def seal(self) -> None: ...
    async def close(self) -> None: ...
    def stop(self) -> None: ...

# app/worker/transport/workspace.py  (mounted only when settings.execute is True; no runtime or state reference)
class WorkerWorkspaceCallbacks:
    def __init__(
        self, *, session: Session[...], workspaces: RepositoryWorkspaces,
        skills: SkillService, worker_root: Path, connection: WorkerConnectionState,
    ) -> None: ...
    def bind(self, routes: Dispatcher[ServerMessageUnion]) -> None: ...
    async def registration_inventory(
        self,
    ) -> tuple[tuple[WorkspaceInventory, ...], int, ResourceSnapshot | None]: ...
    async def flush_dirty_inventory(self) -> None: ...
    async def report_inventory(self, result: ProvisionResult | None = None) -> None: ...
    async def report_resources(self, observed_executions: list[str]) -> None: ...
    def ensure_skills_known(self) -> None: ...
    async def aclose(self) -> None: ...

# app/worker/state/execution.py  (targeted SQL queries avoiding per-Flow full decodes)
class ExecutionState:
    @classmethod
    def flow_for_job(cls, root: Path, job_id: int) -> int | None: ...
    @classmethod
    def has_unsettled_workspace(cls, root: Path, workspace_id: str, *, exclude_flow: int) -> bool: ...
    @classmethod
    def root_identity(
        cls, worker_root: Path, expected: tuple[str, int, int] | None = None,
    ) -> tuple[str, int, int]: ...
    def verify_active(self, assignment: AssignmentArguments) -> ExecutionRecord: ...

# app/worker/state/inventory.py  (single owner of workspace manifest validation & KV keys)
POOL_ROOT = "workspace/root"
INFERENCE = "workspace/inference"
SLOTS = "workspace/slot/"
def validate_worker_id(value: str) -> str: ...
def read_inventory(
    rows: dict[str, str], owner: str | None,
) -> tuple[tuple[str, bool] | None, dict[str, Workspace]]: ...
```

#### 运行时与传输边界

涉及 [runtime.py](../../app/worker/runtime.py)、[errors.py](../../app/worker/errors.py)、`transport/framing.py`、`transport/client.py`、`transport/workspace.py`、[transport/state.py](../../app/worker/transport/state.py)、[transport/business.py](../../app/worker/transport/business.py)、[transport/inference.py](../../app/worker/transport/inference.py) 与 [local_inference.py](../../app/worker/local_inference.py)：

- **运行时与连接分层**：将 `Gateway`、`WebSocketTransport`、断线重连循环与全部出站服务端 RPC（凭据续期、Flow 工具请求、文件注册/发布/传输）从 `WorkerRuntime` 迁入 `app/worker/transport/client.py`。`WorkerTransportClient` 不持有 `WorkerRuntime` 引用，仅接收 `execute` 与 `files` 工厂并暴露公开的 `run`/`serve`/`seal`/`close`/`stop` 与出站 RPC（`renew_push_credential` 接收调用方传入的 `is_active` 校验）；`WorkerRuntime` 收敛为装配根与执行/能力注册表，独占环境校验（`run()` 仅执行一次）、`root_lock` 获取/绑定/释放、`initialize()` 与会话回调装配，保留 `connected` / `gateway` 属性转发、`WebSocketTransport` / `WorkerStartupError` 重导出及既有公开入口（`register_file`、`publish_files`、`run`、`stop`、`receive`、`execution_for`、`lookup_execution`），内部单连入口 `_serve_connection` 同样强制校验环境与独占锁。
- **无环依赖与后端隔离**：
  - 将 `WorkerStartupError` 迁入共享叶子模块 [errors.py](../../app/worker/errors.py)（`runtime.py` 保留重导出），避免 `transport/client.py` 反向导入 `runtime.py`。
  - 在 `app/worker/transport/framing.py` 定义 `WorkerConnectionState` 与统一封包辅助（`control_ack`、`server_control_ack`、`worker_payload`、`heartbeat_message`），供全部 `transport/*` 与 [local_inference.py](../../app/worker/local_inference.py) 单向导入，保证 `transport/` 内部无模块循环；`transport/client.py` 按需重导出 `WorkerConnectionState`。
  - `WorkerRuntime.register_file()` 负责解析目标 `CodingAgent` 并向 `WorkerTransportClient.register_file(prepare)` 传入本地 handle 准备回调，由传输客户端统一提供并发槽位（上限 4）与 10 秒超时保护，使 `app/worker/transport/` 维持零 `app.worker.agents` 依赖。
- **单一连接就绪态**：消除 `WorkerStateCallbacks.ready` ↔ `WorkerRuntime._connected` / `_ready_or_closed` 双向镜像及前向引用闭包 `lambda: state.ready`；全部会话回调与出站 RPC 共用同一个 `WorkerConnectionState`。
- **工作区回调拆离与死代码清理**：
  - 从 `WorkerStateCallbacks` 拆出 `WorkerWorkspaceCallbacks` 并在 `settings.execute` 为真时挂载到 `Dispatcher` 与 `AsyncExitStack`，直接接收显式依赖 `workspaces`、`skills` 与 `worker_root`（无 `WorkerRuntime` 反向引用），集中承担 `worker.provision`、`worker.sync_skills`、注册期库存与初始资源采样、`report_inventory`、`report_resources(observed_executions)` 与技能同步任务清理。周期资源采样调度由 `WorkerStateCallbacks` 持有并在每次触发时按值传入活跃执行 ID 列表，使 `WorkerWorkspaceCallbacks` 零反向引用或回调；同时消除 9 处 `settings.execute` 分支与无效果的 `await self.session.unwatch("executions")`。
  - 删除 `transport/business.py` 中不可达的 `if not self.runtime.settings.execute:` 分支，将 `on_flow_archived` 从 `session.watch` 迁入独立有界 `ConnectionTaskPool[SessionArchiveResult]` 并使用池内置 `key=call.message_id` 去重在途请求，在 `prepare()` 排空发送回执并在 `aclose()` 中并发关闭三个任务池。
  - 删除 `InferenceProtocolError`，`transport/inference.py` 与 `local_inference.py` 统一抛出 `WorkerProtocolError`，移除 `runtime.py` 的捕获重包装。
  - 删除 `runtime.py:executor` 中恒为假的 `pool.root` / `pool.worker_id` 死校验；移除 `WorkerRootLock.__init__` 的 `require_identity` 参数，将 `acquire(*, defer_identity=False)` 收口为单一语义 `acquire(*, bind_identity: bool | None = None)`（默认 `None` 按是否传入 `worker_id` 决定是否立即绑定，兼容离线迁移脚本与无身份锁调用；`WorkerRuntime.run()` 按是否为 WebSocket 启动显式传入 `bind_identity`）。

#### 消除热路径 O(N) SQLite 重解码

涉及 [transport/business.py](../../app/worker/transport/business.py)、[transport/state.py](../../app/worker/transport/state.py)、[runtime.py](../../app/worker/runtime.py)、[execution/lifecycle.py](../../app/worker/execution/lifecycle.py) 与 [state/execution.py](../../app/worker/state/execution.py)，全程保持**不跨 `await` 缓存 `ExecutionRecord`** 的不变量：

- `WorkerBusinessCallbacks.prepare()` 空闲对账改为纯内存核对 `execution.state.assignment`、`execution.lease()`、`execution.stopping` 与 `self.pending`，事件循环零 SQLite 读；在真正派发排队工具调用（`send_tool`）前调用 `execution.verify_live_lease(assignment)` 仅单行核验当前目标 Flow 的固定根目录与活跃日志。
- `WorkerExecution.live_call()` 在调用 `dispatch_live` 前先经 `verify_live_lease(assignment)` 单行核验目标日志与固定根目录，再将已校验的 `(self, assignment, query)` 直接传入 `dispatch_live`，文件传输直接基于该租约构造 `WorkspaceAccess`，不再回调 `lookup_execution` 扫库。
- `WorkerRuntime._match()` 优先命中内存 `execution.state.assignment` 并仅加载该目标行校验；未命中（如重启恢复）先通过 `ExecutionState.root_identity()` 核验初始化固定的根目录 `(path, st_dev, st_ino)`（防止目录被替换挂载旧快照时在 miss 路径误报 `not_received`），再回退到 `ExecutionState.flow_for_job(root, job_id)`（单条标量 SQL 筛选 `job_id=? AND archive_task IS NULL`）并仅解码目标行一次。
- `WorkerRuntime.receive()` 仅检查内存中存在未完成运行/停止/关机任务的其它执行实例（`has_active_task`；若其内存 `assignment` 已被 `reject_recovery` 清空则仅对该极少数活跃实例读库确认工作区），校验固定根目录身份后调用 `ExecutionState.has_unsettled_workspace(root, workspace_id, exclude_flow=assignment.flow_id)`：在保持 SQLite v11 表结构（不增建二级索引）的前提下仅以标量列排除终态及已确认接收行（不把 `stopped IS NULL` 放进 SQL 过滤），再对极少数非终态候选行复用规范解码 `read_execution(row)` 校验 `workspace`、`stopped` 与全部日志不变量（损坏即抛 `ExecutionStateError`，非规范 `"null"` 文本仍按未停止拦阻）；同时移除 `WorkerExecution.may_modify_workspace()` 的重复持久化占用判断，由准入路径统一归口。
- `WorkerStateCallbacks._jobs` 记录对应活跃/待确认 `WorkerExecution` 引用（不缓存 `ExecutionRecord`）；`on_execute()` 对已确认终态的重复投递提前返回而不通过 `defaultdict` 分配孤立 `_jobs` 条目；`_authorize_reported_executions()` 与 `flush_execution()` 仅迭代 `self._jobs` 中相关项，跳过全部已结算 Flow；`_authorize_reported_executions()` 通过 `WorkerExecution.resume_active(record)` 公开方法恢复活跃状态，不再越层调用 `execution.state.resume()`；`on_stop()` 经优化后的 `_match` 定位目标执行，异步停止重试继续按不变量逐次读库。

#### 执行生命周期、编排与异步清理收口

涉及 [execution/lifecycle.py](../../app/worker/execution/lifecycle.py)、[execution/executor.py](../../app/worker/execution/executor.py)、[execution/prompts.py](../../app/worker/execution/prompts.py) 与新增的 `app/worker/async_utils.py`：

- `WorkerExecution` 合并成对字段 `_stop_request` / `_stop_task` 为单一 `_stop: tuple[StopFence, asyncio.Task[ExecutionStopped | None]] | None`，将取消标记绑定到活跃运行对象 `_ActiveRun(task, cancel_requested=False)`，提取统一 `_fenced`、`_busy`、`_retire_execution()` 与公开 `resume_active(record)`，消除 8 处复合守卫与任务退出后的取消标记残留。
- `WorkerExecutor.execute()` 收敛为三路分发（`WorkspaceInitTask` / `AskTask` / `CodingTask`）；`CodingTask` 的前置校验、凭据获取、工作区打开与 VCS 准备合并至 `_code()` 内单个 `try / except (VcsVerificationError, OSError)`（保持前置/打开失败直接返回 `_vcs_failure`、打开后退出 `push_redactions` 再做 `diff`/`read_usage` 的精确顺序）；首轮 `start`/`resume` 与纠错 `resume` 折叠为单循环（移除 `resumed` 标志与重复 `SessionUnavailable` 处理）；PR 纠错提示移入 [execution/prompts.py](../../app/worker/execution/prompts.py)；输出 Schema 改用 `TemporaryDirectory` 上下文管理器，移除 `NamedTemporaryFile(delete=False)` 及手动 `unlink`。
- 新增零内部依赖叶子模块 `app/worker/async_utils.py`（纳入 `tests/test_boundaries.py` 禁导 `app` 守卫），提供基于 `asyncio.Event` 与完成回调的 `shield_join`，既不受历史已捕获取消计数污染也能完整捕获进入前刚触发的待决取消，统一替换 `runtime.py:run()`、`transport/inference.py:aclose()` 与 `execution/lifecycle.py:shutdown()` 中重复的不可中断 `asyncio.shield` 等待循环，并将 `runtime.py:run()` 的四层嵌套 `try/finally` 展平。

#### 状态层归属收口

涉及 [state/inventory.py](../../app/worker/state/inventory.py)、[state/database.py](../../app/worker/state/database.py)、[state/record.py](../../app/worker/state/record.py) 与 [workspace/workspaces.py](../../app/worker/workspace/workspaces.py)：

- 将工作区清单校验（`_ROOT_IDENTITY`、`validate_worker_id`、`read_inventory`）与工作区 KV 键常量（`POOL_ROOT`、`INFERENCE`、`SLOTS`）统一归口至 `state/inventory.py`，`read_inventory` 接收 `owner: str | None` 脱离 `sqlite3.Row` 依赖（`database.py` 与 `workspaces.py` 传入字符串值）。
- `state/database.py` 保留上述常量与函数的兼容重导出，避免破坏 [离线导入脚本](../../scripts/migrate_worker_storage.py) 与既有存储测试。
- 删除 `ExecutionRecord.coding_agent` 的无效 `exclude_if` 及 `_execution_values` 中的补偿 `setdefault`。

#### 兼容、迁移与文档同步边界

- 跨进程协议字段、错误码与 SQLite 版本（v11）保持完全不变，不新增或修改任何数据迁移路径，继续完整保留 v3–v10 自动升级路径、`ExecutionRecord.archive_task` / `acknowledged_terminal` 与 `Workspace.release_*`。
- 保留 `WorkerRuntime.executions` 对已结算 Flow 的索引，并保留 `WebSocketTransport`、`WorkerStartupError` 及存储常量的既有导入路径重导出。
- 实施阶段同步更新[模块职责](../architecture/components.md)、[模块依赖方向](../architecture/import-direction-audit.md)、[Worker 存储](../architecture/worker-storage.md) 与 `CHANGELOG.md`。

### 否决方案与取舍

- **将第二轮全部三块简化合并到同一个 PR**：单次改动会跨越运行时、传输、执行、状态、工作区、VCS、文件传输、自更新与四套 Agent 驱动，审阅范围过大且违背「一单元一计划一 PR」约束。拆分为 3 个顺序单元，先落核心运行时/传输/执行状态层，并在单元 1 提供叶子原语 `async_utils.py` 供后续单元复用。
- **跨 `await` 缓存 `ExecutionRecord` 以消除按 Flow 数量线性读库**：跨异步边界缓存持久化快照会引入过期证据风险，破坏 #414 建立的单次同步转换内复用的不变量。改为内存租约快路径 + 单条标量 SQL 定位 + 按需单行解码，在保持 SQLite v11 表结构且零过时风险的前提下消除每 Flow 线性读库与全量日志解码开销。
- **将 `WorkerConnectionState` 与封包辅助直接放进 `transport/client.py`，或把 `WorkerStartupError` 留在 `runtime.py`**：`transport/client.py` 需导入各会话回调，`runtime.py` 需导入 `transport/client.py`，反向导入会立即形成运行时循环依赖并触犯 [包依赖边界测试](../../tests/test_boundaries.py)。因此将 `WorkerStartupError` 归入 `errors.py`，并拆出无环共享模块 `transport/framing.py`；代价是 `transport/` 新增一个小文件，换取严格单向依赖。
- **把 `shield_join` 放入 `app/communication/`**：[包依赖边界测试](../../tests/test_boundaries.py) 禁止 `app/worker/agents` 导入 `app.communication`。放在 `app/worker/async_utils.py` 零内部依赖叶子模块，可被全部 `app/worker/*` 子包单向复用且不引入跨包耦合。
- **修改 `app/contracts/protocol/messages.py` 与 `tools.py` 统一封包和超时**：会扩大变更边界到契约与控制端。将 Worker 侧封包辅助函数和超时表收敛在 `app/worker/transport/` 内，使本 PR 变更完全封闭在 `app/worker/`。
- **把 `WorkerRootLock.acquire` 默认改为无条件强制绑定身份**：离线迁移脚本 [migrate_worker_storage.py](../../scripts/migrate_worker_storage.py) 与部分测试对未指定 `worker_id` 的 `WorkerRootLock(root)` 调用 `acquire()` 仅需独占文件锁，强制绑定会破坏空库导入前的加锁路径。采用 `bind_identity: bool | None = None` 在消除反向双布尔参数的同时保留默认兼容。
- **拆除 `WorkerMCP` 的 `@tool` 装饰器绑定或 SQLite v3–v10 升级路径**：前者已被边界与锁顺序测试直接守护且本身紧凑，后者仍用于存量部署升级，均不属于无功能变更前提下的安全精简范围。
