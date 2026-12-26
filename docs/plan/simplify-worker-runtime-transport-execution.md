# 简化 Worker 运行时、传输与执行状态主链路

**目标**

在首轮三单元简化（[#413](simplify-worker-workspace-and-transfer.md)、[#414](worker-execution-state-and-sqlite-v10.md)、[#415](simplify-worker-agents-and-history.md)）及 #416 之后，进一步压减 `app/worker/` 内部的跨层重复状态、热路径重复读库与隐式多字段状态机。本轮不改变任何对外功能、跨进程协议、SQLite v11 表结构、错误语义与安全边界，也不修改 `app/contracts/`、`app/communication/` 或 `app/controler/`。

第二轮 Worker 架构简化按相互独立的子域拆为三个顺序单元，一单元对应一个计划、书签与 PR：

| 单元 | 状态 | 范围 |
| --- | --- | --- |
| **单元 1（本 PR）** | 当前计划 | 运行时、传输连接、执行编排与本地状态主链路（及 Worker 内部无依赖异步收尾原语） |
| 单元 2（后续 PR） | 待启动 | 工作区、VCS、文件服务与自更新（拆分 `vcs.py`、消除跨模块私有导入、统一命令/裸仓封装、精简 `provision()` 与 `skill._prune`、迁出 `write_images`） |
| 单元 3（后续 PR） | 待启动 | Agent 驱动与历史子系统（Amp 单遍流解析并移除 `observe_stdout`、拆解 `amp/history.py` 修复闭包、`CliCodingAgent` 统一执行信封、`codex/converter.py` 拆离实时与回放、统一历史条目脱敏与空 span 短路） |

本 PR 明确不包含单元 2 与单元 3 的代码改动，保留 [权限策略模块](../../app/worker/permissions.py) 及其 `permissions=FULL_ACCESS` 注入链路，保留 SQLite v3–v10 自动升级路径、`ExecutionRecord.archive_task`/`acknowledged_terminal` 与 `Workspace.release_*` 历史兼容字段。

## 方案

### 验收示例

假设 Worker 已连接并完成注册，本地持有 20 个已确认结算的历史 Flow（`acknowledged=1`）以及 1 个运行中的 `CodingTask`（Flow 30、Job 300）。连接事件循环触发 `prepare()`，随后该编码任务发起 `RegisterFile` 工具调用，另一条任务尝试向空闲槽位派单：

```python
from app.contracts.protocol.tools import RegisterFile

# 1. Connection hot-loop reconciliation reads no SQLite rows for settled Flows.
reads_before = sqlite_read_count()
await business.prepare()
assert sqlite_read_count() == reads_before

# 2. Live MCP file calls reuse the verified execution lease instead of scanning all Flows.
outcome = await runtime.executions[30].live_call(RegisterFile(path="report.md"))
assert "file_ref" in outcome
assert sqlite_read_count() == reads_before

# 3. Job lookup and workspace occupancy checks avoid O(N) per-Flow full journal decodes.
execution, record = runtime.execution_for(300, assignment.assignment_token)
assert execution is runtime.executions[30] and record.job_id == 300
assert sqlite_read_count() - reads_before == 1
```

- 改造前：每次事件循环唤醒 `WorkerBusinessCallbacks.prepare()` 都会遍历全部 `runtime.executions` 并逐一执行 `execution.state.load()`；`WorkerExecution.live_call()` 丢弃已校验的自身与租约，由 `_transfer_file()` 再次全量扫描并解码全部 Flow 日志；`runtime._match()`、`runtime.receive()` 与 `state.flush_execution()` 同样按 Flow 数量线性打开 SQLite 连接并反序列化整行日志。连接就绪态同时维护在 `WorkerStateCallbacks.ready`、`WorkerRuntime._connected` 与 `_ready_or_closed` 三处，并通过提前捕获未赋值局部变量的 `lambda: state.ready` 传递。
- 预期结果：
  - `prepare()` 与 `live_call()` 下的文件传输不再扫描或解码已结算历史 Flow；`execution_for()` 优先命中内存 `assignment`，重启恢复场景回退为按 `job_id` 单条 SQL 查询后仅解码目标行一次；`receive()` 仅检查内存中仍在运行/停止/关机的执行，并配合一条 SQL 查询核验目标槽位是否存在未结算记录。
  - `WorkerStateCallbacks` 仅管理连接注册、代次与执行/停止关联，工作区供给（`worker.provision`）、库存上报、技能同步（`worker.sync_skills`）与周期资源采样移入独立回调，仅在 `execute=True` 时挂载，消除 9 处散落的 `settings.execute` 分支、无效果的 `session.unwatch("executions")` 与 `business.py` 中的死分支。
  - `worker.flow_archived` 改由 `ConnectionTaskPool` 执行，不再占用全局上限为 4 的 `Session._watches` 槽位，容量满、失败或异常时仍按原格式回报 `worker could not archive session`。
  - 关键边界与失败场景行为保持一致：
    - 重连与恢复期间，未确认终态、并发停止与结果确认交错顺序、重复/冲突 ACK 缓存及 `ValidationErrorResult` 触发恢复的条件完全不变（对照[恢复演练](../feature-walkthroughs/recovery.md)与[首次交付演练](../feature-walkthroughs/first-delivery.md)）。
    - `WorkerExecution` 取消、停止或关机后，历史结果在 `result_for_registration()` 中继续受栅栏屏蔽；正常退出的任务不会遗留旧取消标记影响下一次状态判断；`may_modify_workspace()` 在运行、停止或关机任务未结束前始终返回真。
    - `WorkerExecutor` 的编码任务在首次启动、凭据续期、PR 冲突回灌与纠错续跑中保持相同的 `AgentInvocationRecord` 序列、`SessionUnavailable`/`SessionBusy` 映射、图片首轮清空规则与 `push_redactions` 作用域释放顺序。
    - `WorkerRuntime.run()` 在重复 `CancelledError` 冲击下仍按「连接任务 → 关闭网关 → 清理执行 → 停健康探针 → 释放根锁」顺序完成不可中断收尾，且主动 `stop()` 抑制取消传播、外部取消继续传播。
    - [包依赖边界测试](../../tests/test_boundaries.py) 全部通过，运行时模块图无环且 `app.worker.*` 子包无双向边。

### 跨模块接口与行为

核心内部模块边界调整示意如下（不改变任何跨进程协议字段或控制端接口）：

```python
# app/worker/async_utils.py  (leaf module; zero app.* imports)
async def shield_join[T](task: asyncio.Future[T]) -> tuple[T | None, bool]: ...

# app/worker/transport/client.py  (owns Gateway, connection readiness, reconnect & outbound RPCs)
class WorkerConnectionState:
    @property
    def connected(self) -> bool: ...
    def set_connected(self, connected: bool) -> None: ...
    async def wait_change(self) -> None: ...

class WorkerTransportClient:
    def __init__(self, runtime: WorkerRuntime) -> None: ...
    @property
    def connected(self) -> bool: ...
    async def request_server[R: ToolResult](...) -> R: ...
    async def renew_push_credential(self, assignment: AssignmentArguments) -> PushCapability: ...
    async def dispatch_live(
        self, execution: WorkerExecution, assignment: AssignmentArguments, query: LiveQuery,
    ) -> LiveOutcome: ...
    async def register_file(...) -> str: ...
    async def publish_files(self, handle: str) -> str: ...
    async def run_connections(self, transport: Transport | None = None) -> None: ...
    async def serve_connection(self, transport: Transport) -> None: ...
    def stop(self) -> None: ...

# app/worker/transport/workspace.py  (mounted only when settings.execute is True)
class WorkerWorkspaceCallbacks:
    def bind(self, routes: Dispatcher[ServerMessageUnion]) -> None: ...
    async def report_inventory(self, result: ProvisionResult | None = None) -> None: ...
    def ensure_skills_known(self) -> None: ...
    async def start_reporting(self, active_executions: Callable[[], list[str]]) -> None: ...
    async def aclose(self) -> None: ...

# app/worker/state/execution.py  (targeted SQL queries avoiding O(N) full decodes)
class ExecutionState:
    @classmethod
    def flow_for_job(cls, root: Path, job_id: int) -> int | None: ...
    @classmethod
    def has_unsettled_workspace(cls, root: Path, workspace_id: str, *, exclude_flow: int) -> bool: ...

# app/worker/state/inventory.py  (single owner of workspace manifest validation & KV keys)
POOL_ROOT = "workspace/root"
INFERENCE = "workspace/inference"
SLOTS = "workspace/slot/"
def validate_worker_id(value: str) -> str: ...
def read_inventory(
    rows: dict[str, str], owner: str | None,
) -> tuple[tuple[str, bool] | None, dict[str, Workspace]]: ...
```

- **运行时与传输边界（[runtime.py](../../app/worker/runtime.py)、`transport/client.py`、`transport/workspace.py`、[transport/state.py](../../app/worker/transport/state.py)、[transport/business.py](../../app/worker/transport/business.py)、[transport/inference.py](../../app/worker/transport/inference.py)、[local_inference.py](../../app/worker/local_inference.py)）**：
  - 将 `Gateway`、`WebSocketTransport`、单一连接就绪态（`WorkerConnectionState`）、断线重连循环与全部出站服务端 RPC（凭据续期、Flow 工具请求、文件注册/发布/传输）从 `WorkerRuntime` 迁入 `app/worker/transport/client.py`。`WorkerRuntime` 收敛为装配根与执行/能力注册表，保留 `WebSocketTransport` 与必要公开入口（`register_file`、`publish_files`、`run`、`stop`、`receive`、`execution_for`、`lookup_execution` 等）。
  - 消除 `WorkerStateCallbacks.ready` ↔ `WorkerRuntime._connected` 双向镜像与前向引用闭包 `lambda: state.ready`；各回调统一读取共享的 `WorkerConnectionState`。
  - 从 `WorkerStateCallbacks` 拆出 `WorkerWorkspaceCallbacks`，集中承载 `worker.provision`、`worker.sync_skills`、`report_inventory` 与周期资源采样，并仅在 `settings.execute` 为真时挂载；`on_execute` 与 `send_terminal` 通过显式窄接口触发技能重置与库存刷新。
  - 删除 `transport/state.py` 中已验证为空操作的 `await self.session.unwatch("executions")`、删除 `transport/business.py` 中不可达的 `if not self.runtime.settings.execute:`、删除 `runtime.py:executor` 中恒为假的 `pool.root`/`pool.worker_id` 校验，并将 `WorkerRootLock` 的 `require_identity` 与 `defer_identity` 反向双布尔参数收口为单一清晰的 `acquire(*, bind_identity: bool = True)` 语义。
  - 删除 `InferenceProtocolError`（`transport/inference.py` 与 `local_inference.py` 直接抛出 `WorkerProtocolError`，移除 `runtime.py` 的捕获重包装）；在 `app/worker/transport/` 内统一 `control_ack`、`worker_payload` 与 `heartbeat_message` 构造，消除 `transport/state.py`、`transport/business.py`、`transport/inference.py`、`local_inference.py` 与 `runtime.py` 中的重复封包。
  - `WorkerBusinessCallbacks.on_flow_archived` 改用有界 `ConnectionTaskPool` 并在 `prepare()`/`aclose()` 中统一排空与清理，释放 `Session._watches`。
- **消除热路径 O(N) SQLite 重解码（[transport/business.py](../../app/worker/transport/business.py)、[transport/state.py](../../app/worker/transport/state.py)、[runtime.py](../../app/worker/runtime.py)、[execution/lifecycle.py](../../app/worker/execution/lifecycle.py)、[state/execution.py](../../app/worker/state/execution.py)）**：
  - `WorkerBusinessCallbacks.prepare()` 改为纯内存核对 `execution.state.assignment`、`execution.lease()`、`execution.stopping` 与 `self.pending`，连接事件循环不再读库。
  - `WorkerExecution.live_call()` 向 `dispatch_live` 直接传入当前 `WorkerExecution` 与已校验 `assignment`，文件传输路径直接使用该租约，不再回调 `lookup_execution` 全量扫库。
  - `WorkerRuntime._match()` 优先匹配内存 `execution.state.assignment`，未命中时通过 `ExecutionState.flow_for_job(root, job_id)` 单条 SQL 定位 Flow 后仅解码该行一次；`WorkerRuntime.receive()` 仅检查内存中带活跃任务的执行，并调用 `ExecutionState.has_unsettled_workspace()` 以单条 SQL 核验目标槽位占用。
  - `WorkerStateCallbacks._authorize_reported_executions()`、`flush_execution()` 与 `on_stop()` 仅针对 `self._jobs` 中活跃/待确认的 Flow 操作，复用已校验记录，并通过 `WorkerExecution` 公开方法恢复状态，不再越层直接调用 `execution.state.resume()`。
- **执行生命周期与编排收口（[execution/lifecycle.py](../../app/worker/execution/lifecycle.py)、[execution/executor.py](../../app/worker/execution/executor.py)、[execution/prompts.py](../../app/worker/execution/prompts.py)、`app/worker/async_utils.py`）**：
  - `WorkerExecution` 将成对维护的 `_stop_request` / `_stop_task` 合并为单一 `_stop` 字段，将取消标记绑定到活跃运行对象 `_ActiveRun(task, cancel_requested=False)`，提取统一 `_fenced`、`_busy` 与 `_retire_execution()`，消除 8 处手写复合守卫与已退出任务的取消标记残留。
  - `WorkerExecutor.execute()` 收敛为三路分发；将 `CodingTask` 的前置校验、凭据获取、工作区打开与 VCS 准备合并至 `_code()` 内的单个 `try/except (VcsVerificationError, OSError)` 块，将首次 `start`/`resume` 与纠错 `resume` 折叠为单一轮次循环（移除 `resumed` 标志与重复的 `SessionUnavailable` 分支），把 PR 纠错提示移回 `execution/prompts.py`，并用 `TemporaryDirectory` 上下文管理器替代 `NamedTemporaryFile(delete=False)` 手动 `unlink`。
  - 新增无内部依赖叶子模块 `app/worker/async_utils.py`，收敛 `runtime.py:run()`、`transport/inference.py:aclose()` 与 `execution/lifecycle.py` 中重复的不可中断 `asyncio.shield` 等待循环，将 `runtime.py:run()` 的四层嵌套 `try/finally` 展平（后续单元 2/3 可直接复用同一原语）。
- **状态层归属收口（[state/inventory.py](../../app/worker/state/inventory.py)、[state/database.py](../../app/worker/state/database.py)、[state/record.py](../../app/worker/state/record.py)）**：
  - 将工作区清单校验（`_ROOT_IDENTITY`、`validate_worker_id`、`read_inventory`）与工作区 KV 键常量移入 `state/inventory.py` 统一归口；`state/database.py` 保留既有常量的兼容重导出供外部测试与脚本引用，删除 `ExecutionRecord.coding_agent` 的无效 `exclude_if` 及 `_execution_values` 中的补偿 `setdefault`。
- **兼容与迁移边界**：
  - 跨进程协议与 SQLite 版本（v11）保持完全不变，不新增或修改任何数据迁移。
  - 保留 `WorkerRuntime.executions` 对已结算 Flow 的索引，确保既有端到端测试和运行时观测行为不变。
  - 实施时同步更新[模块职责](../architecture/components.md)、[模块依赖方向](../architecture/import-direction-audit.md)与[Worker 存储](../architecture/worker-storage.md)。

### 否决方案与取舍

- **将第二轮全部三块简化合并到同一个 PR**：单次改动会跨越运行时、传输、执行、状态、工作区、VCS、文件传输、自更新与四套 Agent 驱动，审阅范围过大且违背「一单元一计划一 PR」约束。拆分为 3 个顺序单元，先落最核心的运行时/传输/执行状态层，并在单元 1 提供叶子原语 `async_utils.py` 供后续单元复用。
- **跨 `await` 缓存 `ExecutionRecord` 以消除 O(N) 读库**：跨异步边界缓存持久化快照会引入过期证据风险，破坏 #414 建立的单次同步转换内复用的不变量。改为内存租约快路径 + 单条索引 SQL 定位 + 按需单行解码，在零过时风险下消除 O(N) 开销。
- **把 `shield_join` 放入 `app/communication/`**：[包依赖边界测试](../../tests/test_boundaries.py) 禁止 `app/worker/agents` 导入 `app.communication`。放在 `app/worker/async_utils.py` 无内部依赖叶子模块，可被全部 `app/worker/*` 子包单向复用且不引入跨包耦合。
- **修改 `app/contracts/protocol/messages.py` 与 `tools.py` 统一封包和超时**：会扩大变更边界到契约与控制端。将 Worker 侧封包辅助函数和超时表收敛在 `app/worker/transport/` 内，使本 PR 变更完全封闭在 `app/worker/`。
- **拆除 `WorkerMCP` 的 `@tool` 装饰器绑定或 SQLite v3–v10 升级路径**：前者已被边界与锁顺序测试直接守护且本身紧凑，后者仍用于存量部署升级，均不属于无功能变更前提下的安全精简范围。
