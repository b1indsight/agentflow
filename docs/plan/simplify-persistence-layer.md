# 精简持久层重复读锁与冗余样板

## 目标

- 消除 `app/persistence/` 中同一事务内的重复行锁与重复回读（包括 `AssignmentStore` 编码/推理领取路径、受围栏保护的工作区写路径、推理取消与巡检、控制端结果写入及评审批次创建推进），同步收拢各仓储中真正重复的 SQL 谓词、槽位清理语句与无生产调用方的遗留兼容包装，并更新对应架构文档。
- 严格保持 `worker -> Flow -> job` 加锁顺序、PostgreSQL schema 与在线升级兼容、`FlowStore.transition`/`verify` 账本回放语义、`tests/test_boundaries.py` 包边界限制，以及所有领域公开 API 的既有行为。
- 明确不在本次范围内：不移除仍被 CLI、冒烟脚本与集成测试稳定依赖的 `Store` 事务组装入口，不将业务 SQL 上移至 `app/controler/`，不合并不同语义的围栏与恢复判断（如拒收分配 vs 准备失败、领取 vs 授权 vs 停止确认、Webhook 租约 vs 通知租约），也不改动表结构或协议字段。

## 方案

### 验收示例

在 PostgreSQL 测试库上使用现有工作区夹具连接一个具备执行与推理能力的 Worker，分别排队一个工作区任务（`INITIAL` 或已有绑定的 `CODING`）和一个关联活跃 Flow 的推理任务，记录单次 `assign_job` 事务内的锁与查询调用次数。

```python
# 1) 编码任务领取：同事务仅锁一次 Job，不再二次读 Job 或重查绑定
flow = store.flows.create_flow("owner/repo", 1, None)
enqueue_job(store, flow.id, JobKind.INITIAL)

with trace_calls(Database, "lock_job") as lock_jobs, \
     trace_calls(JobStore, "get_job") as get_jobs, \
     trace_calls(FlowStore, "get_flow_execution") as get_bindings:
    assigned = store.assignments.assign_job("a", "token-1", "epoch")

assert assigned is not None and assigned.state is JobState.RUNNING
assert lock_jobs.count == 1
assert get_jobs.count == 0
assert get_bindings.count == 0
assert store.flows.verify(flow.id) == {}

# 2) 推理任务领取：同事务仅锁一次 Flow 与 Job，并复用已锁定的 Worker 记录
infer = store.inference.enqueue_inference(task, flow_id=flow.id)
with trace_calls(Database, "lock_workflow") as lock_flows, \
     trace_calls(Database, "lock_job") as lock_jobs, \
     trace_calls(JobStore, "get_job") as get_jobs:
    claimed = store.assignments.assign_job("a", "token-2", "epoch", slot="infer")

assert claimed is not None and claimed.id == infer.id
assert lock_flows.count == 1
assert lock_jobs.count == 1
assert get_jobs.count == 0
```

- **现状与预期对比**：
  - 编码领取当前在同一事务内会触发 2 次 `Database.lock_job`、1 次 `JobStore.get_job` 和 1 次 `FlowStore.get_flow_execution`；改动后分别降为 1、0、0，返回的 `Job`、工作区绑定、槽位占用与账本校验结果不变。
  - 推理领取当前经取消检查与领取提交触发 2 次 `lock_workflow`、2 次 `lock_job`、2 次 `JobStore.get_job`，并在提交阶段再次读取 `workers` 默认行；改动后均降为单次加锁、0 次 `get_job` 且直接复用已锁定的 `WorkerRecord`。
- **关键边界与失败情形**：
  - 推理任务在扫描待领列表后、获取 Flow/Job 锁前若已被并发取消、超过截止时间或状态离开 `queued`，锁定后立即按取消或超时结算并跳过，不占用 `current_inference_job_id`，也不破坏 `worker -> Flow -> job` 锁序。
  - 编码任务候选的 Flow 若正被并发持有，仍通过 `FOR NO KEY UPDATE SKIP LOCKED` 跳过，加锁后仍保留完整的联合资格复查。
  - 控制端准备失败或验证拒收写入控制回执时，校验当前锁定 `Job` 的令牌与任务类型语义保持不变，不放宽启动后写入保护；见[恢复与停止流程](../feature-walkthroughs/recovery.md)。

### 跨模块接口与行为

本改动仅收拢持久层内部及少量显式契约，不改变模块间依赖方向（遵循[组件职责](../architecture/components.md)与[包依赖测试](../../tests/test_boundaries.py)，`app.persistence` 继续禁止导入 `app.controler`、`app.worker` 和 `githubkit`）。

```python
class JobStore(Repository):
    def record_control_result(self, job: Job, terminal: Failed, reason: str) -> None: ...

class ReviewStore(Repository):
    def advance(self, batch_id: int, job: Job) -> ReviewBatch: ...
```

- **消除同事务重复读锁与回读**：
  - **`AssignmentStore` 领取与受围栏写路径**：编码路径与推理路径均在调用共享提交逻辑前按 `worker -> Flow -> job` 顺序一次性完成加锁，将已锁定的 `Job`、已锁定的 `Flow` 以及已核验的 `(workspace, generation)` 或 `WorkerRecord` 直接传入提交流程，不再二次执行 `get_job`、`lock_workflow`、`lock_job`、`get_flow_execution` 或重查 `workers` 行。工作区授权、会话观察、分配拒收与准备退避路径同样复用 `lock_workflow` 返回的 `Flow`，避免同事务再次 `get_flow`。
  - **`InferenceStore` 锁定态取消与巡检**：保留 `inference_needs_cancel(job_id)` 供连接层调用，同时让同一事务内已锁定 Job（及可选 Flow）的推理领取、Flow 取消与过期巡检直接对锁定记录判定取消，不再重复读锁或额外回读 `Job`。
  - **`JobStore.record_control_result`**：契约由接收 `job_id: int` 改为直接接收调用方已锁定的 `job: Job`，与其既有“在 workflow/job 锁下调用”的契约一致，消除 `AssignmentStore.reject_assignment`、`AssignmentStore.defer_preparation` 与 `JobCoordinator.fail` 中的重复 `get_job`；对推理类或任务 ID/令牌不匹配的 `Job` 仍抛出 `ValueError`，写库条件仍限定 `state='running'` 且 `result_received_at IS NULL`。
  - **`ReviewStore` 批次创建与推进**：`create_batch` 与 `advance` 通过 `RETURNING` 直接返回 `ReviewBatch`，消除新建与推进批次时的额外 `get_batch` 回读。
- **收拢重复 SQL 片段与查询样板**：
  - `StopStore.confirm` 与 `AssignmentStore.requeue_assignment` 共享按 `(worker_id, workspace, generation, current_job_id)` 释放单个槽位的 SQL 常量，与按 `jobs` 连接清理和批量回收清理各自保持明确边界。
  - 在各自所属仓储内部收拢完全相同的局部过滤与查询骨架：`JobStore` 的待激活输入条件与未应用结果条件、`ReviewStore` 中活跃未消费反馈过滤（保留 `request_changes` 信号检查的独立条件）及 `ingest` 内单次事务绑定、`WebhookStore` 的处理中租约围栏与列表查询条件、`ReconcileStore` 内部的对账检查初始化与到期查询构造。
- **移除无生产调用方的遗留兼容薄包装与保留边界**：
  - 移除 `FlowStore.get_worker_execution`（仅用于单绑定兼容，无生产调用方，测试夹具改用 `get_worker_executions` 按工作区定位）。
  - 移除 `StopStore.pending`（标注为仅供旧单消息调用方使用且禁止用于恢复扫描，所有生产调用方均已迁移至 `pending_for_worker`，相关测试断言统一改用 `pending_for_worker`）。
  - 保留 `app/persistence/store.py` 及其事务锁转发方法（CLI、冒烟脚本和集成测试统一依赖该入口），保留 `ReconcileStore` 区分 `ReconcileState` 与 `FeedbackCheck` 的类型化公共方法（防止内部源标识 `PR_SOURCE` 泄露给控制端），保留 `WebhookStore.lock` 与 `WebhookStore.event_seen`、`ReviewStore.batch_for_job` 与 `for_job`、`FlowStore.release_flow_execution` 的独立事务与锁契约，以及所有既有表结构、升级探针和账本回放校验（见[Flow 账本](../architecture/flow-ledger.md)）。
  - 实施时同步更新[简化架构表](../architecture/simplified-architecture-table.md#L92)，移除其中关于 `_assign_coding` 到 `_claim_job` 重复读锁的说明并校准源码链接。

### 未采用的方案

- **保持现有重复读锁与遗留包装不动**：实现成本最低，但每次编码和推理领取仍持续多付 2–3 次同事务数据库往返，架构文档中已指出的冗余问题无法闭环，且 `StopStore.pending` 这类忽略并发停止意图的旧接口仍留在生产仓储表面。
- **删除 `Store` 或把薄仓储方法内联回 `app/controler/`**：虽可明显压低 `app/persistence/` 行数，但会破坏 CLI、冒烟脚本与测试共享的事务组装入口，并把 `reconcile_checks` 的源编码、`events.recorded_at` 等表结构细节泄露到控制端与测试层，违背单向边界与归属原则。
- **将不同围栏或租约逻辑强行合并为带模式开关的通用方法**（例如合并 `reject_assignment` 与 `defer_preparation`、合并 `authorize_dispatch`/`start_assignment`/`StopStore.confirm`，或强行统一 `WebhookStore` 与 `NotificationStore` 的时钟与到期判断）：各路径的并发不变量、时钟来源与失败语义均不相同，合并会引入分支耦合和回归风险。
- **当前方案的取舍**：保留少量有明确领域归属与类型边界的仓储方法，集中消除可验证的同事务重复数据库往返、重复 SQL 片段和零生产调用方的遗留兼容包装；代价是需要同步调整少量 `record_control_result`、`get_worker_execution` 和 `StopStore.pending` 的调用点与测试断言，但换取了更明确的锁定契约与零行为漂移。
