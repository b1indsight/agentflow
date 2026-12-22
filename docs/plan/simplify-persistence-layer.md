# 精简持久层重复读锁与冗余查询

收拢 [app/persistence](../../app/persistence) 中明确无意义的同事务重复读锁、重复查询和跨仓储重复 SQL 谓词，并移除仅剩两处测试夹具引用的单绑定兼容包装。改动面向所有调用持久层的控制器工作流与维护者，减少派工、准备重试、推理巡检和评审批次创建中的冗余数据库往返，同时把未确认 PR 效果判断归口到结果存储。数据库 schema、在线升级兼容、`worker → Flow → job` 锁序、`FlowStore.transition`/`verify` 事实账本回放、协议与业务围栏语义，以及 [Store](../../app/persistence/store.py) 和其余公共仓储契约均在范围外，保持不变。

## 验收示例

沿用 [工作区领取测试](../../tests/test_workspace_claims.py#L28) 和 [准备重试测试](../../tests/test_preparation_retry.py) 的真实 PostgreSQL `Store` 与夹具。在事务连接上按精确规范化 SQL 统计语句数，下例区分重构前后的可观察行为（重构前 `assign_job` 编码分支会对同一 `jobs` 行执行 3 次读取/加锁并重读 `flow_executions`，`defer_preparation` 重排分支会重读 `jobs` 并嵌套重入 `lock_workflow`；重构后均收拢为单次锁定与透传）：

```python
connect(store, "a", limit=2, epoch="epoch")
item = provision(store, "a", index=0, repo="owner/repo", epoch="epoch")
job = queued(store, issue=1, repo="owner/repo")

with capture_sql(store) as queries:
    assigned = store.assignments.assign_job("a", "tok-1", "epoch")

assert assigned is not None and assigned.id == job.id
assert (assigned.workspace, assigned.generation) == (item.workspace, item.generation)
assert queries.count("SELECT * FROM jobs WHERE id=%s FOR UPDATE") == 1
assert queries.count("SELECT * FROM jobs WHERE id=%s") == 0
assert not any("FROM flow_executions WHERE flow_id=%s" in q for q in queries)
assert store.flows.verify(job.required_flow_id) == {}
```

其余关键边界与失败场景如下，预期业务结果与现网一致，同时消除重复读锁或归口重复谓词：

- **推理领取与过期结算**：调用 `assign_job("a", "tok-inf", "epoch", slot="infer")` 领取绑定 Flow 的推理任务时，严格按 `worker → Flow → job` 顺序仅执行一次 `lock_workflow` 与一次 `lock_job`，不再在 `_claim_job` 内重复读取 `jobs` 或重查已锁定的 `workers` 主行；通用推理（`flow_id=None`）不取 Flow 锁；若领取时已超过 `deadline_at`，仍直接结算为 `failed`（`execution_timeout`）且不占用推理槽位。
- **并发竞争与不可领取边界**：多个连接竞争同一未绑定 `INITIAL` 目录时，`flow_executions` 的 `ON CONFLICT ... WHERE released_at IS NOT NULL` 竞争保护保持不变，失利方跳过该候选而不误占错误代次；非 `queued` 作业不会被重复领取。
- **准备重试重排与失败分流**：`defer_preparation` 命中可重试分支时，在同事务内复用 `_lock_preparation` 已锁定的 `Flow` 与 `Job` 完成重排与 `ASSIGNMENT_REQUEUED` 账本写入，不再重查 `flows`/`jobs` 或嵌套调用 `lock_workflow`，返回 `JobState.QUEUED` 且释放 `workers.current_job_id`；重试窗口耗尽时仍写入控制端 `Failed` 终态并返回 `JobState.FAILED`；`reject_assignment` 仍独立校验 `dispatch_authorized_at >= binding.bound_at` 与未确认停止请求，不与 `defer_preparation` 合并。
- **未确认 PR 效果统一归口**：当某 Attempt 存在已发出但无回执的 `pull_request` 效果时，`ResultStore.has_unconfirmed_pr_effect(attempt_id)` 返回 `True`，`FlowStore.try_archive` 保持 `FINALIZING` 不归档，[子任务完成确认](../../app/controler/workflow/completion.py#L43) 拒绝确认（`completion_unavailable`）；写入回执后返回 `False`，两条路径恢复放行。
- **推理巡检与批次创建**：`InferenceStore.sweep_inference` 在已锁定作业上直接评估取消条件并直接获取结算后的状态，不再在循环内嵌套重锁同一作业或额外回读 `get_job`，返回完全相同的 `(requeued, failed)` 计数；`ReviewStore.create_batch` 与 `_claim` 保持返回的 `ReviewBatch` 内容不变，移除多余的二次回读。
- **架构边界不变**：[包边界测试](../../tests/test_boundaries.py) 继续全部通过——`app/persistence` 不引入 `app.controler`、`app.worker` 或 `githubkit`，持久层模块间保持顶层导入且无环，`app/persistence/flows.py` 仍是运行时 `flows` 表写入的唯一所有者。

## 跨模块接口与行为

跨模块公共边界仅有一处新增归口和两处零生产外部依赖的方法移除，其余仓储公开方法签名与事务语义全部保持不变：

```python
# app/persistence/results.py
class ResultStore(Repository):
    def has_unconfirmed_pr_effect(self, attempt_id: int) -> bool: ...
```

1. **未确认 `pull_request` 效果检查归口到 `ResultStore`**：
   - 契约所有者为 [ResultStore](../../app/persistence/results.py)（与 `UNCONFIRMED_EFFECT_SQL` 同处一个模块）。
   - [FlowStore.try_archive](../../app/persistence/flows.py#L575) 用 `ResultStore(tx).has_unconfirmed_pr_effect(flow.required_attempt_id)` 替代内联 SQL；[confirm_locked](../../app/controler/workflow/completion.py#L43) 直接调用 `ResultStore(tx).has_unconfirmed_pr_effect(child.required_attempt_id)`，移除仅有一处调用的 [CompletionStore.pending_pr](../../app/persistence/completion.py#L74)。
   - 依赖方向保持单向无环：`flows.py` 原已顶层导入 `app.persistence.results`，`controler/workflow/completion.py` 单向依赖持久层，`app/persistence/completion.py` 不再需要 `UNCONFIRMED_EFFECT_SQL`。
2. **移除过时单绑定兼容方法 `FlowStore.get_worker_execution`**：
   - [FlowStore.get_worker_execution](../../app/persistence/flows.py#L516) 生产代码零调用，仅被 [worker_fixtures.py](../../tests/worker_fixtures.py#L183) 与 [workspace_fixtures.py](../../tests/workspace_fixtures.py#L28) 两处测试夹具使用。移除后，这两处夹具改用已有的 `FlowStore.get_worker_executions(worker_id)` 按 `workspace` 匹配。
3. **同事务锁与快照透传（保持公开签名不变）**：
   - [AssignmentStore](../../app/persistence/assignments.py)：`_assign_coding` 捕获并传递已锁定的 `Job`、`Flow` 及 `(workspace, generation)`；`_assign_inference` 按 `worker → Flow → job` 单次加锁后传递已锁定的 `Job` 与已持锁的 `WorkerRecord`；`_claim_job` 不再重复调用 `JobStore.get_job`、`lock_job`、`get_flow_execution` 或查询 `workers`。工作区/准备加锁辅助方法保留并返回 `lock_workflow` 取得的 `Flow` 给 `_accepts_assignment` 和 `observe_session`；`defer_preparation` 复用已持锁状态直接执行重排，不再通过 `requeue_assignment` 重读作业并嵌套重锁。
   - [JobStore](../../app/persistence/jobs.py)：`unapplied_result_ceiling` 与 `list_unapplied_results` 共享模块级未应用结果过滤常量，公开签名不变。
   - [InferenceStore](../../app/persistence/inference.py)：`sweep_inference` 在已锁定 `Job` 上直接完成取消判断，并复用 `settle_inference` 的结算状态，不再嵌套重入 `inference_needs_cancel` 或额外回读 `get_job`。
   - [ReviewStore](../../app/persistence/reviews.py)：`create_batch` 以单条 `INSERT ... RETURNING` 返回 `ReviewBatch`，`_claim` 仅在挂载派生 `job` 后更新返回对象，消除冗余回读。
4. **文档同步与兼容边界**：
   - 同步更新 [架构简表](../architecture/simplified-architecture-table.md#L92)，移除 `_assign_coding` 与 `_claim_job` 同事务重复读锁的遗留说明，反映单次加锁透传行为。
   - 无需数据库迁移或协议升级。显式保留以下历史兼容与稳定入口：[Store](../../app/persistence/store.py)（供 `app/cli.py`、`app/live_smoke.py` 和 24 个测试文件使用）、[records.py](../../app/persistence/records.py) 的 `required` 重导出、`flow_executions.repo_identity` 空串写入、`stored_job_kind`/`WRITABLE_JOB_SQL`/`RESOURCE_JOB_SQL` 历史作业兼容，以及 [FlowStore.release_flow_execution](../../app/persistence/flows.py#L525) 的独立加锁契约（同时是 [test_workspace_inventory.py](../../tests/test_workspace_inventory.py#L474) 的故障注入接缝）。

## 备选方案与取舍

- **移除 `Store` 或大量内联仓储单语句查询方法**：全包盘点出的单语句方法绝大多数是数据表的唯一对外查询契约（如 `JobStore.get_job`、`FlowStore.get_flow`、`MergeStore`、`FileLinkStore`、`NotificationStore`、`ToolCallStore`），`Store` 承担 CLI 与测试的统一事务组装。删除会把表结构与 SQL 泄露到上层服务和测试，得不偿失。
- **合并 `ReconcileStore` 中 PR 与反馈的平行方法（`seed`/`feedback_seed`、`due`/`feedback_due`、`get`/`feedback_get`、`failed`/`feedback_failed`）**：[reconciliation.py](../../app/persistence/reconciliation.py) 已共享 `_DUE_CHECKS`、`_CHECK_BY_SOURCE` 和 `_record_failure`，两组方法分别返回 `ReconcileState` 与 `FeedbackCheck` 并采用不同资格谓词；强行合并为带模式标志的泛化入口会破坏强类型边界并波及约 40 处调用。
- **合并结构相似但语义不同的围栏与恢复谓词**：`reject_assignment` 与 `defer_preparation` 分别约束已授权派发拒收与准备阶段读失败；`reopen_blocked`、`release_flow_execution`、`_JOB_WAIT`、`has_pending_result` 在 `RESOURCE_JOB_SQL`、`dispatch_authorized_at`、跨 Attempt 范围上各有精确边界；[metrics.py](../../app/persistence/metrics.py#L19) 的未应用结果指标不加 `WRITABLE_JOB_SQL` 与 `state='running'` 限制。强行复用同一谓词会引入脆弱参数或语义回归。
- **删除仅测试调用的 `StopStore.pending` 与 `WebhookStore.event_seen`**：[StopStore.pending](../../app/persistence/stops.py#L85)（4 行）和 [WebhookStore.event_seen](../../app/persistence/webhooks.py#L135)（4 行）分别被 48 处和 22 处测试引用；前者改动面大且几乎不减少生产复杂度，后者封装了 `events.recorded_at IS NOT NULL` 语义，保留可避免测试散写原始 SQL。
- **在 `FlowStore.try_archive` / `archive_attempt` 内绕过 `release_flow_execution`**：归档属低频路径，且现有测试通过 monkeypatch `FlowStore.release_flow_execution` 注入释放失败；保留原调用避免破坏既有测试接缝或引入隐式双路径。
- **当前方案的取舍**：放弃为了压低代码行数而拆解稳定仓储契约的做法，只收敛有明确数据库往返冗余或真实跨文件 SQL 重复的位置，以极低回归风险换取清晰的单点职责与更干净的事务热路径。
