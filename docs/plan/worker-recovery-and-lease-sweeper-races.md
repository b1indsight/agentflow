# Worker 重连时只应用一次结果，并回收缺少租约的旧分配

[Issue #10](https://github.com/b1indsight/agentflow/issues/10) 跟踪 [PR #8](https://github.com/b1indsight/agentflow/pull/8) 的五个恢复场景。目标是让已完成的执行能重放、已收到的结果能重试、新连接能继续领取任务，并让从未获准执行的旧分配在重启后退出 `running`。

主线已有结果事务、执行日志和回收锁。保留这些保护，用确定性测试验证并发时的行为。已知缺口是缺少租约的旧分配。[启动恢复](../../app/persistence/workers.py)只给可能已执行的工作区任务设置恢复期限，[扫描](../../app/persistence/assignments.py)又要求租约或恢复期限到期。两个时间都为空且原 Worker 不再上线时，任务会一直占位。

## 验收演示

在隔离的 PostgreSQL 测试库里，沿用[租约测试](../../tests/test_store.py)的固定时钟和分配夹具。只创建一个已领取、尚未授权派发的工作区 Job，无结果、无停止请求。模拟旧数据并按[控制端启动顺序](../../app/controler/runtime.py)调用恢复入口。以下为预期行为。

```python
store, clock = lease_store
flow = store.flows.create_flow("owner/legacy", 32, installation_id=None)
job = enqueue_job(store, flow.id, JobKind.INITIAL)
register_worker(store, "w", repo=flow.repo, epoch="old")
claimed = JobSchedulingService(store.database).assign_job("w", "token", "old")
assert claimed is not None and claimed.id == job.id
store.database.exec("UPDATE jobs SET lease_expires_at=NULL WHERE id=%s", (job.id,))

store.init_db()
store.workers.recover_abandoned_assignments()
first = store.jobs.get_job(job.id)
assert first is not None and first.lease_expires_at == clock.now
clock.now += timedelta(seconds=1)
store.workers.recover_abandoned_assignments()
assert store.jobs.get_job(job.id).lease_expires_at == first.lease_expires_at
assert store.assignments.sweep_expired_assignments() == (1, 0)
restored = store.jobs.get_job(job.id)
assert restored.state is JobState.QUEUED
assert restored.assignment_token is None and restored.assigned_worker_id is None
assert store.assignments.sweep_expired_assignments() == (0, 0)
```

当前首次扫描会返回 `(0, 0)`。修复后，原槽位不再指向该 Job，原令牌无法启动它，新分配可用新令牌领取同一个 Job。再次重启不会重复产生重排事件。

## 并发与失败边界

用事件、任务完成回调和 PostgreSQL 独立连接的行锁控制顺序。超时只用来发现死锁。

| 场景 | 控制顺序和预期结果 |
| --- | --- |
| 应用期间接管 | 旧连接收件后，在本地事务提交前暂停应用。同一 Worker 用新 epoch 注册并重放同一结果，再恢复提交。只出现一次业务状态变更，摘要、应用时间稳定。旧连接不能确认，新连接可确认。不同摘要被拒绝。参见[并发应用测试](../../tests/test_result_recovery.py)。 |
| 断线期间执行完成 | 在任务已结束、完成回调尚未运行时生成注册报告。成功和失败都应读到已持久化的终态与相同摘要。模拟首次写入失败，下一次恢复可重试。保留[注册后到就绪前完成的用例](../../tests/test_worker_client.py)，确认只执行一次，确认前可以补传。 |
| 收件后过期 | 在[扫描等待 Worker 锁时提交结果](../../tests/test_recovery_decisions.py)，让租约和恢复期限均已到期。第一条应用抛异常，第二条仍完成。再次扫描不能终结第一条，撤掉故障后[下一轮恢复](../../tests/test_recovery_concurrency.py)能应用原结果。 |
| 扫描与重连 | 分别让新连接、扫描先持有 Worker 锁。释放后核对当前 epoch、在线状态、库存和槽位，实际领取一个任务。旧分配清理和迟到的旧连接断线通知都不能释放新任务。 |
| PostgreSQL 升级和重启 | 用上述演示验证回填幂等。对照组覆盖已有有效租约、已授权但未收到 Started、已启动、已收件、待确认停止、推理任务及只读历史。有效租约不变，可能执行过的任务不重排，停止未确认时不释放槽位，其他类别沿用各自策略。 |

## 职责与兼容范围

- [WorkerStore.recover_abandoned_assignments()](../../app/persistence/workers.py) 在控制端启动事务持有 Worker 锁后，按现有 Worker、Flow、Job 顺序处理旧数据。仅对可写、已分配、使用工作区的 `running` Job，在 `started_at`、`dispatch_authorized_at`、`result_received_at`、`result_applied_at` 和 `lease_expires_at` 均为空时，将租约到期时间补为本次启动时间。重连和普通断线不做回填。
- [AssignmentStore.sweep_expired_assignments()](../../app/persistence/assignments.py) 继续调用[恢复策略](../../app/domain/recovery_policy.py)和 [JobStore.recover_locked](../../app/persistence/jobs.py)。回填只补时间。扫描在锁内检查结果和停止请求，按 Worker、工作区、代次和 Job 精确清理旧槽位，保留新连接的状态和 Flow 绑定。
- [WorkerExecution.recovery()](../../app/worker/execution/lifecycle.py) 在生成描述前收割已完成任务，由 [ExecutionState](../../app/worker/state/execution.py) 持久化终态。写入失败时保留执行结果供重试，不能向控制端报告已丢失。范围限于有持久日志的工作区执行。
- [WorkerCompletion](../../app/controler/workers/completion.py) 按当前连接接收和确认结果。[ResultApplication.apply(job_id)](../../app/controler/workflow/results.py) 在锁内复核分配令牌和摘要，将本地业务变更与应用标记一起提交。已应用时返回原状态。逐条恢复保留失败收件供下轮重试。外部写入沿用已有操作记录与核对机制。
- 保持公开签名、协议、表结构和 Worker 日志格式不变。回填只适用于[正常启动支持的数据库](../../app/persistence/database.py)，保留[旧版离线迁移](../../scripts/migrate_flow_attempts.py)对未结清执行的拒绝条件。实施时更新[组件职责](../architecture/components.md)和[恢复演练](../feature-walkthroughs/recovery.md)，链接对应测试。

## 方案取舍

- 仅按 `started_at IS NULL` 重排会重复派发已获授权、启动通知尚在途的执行。启动时直接清空分配还会绕过停止确认和 Flow 状态转换。选择补到期时间，代价是等待下一次扫描。
- 把所有空租约视为过期会改变其他任务的正常语义。启动时限定回填范围，保留正常扫描条件。
- 增加一套独立的完成标记会把本地业务提交和结果完成拆开，重现接管窗口。继续使用现有事务和摘要校验，通过跨连接重放验证一次提交。
