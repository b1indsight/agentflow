# 只在 Job 上记录恢复期限

移除 `flow_executions.recovery_deadline`、对应的 `FlowExecution` 字段和从未赋值的 `WorkerView.recovery_deadline`。[恢复判定](../../app/domain/recovery_policy.py#L39-L55)继续使用 `jobs.recovery_deadline`。保留现有的租约、重连、超时和工作区释放规则。

## 1. 初始方案

### 验收示例（预期，尚未运行）

在隔离的 PostgreSQL 库中，分别对新建库和升级后的 v3 库执行以下查询。当前会返回两行，预期只返回 `jobs`。

```sql
SELECT table_name FROM information_schema.columns
WHERE table_schema = current_schema() AND column_name = 'recovery_deadline'
  AND table_name IN ('flow_executions', 'jobs');
```

沿用[已启动作业的断线场景](../../tests/test_store.py#L617-L673)。让 `worker-1` 在连接 `epoch-1` 上启动 Job，恢复宽限期设为 90 秒，固定时钟为 `now`。用同一数据库构造 `service = ControlService(database=store.database)`，断线时检查 Job 和控制端返回的对象。

```python
store.workers.worker_disconnected("worker-1", "network lost", "epoch-1")
job = store.jobs.get_job(queued.id)
assert job is not None
assert job.recovery_deadline == now + timedelta(seconds=90)
(worker,) = service.list_workers()
(binding,) = worker.executions
assert "recovery_deadline" not in worker.model_dump()
assert "recovery_deadline" not in binding.model_dump()
```

- 当前两个对象都包含该键，Worker 上的值为 `None`。预期删除两处键后，原 Worker 仍能在期限内用新连接恢复同一 Job，旧连接的心跳仍被拒绝。
- 再次断线且没有结果或停止回执时，推进 91 秒并扫描。Job 保持运行，Flow 进入阻塞，原绑定未释放。另用[已完成 Job 的空闲绑定](../../tests/test_store.py#L675-L704)验证超过宽限期后绑定仍在，工作区和代次不变。

### 跨模块接口与行为

- [持久层](../../app/persistence/flows.py#L374-L384)不再查询绑定的恢复期限。建立或复用绑定、Worker 断线、控制端重启和结果落库时都停止写这列。保留 Job 的期限写入和清除、结果确认及槽位释放检查。恢复测试只对 Job 设置到期时间。
- [控制端的 Worker 列表](../../app/controler/workflow/service.py#L502-L520)和嵌套的绑定均移除该字段。[CLI](../../app/cli.py#L220-L244)展示的工作区、代次和 Flow 保持不变。同步修正[断线恢复说明](../feature-walkthroughs/recovery.md#L11)，沿用[现有 Job 超时判定](../architecture/overview.md#L46-L70)。无需修改 Worker 通信协议。
- 新库不再建该列。已有 v3 库可暂留旧列，新代码忽略其值。升级时按[冷备与恢复指引](../operations/backup-restore.md)先在副本验证，停止旧控制端及其他写入方后，在目标 schema 离线执行 `ALTER TABLE flow_executions DROP COLUMN IF EXISTS recovery_deadline`，再人工切换到新版。核对上面的查询、原绑定及 Job 期限，并验证重复初始化不会重建该列。旧代码仍会读写该列。回退前先停写并核对切换后的数据，恢复旧版所需的可空 `TIMESTAMPTZ` 列后再启动旧版。若需恢复原列值，从升级前备份核对，避免覆盖新写入。
- 将这次人工升级步骤写入[升级指引](../operations/upgrade.md)。旧镜像声明且业务库仍有该列时，[自动更新器](../deployment/server-update.md#L49-L59)会在停服前拒绝切换，保留这项保护。

### 未采用的方案

- 只移除模型字段会留下断线时批量更新绑定和完成结果时回写绑定的 SQL，删列后这两条路径都会失败。
- 服务启动时自动删列会丢弃旧版仍能读取的数据，也无法通过[镜像更新前的列检查](../../scripts/server_update/column-check.py#L160-L166)。离线清理需要一次人工切换，但可以先验证备份和回退路径。

## 2. PR 变更时间线

### 001 保留数据库列，停止应用读写（已批准）

本修订取代[初始方案](#1-初始方案)中的删列、离线迁移和回退步骤。新库和已有库都保留 [`flow_executions.recovery_deadline` 的可空列定义](../../app/persistence/schema.py#L175-L183)，无需修改数据库或升级流程。

- **验收示例**。在新库和已有 v3 库上运行上面的列查询，均应返回 `flow_executions` 和 `jobs`。用已有非空绑定期限的旧库副本复现断线、重连和结果落库，旧值应保持不变。沿用上面的 Python 示例，Worker 和绑定均不返回该字段，已启动 Job 的期限仍为断线后 90 秒。超时后仍保留工作区绑定。
- **接口与行为**。移除 `FlowExecution.recovery_deadline` 和 `WorkerView.recovery_deadline`。查询绑定时不读取该列，复用绑定时不清空它，断线、控制端重启和结果落库时也不更新它。移除测试中对该列的写入和对绑定期限的断言。保留 `jobs.recovery_deadline` 的读写和恢复判定。
- **取舍**。保留列可以避免触发[自动更新器的删列检查](../deployment/server-update.md#L49-L59)。历史值可能过期，不能用来判断当前恢复状态。

### 002 只在 Job 上维护恢复期限（已实施）

按修订 001 保留列定义和历史值，移除了绑定的查询字段、期限写入和两个模型字段。结果落库后根据更新行数判断是否继续检查槽位释放条件。[断线恢复](../feature-walkthroughs/recovery.md#场景一保留原工作端让它重新连接)仍按 Job 期限处理，超时不会释放绑定。
