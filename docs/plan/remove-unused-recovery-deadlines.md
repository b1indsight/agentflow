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

### 003 由控制端重新派发中断的 Archive 清理（已由修订 004 取代）

Worker 重连时只用 `resume` 接回原进程中的执行，用 `replay` 补传已有结果。对原进程已丢失、尚无结果的工作区归档作业，改由控制端核验后重发冻结的清理命令。保留修订 001 的数据库约定。

#### 验收示例（预期，尚未运行）

沿用[工作树移除后崩溃的场景](../../tests/test_workspace_archive.py#L163-L189)。控制端已派发 Job 10，原 Worker 已记录清理意图、移除工作树，但还没写入结果就退出。用同一根目录重启 Worker，以下是重连时预期的消息顺序。

```text
worker-a -> control   Register: job=10 token=token-10 state=started executor_active=false
control -> worker-a   Registration complete, no resume for job 10
control -> worker-a   worker.execute: job=10 token=token-10 task=archive flow=3 attempt=7 delivery_version=2
worker-a -> control   ArchiveResult: cleanup=already_absent
```

当前 [Worker 会从日志重建分配](../../app/worker/state/execution.py#L121-L134)。改动后，仅注册或收到 `resume` 不得启动清理。重派消息丢失后再次重连仍能完成。重复投递不会并发清理，控制端只应用一次结果。若目录已换代、归属不符或缺少释放证据，不能把目录缺失当成成功，也不能触碰新占用者。

#### 跨模块接口与行为

- [注册与派发](../../app/controler/workers/callbacks.py#L697-L757)。优先处理停止请求、已收到的结果和已有终态。活执行器按原流程接回。仅对原 Worker 报告已启动、无活执行器且没有结果的 Archive，注册后通过 `worker.execute` 重发原命令。断线或超时本身不授权重派。普通编码作业丢失执行器仍保持阻塞。
- [授权与结果](../../app/controler/workflow/archive.py#L73-L109)。发送前按当前连接核验原 Job、令牌、未释放的工作区及代次、当前 Attempt、已合并的交付版本和冻结的 ArchiveTask。存在待确认停止、执行冲突、结果或身份变化时不派发。保留原始启动时间，首次 Started 丢失时也必须通过相同核验。继续校验归档回执。控制端本地的[合并通知](../../app/persistence/jobs.py#L166-L181)和独立的会话归档作业不参与重派。
- [Worker 执行](../../app/worker/execution/lifecycle.py#L200-L220)。移除从持久记录重建命令并启动执行器的逻辑。只在收到明确的派发后，核对完整任务、令牌、工作区与原日志，再使用已有的[幂等释放操作](../../app/worker/workspace/workspaces.py#L428-L489)。已完成的任务只重放结果，清理期间保留释放证据，确认回执不得再次操作目录。
- [通信协议](../../app/contracts/protocol/execution.py#L183-L195)。移除 `RecoveryDescriptor.archive_resume`，沿用现有的注册、派发和回执消息。协议[拒绝额外字段](../../app/contracts/protocol/common.py#L13-L31)，拟从 v52 升到 v53，控制端与 Worker 协调升级。保留现有 SQLite 日志及 PostgreSQL 数据。同步更新[恢复说明](../feature-walkthroughs/recovery.md)、[执行记录说明](../architecture/worker-storage.md)和[架构导读](../architecture/roadmap.md)。

#### 未采用的方案

- 仅移除 `resume` 例外会让中断的清理永久等待。仅重发消息也不够，[重复派发处理](../../app/worker/transport/state.py#L355-L368)当前会跳过已启动的作业。
- 同一 Job 每次换新令牌会与已落盘的[释放意图](../../app/worker/workspace/workspaces.py#L449-L463)冲突。保留原 Job、令牌及目标，在新连接上重新授权，无需放宽过期命令检查。

### 004 清理失败后新建 Archive Job（已批准）

本修订取代[修订 003](#003-由控制端重新派发中断的-archive-清理已由修订-004-取代)。幂等的是同一工作区的清理操作。旧 Job 以失败结束，控制端为同一个清理目标创建新 Job，按正常派发流程签发新令牌。

#### 验收示例（预期，尚未运行）

沿用[删除工作树后中断的用例](../../tests/test_workspace_archive.py#L163-L189)，把手工构造的重试换成控制端派发。

```text
worker-a -> control   Failed: job=10 token=token-10
control -> worker-a   ACK: job=10 state=failed
control -> worker-a   worker.execute: job=11 token=token-11 task=archive
worker-a -> control   ArchiveResult: job=11 cleanup=already_absent
```

若 Job 10 删除目录前就失败，Job 11 正常完成清理。重复收到 Job 10 的失败回执只产生一个后继 Job。旧回执不能结束 Job 11，已成功的清理只补传结果。

#### 跨模块接口与行为

- 取消 [Worker 从本地日志重建并启动旧 Archive](../../app/worker/state/execution.py#L121-L134) 的例外。进程重启时，已启动但没有终态、没有待处理停止请求的中断清理按失败收尾，沿用[失败回执与确认](../../app/worker/state/execution.py#L328-L357)。保留工作区归属和清理证据。普通断线时仍在运行的执行器、普通编码作业和已完成结果沿用原流程。
- 控制端在[提交失败结果](../../app/controler/workflow/results.py#L372-L385)时为仍需清理的原工作区[创建新的 Archive Job](../../app/persistence/jobs.py#L124-L164)。新 Job 使用原 Worker、Flow、Attempt、交付版本、工作区和代次。归属变化或停止未确认时不能派发。合并通知、GitHub 副作用和会话归档不触发工作区重试。
- 无需新增消息。保留 v52 的 [`archive_resume` 字段](../../app/contracts/protocol/execution.py#L183-L195)兼容旧消息，停止用它请求或授权跨进程恢复。无需改库。

#### 未采用的方案

重发旧 Job 需要为已启动的重复消息增加例外。同一 Job 换令牌也会被拒绝。[现有清理逻辑](../../app/worker/workspace/workspaces.py#L449-L463)允许更新的 Job 在原工作区上沿用释放证据，直接使用新 Job 即可。

### 005 由失败回执触发新的清理 Job（已实施）

按修订 004，Worker 重启时将中断的归档清理记为失败，控制端在提交失败结果的同一事务中创建后继 Job。首次重试可以立即派发，连续失败时沿用现有退避规则，避免目录持续不可清理时反复占用 Worker。后继 Job 排队和执行期间保留绑定。原任务的回执只能确认原任务，控制端仍会在派发前核对原工作区和交付版本。[恢复流程](../feature-walkthroughs/recovery.md#归档清理中断后如何重试)

### 006 移除 Worker 工作区归档任务（删除范围已确认，协议升级待确认）

[当前合并流程](https://github.com/b1indsight/agentflow/blob/60cac084df01cd0c6d7764424e86c68dcbbfd189/app/controler/workflow/lifecycle.py#L259-L265)已经通过停止原执行回收工作区。[修订 004](#004-清理失败后新建-archive-job已批准)的验收场景需要[手动创建第一个 Worker Archive Job](https://github.com/b1indsight/agentflow/blob/60cac084df01cd0c6d7764424e86c68dcbbfd189/tests/test_archive_recovery.py#L27-L45)。按本次确认的范围，删除这条执行路径和修订 005 新增的重试。修订 002 的数据库列和读写约定保持不变。

#### 验收示例（预期）

从[仍有编码进程的真实合并场景](https://github.com/b1indsight/agentflow/blob/60cac084df01cd0c6d7764424e86c68dcbbfd189/tests/test_archive_worker_recovery.py#L135-L164)出发，先暂缓停止回执，再让原 Worker 完成停止。

```python
await route_merge(store, flow)
assert store.flows.get_flow(flow.id).state is FlowState.ARCHIVED
assert store.stops.pending("worker-a").job_id == job.id
(notice,) = (j for j in store.jobs.list_jobs(flow.id) if j.kind is JobKind.ARCHIVE)
assert notice.assigned_worker_id is None
assert notice.result_payload["terminal"]["type"] == "merge_archive"
```

- 原工作区保持占用，直到收到匹配的停止回执。确认后只推进原槽位的代次，保留未提交修改。重复合并对账、Worker 重启都不会派发 `worker.execute(task.kind="archive")` 或创建清理重试。
- [会话归档](https://github.com/b1indsight/agentflow/blob/60cac084df01cd0c6d7764424e86c68dcbbfd189/tests/test_console_archive.py#L358-L373)断线后仍可重新领取同一 Job，旧连接的回执不能结束新调用。普通编码断线恢复保持原行为。
- 即使库中存在旧的排队清理任务，Worker 也无法领取。新协议拒绝旧清理命令、清理结果和 `archive_resume`。历史 [PostgreSQL 回执](https://github.com/b1indsight/agentflow/blob/60cac084df01cd0c6d7764424e86c68dcbbfd189/tests/test_receipts.py#L120-L154)及 [Worker 日志](https://github.com/b1indsight/agentflow/blob/60cac084df01cd0c6d7764424e86c68dcbbfd189/tests/test_worker_sqlite.py#L109-L127)仍能读取并核对原摘要，读取不会触发执行。

#### 跨模块接口与行为

- 控制端保留 [`JobKind.ARCHIVE` 本地合并通知](https://github.com/b1indsight/agentflow/blob/60cac084df01cd0c6d7764424e86c68dcbbfd189/app/persistence/jobs.py#L183-L199)及其 GitHub 副作用。移除 Worker 清理的领取、准备、冻结、恢复判定、结果应用和失败重试。移除 Worker 的归档执行器分支、专用日志处理及仅由它调用的工作树删除逻辑。保留 `worker.stop`、`worker.flow_archived`、工作区归属和代次校验。
- 拟将 [Control 与 Worker 协议](https://github.com/b1indsight/agentflow/blob/60cac084df01cd0c6d7764424e86c68dcbbfd189/app/contracts/protocol/messages.py#L171-L178)一起升级到 v53。在线 `ExecutionTask`、`ExecutionResult` 去掉 `archive` 分支，`RecoveryDescriptor` 去掉 `archive_resume`。历史结果类型仅用于读取持久化数据。保留数据库结构，沿用[无遗留 Worker 清理任务的升级前提](../operations/upgrade.md#L37-L41)，不补发任务或改写旧回执。
- 实施时同步更新[架构导读](../architecture/roadmap.md)、[执行记录说明](../architecture/worker-storage.md)、[断线恢复示例](../feature-walkthroughs/recovery.md)及升级说明。

#### 未采用的方案

保留 v52 兼容字段可以避免协调升级，但要继续接受已退役的协议内容。v52 的[消息发送器](https://github.com/b1indsight/agentflow/blob/60cac084df01cd0c6d7764424e86c68dcbbfd189/app/communication/session.py#L428)连普通编码的恢复记录也会发送 `archive_resume=false`。在同一版本直接删除该字段会使[严格校验](https://github.com/b1indsight/agentflow/blob/60cac084df01cd0c6d7764424e86c68dcbbfd189/app/contracts/protocol/common.py#L28-L31)拒绝旧 Worker 的注册。升级到 v53 可在连接时明确区分版本，代价是两端需要一起更新。

### 007 移除旧工作区清理并升级到 v53（已实施）

修订 006 取代修订 004 和 005 的工作区清理设计。控制端和 Worker 协调升级到 [v53](../../app/contracts/protocol/common.py#L13)。[执行协议](../../tests/test_protocol.py#L232-L243)不再接受旧清理命令或结果，注册消息不再携带 `archive_resume`。控制端不再派发、恢复或重试旧清理作业，Worker 移除了归档时删除工作树的实现。

[合并通知、停止和会话归档](../feature-walkthroughs/recovery.md#合并后如何回收工作区)各自完成。保留[历史收件记录](../../tests/test_receipts.py#L47-L58)与 [SQLite 执行证据](../../tests/test_worker_sqlite.py#L109-L128)，旧清理记录不参与启动恢复。沿用修订 002 的数据库约定。
