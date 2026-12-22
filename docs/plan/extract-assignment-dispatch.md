# Controller 任务分派与启动确认

在每条 Worker 连接上由 AssignmentDispatch 统一处理分派授权、启动确认和启动前拒绝。当前这些规则散落在 Callbacks 的调度和消息处理路径中，尤其在等待失败结果提交时，连接、执行和停止请求都可能变化。提取后保留现有调度和消息顺序，确保旧请求只能释放自己的执行。范围限于 Controller 的 workers 包、相关测试和文档。协议、数据库、Worker 行为不变，不引入多实例租约或跨实例路由。

## 验收示例

沿用 [Worker 恢复测试](../../tests/test_worker_recovery.py) 的连接和消息构造方式。Flow 1 的任务 7 已获授权并发出，尚未收到 Started。Worker 拒绝执行，失败结果应用期间收到同一任务的 Stop。以下示例展示预期行为。

```python
entry = bind_recovered_job(server, JOB)
entry.dispatched()
error = ValidationErrorResult(
    **result_header(execution_call_id(7, "t7")), method="worker.execute",
    error={"code": "validation_error", "message": "message payload failed validation"},
)

async def commit(job_id):
    assert server.dispatch.get(job_id, "t7") is entry
    server.routes.forget_reply.assert_not_called()
    entry.stopping(Mock(job_id=7, flow_id=1, assignment_token="t7", request_id="stop"))
    server.jobs.get_job.return_value = APPLIED

server.assignments.reject_assignment = Mock(return_value=True)
server.results.apply.side_effect = commit
await server.on_error(error, wire.worker_message(error, epoch="epoch"))
assert server.dispatch.entries(1) == (entry,)
assert entry.job is None and entry.stop is not None
server.routes.forget_reply.assert_called_once_with(error.reply_to)
```

与现有行为一致，提交后只清理执行路由，Stop 继续占据队首。若结果尚未提交，抛出 ResultPending，保留执行和路由。若连接失效或持久化的 Worker、令牌不匹配，要求恢复。若等待期间队列换入同任务同令牌的新 Execution，保留新记录及其路由。

## 跨模块契约

Callbacks 创建每连接一个 AssignmentDispatch，与 WorkerRecovery 和 Completion 共用同一个 DispatchQueue。Execution 是队列中每次执行的唯一状态记录。AssignmentDispatch 使用连接的 Worker 身份、原始 epoch、会话状态和现有存储与业务服务，不持有 Callbacks 或另建执行索引。以下为接口草图。

```python
class AssignmentDispatch:
    def prepare_dispatch(self, entry: Execution) -> ExecuteRequest | None: ...
    def started(self, job_id: int, token: str) -> None: ...
    async def rejected(self, entry: Execution) -> StopIntent | tuple[str, ...]: ...
```

- Callbacks 选择有输入且无 Stop 的队首，保留推理交替、归档、技能同步及每轮发送上限。prepare_dispatch 调用 AssignmentStore.authorize_dispatch。授权过期时，只有协调器确认已退役的任务可移除并返回 None，由 Callbacks 唤醒并继续扫描。其余失效授权触发协议错误。成功时同步按原顺序轮转该 Flow、构造请求、标记已分派。Callbacks 注册回复路由后发送，再更新公平调度标记。丢失 Started 时，已授权的任务仍按可能已发出处理，禁止当作未发送任务重排。
- Callbacks 从 Started 提取任务和令牌。started 核对等待启动的执行、停止状态及 Completion.validate_active，再由 AssignmentStore.start_assignment 原子校验并写入。成功后依次调用协调器通知 Workflow、标记 Execution 已启动、更新 WorkerRecovery。过期或重复确认不能再次通知。
- Callbacks 校验消息 epoch、方法及回复 ID，只将匹配的待启动执行交给 rejected。已有 Stop 时返回空路由，拒绝消息不能证明已停止。若 reject_assignment 写入失败，查询该 Worker 对应任务的待停止请求并返回给 Callbacks 发起停止，否则触发协议错误并要求恢复。
- 写入成功后等待 ResultApplication.apply，重读任务确认失败结果已提交，复核原连接仍有效、Worker 和令牌匹配。由 Completion.release_execution 检查队列对象身份并保留并发 Stop。Callbacks 只注销返回的路由。沿用存储层的原子校验和现有错误处理，无需迁移或兼容包装。

实现时同步更新[组件职责](../architecture/components.md)和[架构简表](../architecture/simplified-architecture-table.md)，在[恢复流程](../feature-walkthroughs/recovery.md)中关联上述竞争场景的测试。回归覆盖授权过期、Started 丢失、取消与拒绝写入竞争、提交与连接替换，以及多 Flow 轮转和推理交替。

## 备选方案

仅拆分 Callbacks 私有方法仍让协议处理承担分派生命周期。另建待启动表需要与恢复和停止路径同步，存在旧请求误删新执行的风险。选择共享队列并返回停止意图或待注销路由，代价是 Callbacks 需要区分两种返回值，但发送和路由仍由连接统一管理。
