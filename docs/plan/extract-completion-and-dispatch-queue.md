# Controller 执行结果与停止确认

把 Worker 结果和停止回执的生命周期交给 Completion，由 Execution 维护单条记录的状态，DispatchQueue 只管理队列顺序和索引。Worker 看到的协议、持久化结构、数据库原子校验、Workflow 结果事务和同 Flow 的派发顺序保持不变。范围限于 Controller 的 workers 包、相关测试和文档，不重构 Assignment。

## 验收示例

同一 Flow 的 A 已提交失败结果，B 在 A 后等待。沿用 [Worker 消息测试](../../tests/test_worker_handler.py) 的连接和消息构造方式，在连接写入 AcceptResultResponse 时暂停。以下为示意代码，write_started 和 resume_write 由测试连接控制。

```python
terminal, accept = wire.terminal_items(
    Failed(job_id=job.id, assignment_token=token, error="executor exited")
)
await callbacks.on_result(terminal, wire.worker_message(terminal, epoch=epoch))
ack = asyncio.create_task(
    callbacks.on_accept_result(accept, wire.worker_message(accept, epoch=epoch))
)
await write_started.wait()
entry = callbacks.dispatch.get(job.id, token)
assert entry is not None
entry.stopping(stop)
resume_write.set()
await ack
```

- 写入前 A 仍占队首。正常写入成功且没有 Stop 时才释放 A，B 才能派发。示例中 Stop 在写入期间登记，成功后只清除 A 的 Job 和执行回复路由，保留停止记录、已有回执及队首位置。普通停止回执完成持久化校验后仍等待 StopAccepted 写入成功。
- 结果事务未提交时不发送确认。应用结果期间登记 Stop 时不再发送结果确认。两类确认写入返回失败或抛错时都不释放记录、不提前结清恢复状态，重试成功只清理一次。
- 在等待应用或发送时替换执行记录，即使新记录复用相同键，旧操作也不能清理新记录、移除新路由或结清新执行。停止请求更换后旧回执同样失效。仅按键重查或无条件删除无法保证这一点。
- 重复消息沿用完整身份校验、幂等持久化和合法回复重放。回复缓存淘汰后，重传的历史停止回执与当前执行分开校验和确认。MissingExecution 保留注册清单或当前执行校验，原子确认通过后直接结清，无须第二次握手。

保留[停止协议](../../tests/test_stop_protocol.py)、[恢复](../../tests/test_worker_recovery.py)及[结果事务](../../tests/test_result_recovery.py)覆盖。将依赖旧私有方法的并发测试改为控制实际发送边界，补测上述等待期间的替换、失败和重试，检查两个索引、路由、恢复状态和后继顺序。

## 模块契约

- ServerCallbacks 继续接收和路由消息，判断是否可由 CriticalReplies 重放，负责发送、缓存与撤销回复路由。它把已解析的消息交给 completion.py，不把连接或 Dispatcher 交给 Completion。
- WorkerCompletion 接收结果、核对消息身份、记录结果并沿用现有用量通知和 Workflow 应用入口。与 WorkerRecovery 和心跳路径共用当前的持久化结果校验，保留 inbox 来源、摘要、终态及分配原子校验。通过现有 synchronize 和 RecoveryUpdate 同步恢复状态，区分收到结果与确认写入成功。
- 确认准备返回待发送的回复及其对应的执行身份。应用结果后重新读取提交状态，核对连接、分配、当前记录与 Stop。仅发送成功后调用完成操作，再核对记录身份、停止请求及回执，返回允许通信层撤销的路由。保留已提交结果无本地执行时的合法确认路径。
- WorkerCompletion 统一处理结果确认和执行拒绝提交后的释放。结果确认写入成功后，若原记录仍在且已登记 Stop，只调用原记录的 release_job()。否则在确认仍为原记录时将其移出队列。停止确认还需匹配原停止请求和回执。身份复核与本地状态变更之间不等待 I/O。
- Execution 封装绑定任务、派发、启动、登记停止、保存回执和释放 Job 等状态转换。入队后执行键与所属 Flow 保持不变。记录不持有队列引用，也不决定何时出队。
- WorkerRecovery 决定何时插入占位记录、绑定任务或撤销占位。停止路径可以先创建没有 Job 的记录。同一执行键已有记录时复用它，避免重复入队或改变原位置。现有任务申领和续租入口保持不变，由调用方从队列快照中选出待发送的 Job。
- DispatchQueue 只维护各 Flow 的 FIFO、跨 Flow 轮转和执行键索引。两个索引引用同一条 Execution，只有队列能修改索引。拒绝同键重复插入。删除按对象身份匹配，旧对象或已删除对象返回 False，两个索引均不变。移除最后一项时清除空队列。
- 归档和推理按所属 Flow 入队。Worker 级任务沿用 None 队列，技能同步按到达顺序插在普通任务之前。通信层决定哪些消息优先，队列提供保序的优先插入操作。补测轮转、优先顺序和同键替换后的安全删除。

接口示意，PreparedResult 和 PreparedStop 分别携带回复、关联记录及校验所需的身份信息。停止回执处理和发送成功后的操作返回需要撤销的回复标识。

```python
class WorkerCompletion:
    async def receive_result(self, item: ExecuteResult) -> None: ...
    async def prepare_result(self, item: AcceptResultRequest) -> PreparedResult | None: ...
    def receive_stop(self, item: StopResult) -> tuple[str, ...]: ...
    def prepare_stop(self, item: AcceptStop) -> PreparedStop | None: ...
    def sent(self, pending: PreparedResult | PreparedStop) -> tuple[str, ...]: ...
    def release_execution(self, entry: Execution) -> tuple[str, ...]: ...

class Execution:
    def bind(self, job: Job, inputs: ExecutionInputs | None) -> None: ...
    def dispatched(self) -> None: ...
    def started(self) -> None: ...
    def stopping(self, stop: StopIntent) -> None: ...
    def stopped(self, receipt: StopResult) -> None: ...
    def release_job(self) -> None: ...

QueueEntry = Execution | SessionArchiveCall | InferenceRequest | SyncSkills

class DispatchQueue:
    def enqueue(self, flow_id: int | None, entry: QueueEntry, *, index: int | None = None) -> None: ...
    def ensure(self, flow_id: int, job_id: int, token: str) -> Execution: ...
    def remove(self, flow_id: int | None, entry: QueueEntry) -> bool: ...
    def get(self, job_id: int, token: str) -> Execution | None: ...
    def heads(self) -> Iterator[tuple[int | None, QueueEntry]]: ...
    def entries(self, flow_id: int | None) -> tuple[QueueEntry, ...]: ...
    def executions(self) -> tuple[Execution, ...]: ...
    def rotate(self, flow_id: int | None) -> None: ...
```

显式传入 flow_id 以支持由 Job 指定所属 Flow 的推理请求。对 Execution，队列校验传入的 Flow 与记录一致。调用方通过 heads() 获取已占用的 Flow，通过查询和快照读取条目，不直接访问底层容器。

移除 callbacks 中重复的生命周期处理和 Execution 外部的直接字段写入。沿用[现有恢复设计](extract-worker-recovery.md)，同步更新[组件职责](../architecture/components.md)和[恢复流程](../feature-walkthroughs/recovery.md)中涉及确认的部分。

## 取舍

- 将结果和停止确认放进 DispatchQueue 会让队列理解业务协议。由 Completion 选择释放 Job 或移除记录，Execution 维护字段约束，队列只保证结构一致。
- 只搬移消息处理函数会让 Completion 同时管理传输、缓存与业务状态。分开准备和写入成功后的处理，多传递一次执行身份，能明确失败时保留哪些状态。
- 仅按 Job 和令牌删除无法分辨等待期间重建的记录。保留原记录引用并在队列内比较身份，可以同时保护两个索引，无需持锁跨越网络写入。
