# Controller 执行结果与停止确认

把 Worker 结果和停止回执的生命周期交给 Completion，让 DispatchQueue 独占执行记录的修改权。Worker 看到的协议、持久化结构、数据库原子校验、Workflow 结果事务和同 Flow 的派发顺序保持不变。范围限于 Controller 的 workers 包、相关测试和文档，不重构 Assignment。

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
callbacks.dispatch.stopping(stop)
resume_write.set()
await ack
```

- 写入前 A 仍占队首。正常写入成功且没有 Stop 时才释放 A，B 才能派发。示例中 Stop 在写入期间登记，成功后只清除 A 的 Job 和执行回复路由，保留停止记录、已有回执及队首位置。普通停止回执完成持久化校验后仍等待 StopAccepted 写入成功。
- 结果事务未提交时不发送确认。应用结果期间登记 Stop 时不再发送结果确认。两类确认写入返回失败或抛错时都不释放记录、不提前结清恢复状态，重试成功只清理一次。
- 在等待应用或发送时替换执行记录，即使新记录复用相同键，旧操作也不能清理新记录、移除新路由或结清新执行。停止请求更换后旧回执同样失效。当前的按键重查或无条件删除无法保证这一点。
- 重复消息沿用完整身份校验、幂等持久化和合法回复重放。MissingExecution 保留注册清单或当前执行校验，原子确认通过后直接结清，无须第二次握手。

保留[停止协议](../../tests/test_stop_protocol.py)、[恢复](../../tests/test_worker_recovery.py)及[结果事务](../../tests/test_result_recovery.py)覆盖。将依赖旧私有方法的并发测试改为控制实际发送边界，补测上述等待期间的替换、失败和重试，检查两个索引、路由、恢复状态和后继顺序。

## 模块契约

- ServerCallbacks 继续接收和路由消息，判断是否可由 CriticalReplies 重放，负责发送、缓存与撤销回复路由。它把已解析的消息交给 completion.py，不把连接或 Dispatcher 交给 Completion。
- WorkerCompletion 接收结果、核对消息身份、记录结果并沿用现有用量通知和 Workflow 应用入口。与 WorkerRecovery 和心跳路径共用当前的持久化结果校验，保留 inbox 来源、摘要、终态及分配原子校验。通过现有 synchronize 和 RecoveryUpdate 同步恢复状态，区分收到结果与确认写入成功。
- 确认准备返回待发送的回复及其对应的执行身份。应用结果后重新读取提交状态，核对连接、分配、当前记录与 Stop。仅发送成功后调用完成操作，再核对记录身份、停止请求及回执，返回允许通信层撤销的路由。保留已提交结果无本地执行时的合法确认路径。
- DispatchQueue 提供查询和受条件保护的更新、清理操作。执行键索引和每个 Flow 的队列引用同一记录。派发、Started、停止、错误和恢复路径均通过队列更新记录。清理时先检查记录仍是当前对象，保留其他条目的相对顺序。队列不读数据库、不发送消息。

拟议接口示意，PreparedResult 和 PreparedStop 分别携带回复、关联记录及校验所需的身份信息。停止回执处理和发送成功后的操作返回需要撤销的回复标识。

```python
class WorkerCompletion:
    async def receive_result(self, item: ExecuteResult) -> None: ...
    async def prepare_result(self, item: AcceptResultRequest) -> PreparedResult | None: ...
    def receive_stop(self, item: StopResult) -> tuple[str, ...]: ...
    def prepare_stop(self, item: AcceptStop) -> PreparedStop: ...
    def sent(self, pending: PreparedResult | PreparedStop) -> tuple[str, ...]: ...

class DispatchQueue:
    def current(self, job_id: int, token: str) -> Execution | None: ...
    def finish_result(self, expected: Execution) -> bool: ...
    def finish_stop(self, expected: Execution, fence: StopIntent) -> bool: ...
```

移除 callbacks 中重复的生命周期处理和队列外的执行字段写入。沿用[现有恢复设计](extract-worker-recovery.md)，同步更新[组件职责](../architecture/components.md)和[恢复流程](../feature-walkthroughs/recovery.md)中涉及确认的部分。

## 取舍

- 只搬移消息处理函数会让 Completion 同时管理传输、缓存与业务状态。分开准备和写入成功后的处理，多传递一次执行身份，能明确失败时保留哪些状态。
- 仅按 Job 和令牌删除无法分辨等待期间重建的记录。保留原记录引用并在队列内比较身份，可以同时保护两个索引，无需持锁跨越网络写入。
