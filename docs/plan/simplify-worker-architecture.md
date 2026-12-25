# 简化 Worker 从接单到确认的状态管理

**目标**

让维护者能沿着一笔 Job 看清接单、重连、上报和清理的条件。保留所有现有功能及错误语义。范围覆盖 Worker 执行主链，Agent 适配器、推理、文件传输、控制端协议和存储格式保持不变。

## 方案

### 验收示例

沿用[连接测试](../../tests/test_worker_client.py)的临时工作区、空 journal 和模拟执行器。模拟控制端派发同一任务两次，第一次在发送 Started 时断线，第二次用新连接重新派发。以下为拟验证的调用。

```python
work = wire.assignment_args(workspace=client.workspaces.inventory()[1].workspace)

def disconnect(conn, raw, message):
    if any(isinstance(item, execution.Started) for item in message.payload):
        raise ConnectionError("send failed")

with pytest.raises(ConnectionError):
    await run_worker(client, ScriptedConnection(work, on_send=disconnect))
assert journal.load().state == "received"
assert executor.invocations == 0
```

改造前后都应先持久化 received，成功写出 Started 并记录 started 后才能启动一次。重派时沿用原身份。若已完成但确认丢失，重连后重报原结果，执行次数仍为一。相同身份改换工作区或 Agent 仍报错。

另验证结果已发出、停止仍在等待时收到结果确认。此时停止任务仍在，其他 Job 继续心跳和上报。停止确认到达后才清理停止跟踪。重复的相同确认不读取已被替换的日志，冲突确认仍被拒绝。对照[恢复流程](../feature-walkthroughs/recovery.md)和[执行生命周期测试](../../tests/test_worker_session.py)。

### 跨模块接口与行为

- [WorkerRuntime](../../app/worker/runtime.py) 保留按 Flow 查找执行、校验工作区代次和跨 Flow 互斥的职责。把重复派发的身份和目标比对交给已有的 [WorkerExecution](../../app/worker/execution/lifecycle.py)，在重新检查工作区之前完成，避免已结束的任务因目录变化而无法重放。连接通过执行对象判断是否需要发送 Started，移除接单路径中对日志字段的重复解释。
- [连接回调](../../app/worker/transport/state.py) 用一张按 Job ID 索引的连接内记录表取代分别追踪授权、会话通知、Started、结果及停止回执的集合。只为校验错误使用的已发消息保留方法和消息 ID。等待确认的请求保留完整校验信息。停止任务与结果可以共存，按确认类型释放对应的回复路由。恢复拒绝只撤销原登记对应的权限和回复等待，保留仍需匹配的已发消息。
- 保留注册时的令牌快照和按回复 ID 限长的已确认缓存各自的有效期。连接关闭只清理本连接的观察任务与路由。执行任务、工具 Future 和[持久记录](../architecture/worker-storage.md)继续跨连接存活。维持清单分页、停止回执优先、心跳顺序、校验错误触发恢复及发送失败的现有处理。
- 实施时同步更新[组件职责](../architecture/components.md)和恢复流程，链接覆盖重派及确认交错的测试。核对旧集合及其分散清理逻辑已删除，避免并行维护两套状态。无需迁移或兼容转接层。

拟保留的入口及新增的内部判断如下。连接记录仅在 transport 内使用。

```python
class WorkerRuntime:
    def receive(self, assignment: AssignmentArguments) -> WorkerExecution: ...

class WorkerExecution:
    def matches_delivery(self, assignment: AssignmentArguments) -> bool: ...
    @property
    def delivery_state(self) -> Literal["start", "replay", "acknowledged"]: ...
```

身份不同返回 False，身份相同但目标变化抛出 WorkerProtocolError。delivery_state 根据日志区分待启动、需重报和已确认，已确认的重复派发直接返回。执行仍由连接成功发送 Started 后调用 start()。保留 [ExecutionState](../../app/worker/state/execution.py) 对持久状态转移的最终校验。

### 取舍

- 只拆分长函数会保留多处同步增删同一 Job 的负担。按 Job 归拢需要显式区分结果和停止各自的清理时机，但可以在一处检查两者的关系。
- 单一线性状态枚举无法直接表达结果与停止同时等待确认。合并连接与执行对象又会让换连接影响正在运行的任务。保留这两个生命周期，省去通用状态机和额外的服务层。
