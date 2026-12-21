# 抽离 Controller 端 Worker 断线恢复逻辑

重连时，Controller 需要根据停止请求、Worker 日志和持久化记录，决定能否接回原执行。将这部分判断和动作协调从 [ServerCallbacks](../../app/controler/workers/callbacks.py) 移到同包的 `recovery.py`，让维护者可以脱离数据库和 WebSocket 验证分支优先级。保留现有业务行为、Worker、数据库结构和消息协议。Completion、超时回收和缺失日志处理保持原位。

## 验收示例

Worker 重新注册，上报两个任务。两项分配均属于当前 Worker，token 匹配，数据库已记录启动，没有停止请求或已应用结果，两次恢复写入都成功。

```python
decisions = await registration.reconcile([
    RecoveryDescriptor(job_id=7, assignment_token="t7", state="started", executor_active=True),
    RecoveryDescriptor(job_id=8, assignment_token="t8", state="failed", result_digest="d8"),
])
assert [(d.job_id, d.action) for d in decisions] == [(7, "resume"), (8, "replay")]
```

抽离前后都应按上报顺序接回两个任务并登记结果路由。任务 7 继续原执行，任务 8 补传失败结果。若任务 7 有未确认的停止请求，即使 token 不匹配也先继续停止握手，列表只剩任务 8。详见[断线恢复流程](../feature-walkthroughs/recovery.md)。

按下表从上到下匹配。只有 `resume` 和 `replay` 进入注册回复。

| 上报与持久化证据 | 预期动作及边界 |
| --- | --- |
| 按 Job 命中待确认停止，或未命中后凭 Worker 和停止请求 ID 找到原请求 | 继续原停止握手，跳过普通 Job 查询。原请求已确认时也适用 |
| Job 缺失、不使用工作区、Worker 或 token 不符 | 拒绝，保留原原因和注册消息关联 |
| 双方都有结果摘要且不一致 | 拒绝，禁止重放 |
| Job 已完成或失败，结果已应用且双方摘要均非 None 且相等 | 先复用持久化结果校验，再记录指标和日志、加入调度并返回 replay。无需恢复写入或新登记结果路由 |
| 仅收到任务（received） | 先尝试原子重排。成功则拒绝旧分配。失败时，仅已终结且从未启动也未授权派发的任务同样拒绝，其余保留 |
| started 且执行器不活跃 | 保留任务，不发拒绝，不尝试恢复写入 |
| 其余 started、succeeded、failed | 尝试原子恢复。失败则拒绝，成功才加入调度并登记结果路由。started 返回 resume，两个终态返回 replay |

## 模块边界与验证

[WorkerRegistration](../../app/controler/workers/registration.py) 继续负责分页、跨页查重和就绪判断。保留现有回调签名，按连接装配恢复协调器。拟议接口如下。

```python
async def reconcile(recoveries: list[RecoveryDescriptor]) -> list[RecoveryDecision]: ...
def decide(worker_id: str, report: RecoveryDescriptor, stop: StopIntent | None,
           job: Job | None) -> RecoveryAction: ...
```

纯判断只读取给定证据，返回停止、拒绝及原因、保留、尝试重排、尝试恢复或重放已应用结果。协调器按需取证，空页直接返回，非空页只读取一次待停止列表，逐项完成动作后再处理下一项。通信层继续执行停止握手、构造并发送拒绝消息、登记回复路由和接收结果。保留已有结果校验入口与异常传播，删除回调中迁出的重复分支。实现时同步更新[组件职责](../architecture/components.md)和恢复流程中的源码链接。

[分配存储](../../app/persistence/assignments.py)继续用 Job、Worker、token 和当前连接 epoch 执行原子操作。已应用结果必须重新读取并解码持久化内容，校验来源和终态，保留 record_assignment_result 对 conflict 和 rejected 的协议错误处理。校验失败时不得记录重放成功或加入调度。

先在现有入口固定调用顺序、返回值和失败时禁止出现的副作用，再抽离并用无数据库、无 WebSocket 的决策表覆盖上述分支。协调测试分别模拟重排和恢复成功与失败、持久化校验失败及两种重放。结合[重连](../../tests/test_remote_e2e.py)、[停止](../../tests/test_stop_protocol.py)和[结果确认与重复消息](../../tests/test_worker_handler.py)验证通信行为。

## 方案取舍

仅把回调方法整体搬走仍需构造连接和存储才能验证判断。直接由 Job 快照决定重排或恢复成功会遗漏并发停止、连接 epoch 变化及数据库条件更新失败。所选方案分别测试决策与实际写入结果，保留协调器对存储返回值的处理。
