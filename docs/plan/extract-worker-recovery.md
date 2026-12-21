# 抽离 Controller 端 Worker 断线恢复逻辑

重连时，Controller 需要根据停止请求、Worker 日志和持久化记录，决定能否接回原执行。将这部分判断和动作协调从 [ServerCallbacks](../../app/controler/workers/callbacks.py) 移到同包的 `recovery.py`，让维护者可以脱离数据库和 WebSocket 验证分支优先级。保留现有业务行为、Worker、数据库结构和消息协议。Completion 和超时回收保持原位。

## 验收示例

Worker 重新注册，上报两个任务。两项分配均属于当前 Worker，token 匹配，数据库已记录启动，没有停止请求或已应用结果，两次恢复写入都成功。

```python
decisions = await registration.recovery.reconcile([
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

[WorkerRegistration](../../app/controler/workers/registration.py) 继续负责分页、跨页查重和就绪判断。注册层按页调用恢复协调器，末页才根据跨页记录识别缺失的日志。协调器提供两个入口，单条执行的恢复只在内部调用。

```python
async def reconcile(recoveries: list[RecoveryDescriptor]) -> list[RecoveryDecision]: ...
async def missing_journal(job_id: int) -> None: ...
```

上报执行统一经过 `reconcile`。空页直接返回，非空页只读取一次待停止列表，逐条处理。命中停止请求后继续握手，跳过 Job 查询。其余记录读取 Job 后交给纯函数 `decide` 判断。通信层通过 `RecoveryTransport` 提供停止握手、发送拒绝和登记结果路由三项操作，保留结果接收和持久化校验入口。见[组件职责](../architecture/components.md)。

对工作区仍占用但各页都未上报的 Job，注册层在标记就绪前调用 `missing_journal`。Job 或令牌缺失时直接返回。只有未记录启动时才尝试原子重排。已启动或重排失败时保留工作区并记录警告，不发送拒绝。

[分配存储](../../app/persistence/assignments.py)继续用 Job、Worker、token 和当前连接 epoch 执行原子操作。已应用结果必须重新读取并解码持久化内容，校验来源和终态，保留 record_assignment_result 对 conflict 和 rejected 的协议错误处理。校验失败时不得记录重放成功或加入调度。

先在现有入口固定调用顺序、返回值和失败时禁止出现的副作用，再抽离并用无数据库、无 WebSocket 的决策表覆盖上述分支。通过协调入口验证停止优先和末页缺失日志的处理顺序。协调测试分别模拟重排和恢复成功与失败、持久化校验失败及两种重放。结合[重连](../../tests/test_remote_e2e.py)、[停止](../../tests/test_stop_protocol.py)和[结果确认与重复消息](../../tests/test_worker_handler.py)验证通信行为。

## 方案取舍

仅把回调方法整体搬走仍需构造连接和存储才能验证判断。直接由 Job 快照决定重排或恢复成功会遗漏并发停止、连接 epoch 变化及数据库条件更新失败。所选方案分别测试决策与实际写入结果，保留协调器对存储返回值的处理。
