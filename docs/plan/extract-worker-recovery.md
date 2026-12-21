# Worker 重连后先同步，未结清任务到期再恢复

当前 Worker 要等注册回复中的逐项 `resume` 或 `replay` 才发送普通消息。计划让 Worker 在连接就绪后立即同步仍在执行的任务，同时补发所有待确认的执行结果。Controller 建账后按正常消息逐项结清，只有到期仍未结清的分配才进入 [WorkerRecovery](../../app/controler/workers/recovery.py) 的恢复判断。停止握手始终优先。

范围包括 Worker 的重连发送、Controller 的消息接收和对账。沿用现有消息类型、字段、数据库结构、Completion、租约和超时回收策略。结清只表示该分配完成本轮对账，执行可以继续。

## 验收示例

同一个 Worker 重连。7 有活跃执行器但没有会话 ID，8 已失败且本地结果未确认，9 已授权派发但缺少日志。7 和 8 均有有效的启动记录，三项均无停止请求。以下用可控时钟和双端消息测试夹具展示预期行为。

```python
await link.reconnect(worker, pause_after_ready=True)
assert link.registered.recoveries == []
assert {e.job_id for e in recovery.pending()} == {7, 8, 9}

await link.flush_worker()
assert link.sent_heartbeat(7)
assert link.sent_together(8, ExecuteResult, AcceptResultRequest)
await link.deliver_heartbeat(7)
assert link.outcome(7) == RecoveryResult.RESUMED
await link.deliver_result(8, pause_before_ack=True)
assert link.outcome(8) == RecoveryResult.AWAITING_RESULT_ACK
await link.finish_ack(8)
assert link.outcome(8) == RecoveryResult.RESULT_CONFIRMED
assert [e.job_id for e in recovery.pending()] == [9]

assert not recovery.reconcile_due(now=before_deadline).entries
due = recovery.reconcile_due(now=deadline)
assert [(e.job_id, e.result) for e in due.entries] == [(9, RecoveryResult.RETAINED)]
```

7 继续原执行，不启动第二个进程。8 无需等 7 的心跳或注册中的重放许可。交换两者的到达顺序，结果应相同。8 的确认发送失败时保持未结清，再次重连补发相同结果只能应用一次。9 在示例中无法安全重排，保留并给出下次检查时间。若后台已安全重排，复查得到 `REQUEUED`。到期复查不再处理 7 和已确认的 8。

若 7 已有停止请求，即使心跳先到也不续租、不恢复执行，只按原停止请求结清。若 8 在注册分页期间才结束，首次同步直接发送结果。现有行为见[重连流程](../feature-walkthroughs/recovery.md)。

## 证据和处理顺序

注册时先接管停止握手、校验报告身份和摘要，保存有效上报。普通消息到达时重新核验当前分配。下表中的重排和证据不足处理延至到期，失效身份或冲突结果立即拒绝。

| 上报与持久化证据 | 预期动作及边界 |
| --- | --- |
| 按 Job 命中待确认停止，或凭 Worker 和停止请求 ID 找到原请求 | 继续原握手，跳过普通恢复。原请求已确认时沿用原回执 |
| Job 缺失、不使用工作区、Worker、token 或连接 epoch 不符 | 拒绝失效消息，保留其他有效分配 |
| 结果身份或摘要冲突 | 拒绝，禁止应用或确认 |
| 原执行器仍活跃，收到有效的运行状态 | 原子恢复成功才加入调度、登记结果路由并处理该消息，成功即结清 |
| 收到尚未应用的成功或失败结果 | 验证原分配并按原子条件接回路由，走现有结果落库、应用和确认流程 |
| 已应用结果再次送达 | 校验持久化结果、来源、终态和摘要，复用确认流程，不再恢复执行或重复应用 |
| 到期仍只有 received 或缺失日志 | 重读工作区归属和启动证据。仅满足原条件时尝试原子重排，成功后清理对应旧报告。无报告时不发拒绝 |
| 到期仍不能排除执行，或仅有 started 且执行器不活跃 | 保留分配，等待复查。超时本身不能证明执行器退出 |

## 单条对账结果

每个 `RecoveryEntry.result` 使用 `RecoveryResult` 枚举。`RecoveryAction` 表示下一步准备做什么，执行后的证据决定对账结果。例如选择 `REQUEUE` 后，只有数据库确认重排成功才能记录 `REQUEUED`。若写入失败且仍不能排除执行，则记录 `RETAINED`。

| RecoveryResult 枚举值 | 含义 | 本轮结清 |
| --- | --- | --- |
| `AWAITING_REPORT` | 已建账，等待有效状态或执行结果 | 否 |
| `RETAINED` | 证据不足，保留原分配等待复查 | 否 |
| `AWAITING_REPLAY` | 已知有终态，等待 Worker 主动补传 | 否 |
| `AWAITING_RESULT_ACK` | 已收到有效补传，等待结果确认成功 | 否 |
| `AWAITING_STOP_ACK` | 已进入停止握手，等待有效确认 | 否 |
| `RESUMED` | 已恢复原执行 | 是 |
| `REQUEUED` | 已确认原分配重新入队 | 是 |
| `REJECTED` | 已拒绝无效报告，仅结束该报告的处理 | 是，仅限该报告 |
| `RESULT_CONFIRMED` | 结果确认已成功发送 | 是 |
| `STOP_CONFIRMED` | 停止握手完成或已确认没有执行记录 | 是 |
| `SUPERSEDED` | 持久化证据表明原分配已被替换 | 是，仅限原分配 |
| `RETIRED` | 分配在派发前终止，或未启动任务的 Controller 失败结果已应用，无需 Worker 确认 | 是 |

`pending()` 按枚举值筛选，避免另存一个可能与结论矛盾的结清标记。拒绝原因和等待原因保留在条目上。拒绝报告时，若服务端仍持有未结清的分配，返回的 `REJECTED` 只描述该报告，不覆盖服务端条目。若重排成功后同时拒绝旧报告，原分配的结论保持 `REQUEUED`。

## 模块边界与验证

[注册层](../../app/controler/workers/registration.py) 保留分页、跨页查重、默认工作区校验和连接就绪职责。`ServerCallbacks` 直接持有注册和恢复组件，二者共享 `WorkerStore`。安装关闭回调后、首批报告前建账。建账失败按 epoch 清理在线状态，断线丢弃本轮对账单。`ServerCallbacks` 在注册层记录每页库存后直接调用 `WorkerRecovery.reconcile`，末页验证默认工作区并核对当前工作区归属，连接就绪后开始计时，不因缺失日志立即重排，也不等所有任务结清才就绪。

```python
def build_ledger(self) -> RecoveryLedger: ...
async def reconcile(self, reports: list[RecoveryDescriptor], *, final: bool) -> RecoveryBatch: ...
def update(self, report: RecoveryUpdate) -> RecoveryBatch: ...
def reconcile_due(self, now: datetime) -> RecoveryBatch: ...
def pending(self) -> tuple[RecoveryEntry, ...]: ...
```

- **建立对账单。** 每个 Worker 和连接 epoch 独立建账。依据服务端工作区当前分配和待确认停止请求，按 Job ID 和分配 token 区分条目。保存服务端证据、最近有效上报、对账结果枚举、等待原因和下次检查时间。建账、末页核对和到期复算共用持久化证据判断。无需 Worker 处理的终态分配在建账时跳过，已入账的以 `RETIRED` 结清。待确认停止和 Worker 回执仍按原握手处理。断线后丢弃内存记录，新连接从持久化事实重建。仅 Worker 上报的旧结果也须走现有校验。
- **主动同步。** [Worker 通信层](../../app/worker/transport/state.py) 收到 `Registered.ready` 后重新读取当前执行和未确认日志。对仍持有原执行器的任务立即发送心跳，有会话 ID 时按原规则上报会话。对已结束且未确认的任务把 `ExecuteResult` 与 `AcceptResultRequest` 放在同一条消息中。某项等待确认不阻塞其他项。保留执行中转终态的通知和去重，只有收到匹配的确认才记为已确认。停止中的任务走停止路径，仅收到任务或执行器已消失时不得伪造心跳或重启执行。
- **接收首条消息。** [Controller 通信层](../../app/controler/workers/callbacks.py) 在依赖当前路由的校验之前识别原分配，先检查停止和连接所有权，再按上表核验消息和数据库证据。心跳续租不能代替原子恢复。恢复写入失败不得加入调度、登记路由或结清。后续消息复用当前路由。同步期间原工作区保持占用，不向未释放的槽位重复派发。
- **更新结论。** `RecoveryBatch.entries` 返回逐项结论。正常同步不生成 `resume` 或 `replay` 决定。通信层仅将已验证的续接、结果和停止事件交给 `update`。收到结果后等待确认回复发送成功，停止等待对应请求确认，`MissingExecution` 沿用持久化确认。重复消息、旧 epoch、错误 token 或停止请求不得覆盖有效结论。已续接的执行随后正常结束时走原结果流程，不重开对账项。
- **到期复算。** 从连接就绪算起，复用 `worker_poll_interval` 和连接轮询。只重读到期未结清项的工作区、分配、停止和结果证据，执行仍适用的恢复动作。写入前复核连接和原分配，失去所有权立即停止。迟到消息与复算竞争时以数据库原子操作为准。没有收到实际结果时不能凭摘要确认。复算不重发注册回复、不重复登记路由或应用结果。租约和恢复期限仍由[已有扫描](../../app/controler/runtime.py)及[超时策略](../../app/domain/recovery_policy.py)处理。

### 兼容边界

注册描述和分页继续用于核对身份、停止请求和异常任务。移除双方对普通任务逐项注册许可的依赖，保留原执行器、原日志与分配令牌的绑定校验。注册完成后不再发送 `Registered`。若到期重排需拒绝旧报告，沿用 `RecoveryRejected`，Worker 校验当前 epoch 和注册消息 ID，并核对本地分配 token 仍与该次上报一致后才能清理，不能仅凭 Job ID 取消新执行。

消息结构不变，但旧 Worker 会等待逐项许可。验收以同版本两端为准，部署时协调升级，不能假设新 Controller 与旧 Worker 可混用。保留已有持久化日志和结果回执的读取与重复确认语义。

[分配存储](../../app/persistence/assignments.py)继续用 Job、Worker、token 和当前连接 epoch 执行原子操作。已应用结果必须重新读取并解码持久化内容，校验来源和终态，保留 record_assignment_result 对 conflict 和 rejected 的协议错误处理。校验失败时不得记录重放成功或加入调度。

用无数据库、无 WebSocket 的决策表覆盖停止优先、拒绝、保留、重排、续接、补传和各枚举的结清语义。先固定原有身份校验、持久化失败和幂等行为，再以可控时钟覆盖验收示例、慢分页、无会话心跳、仅有结果、注册中转终态、重复消息、确认丢失、停止竞争和旧连接迟到拒绝。通过[恢复测试](../../tests/test_worker_recovery.py)、[重连](../../tests/test_remote_e2e.py)、[停止](../../tests/test_stop_protocol.py)和[结果确认](../../tests/test_worker_handler.py)验证调用顺序及失败时禁止出现的副作用。实现时同步更新[组件职责](../architecture/components.md)和[重连流程](../feature-walkthroughs/recovery.md)。

## 方案取舍

逐项等待注册许可会阻塞本可立即发送的状态和结果。只放开 Worker 发送则会让首条消息遇到尚未恢复的路由，单靠心跳续租也无法完成所有权校验。选择由首条有效消息触发原子续接，代价是接收端必须处理消息与到期复查的竞争。沿用可重建的连接级对账单和现有轮询，避免新增定时器和持久化状态，复查可能延迟至下一次轮询。
