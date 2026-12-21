# Controller 端 Worker 重连对账

[WorkerRecovery](../../app/controler/workers/recovery.py) 为每次重连建立服务端对账单，按 Worker 上报和数据库证据计算恢复决定。注册后继续接收已验证的状态变化，到期只复算未结清的分配。对账结清表示该分配已完成本轮恢复处理，Job 可以继续执行。保留现有业务行为、Worker、数据库结构和消息协议。Completion 和超时回收保持原位。

## 验收示例

服务端记录了同一 Worker 的三项分配。任务 7 正在运行，任务 8 已在 Worker 端失败，均有启动记录且能通过原子恢复校验。任务 9 已获派发授权，Worker 没有上报日志。三项均无停止请求。

```python
ledger = recovery.build_ledger()
assert {entry.job_id for entry in recovery.pending()} == {7, 8, 9}
result = await recovery.reconcile([
    RecoveryDescriptor(job_id=7, assignment_token="t7", state="started", executor_active=True),
    RecoveryDescriptor(job_id=8, assignment_token="t8", state="failed", result_digest="d8"),
], final=False)
assert [(d.job_id, d.action) for d in result.decisions] == [(7, "resume"), (8, "replay")]
# Registration has verified the default workspace on the last page.
await recovery.reconcile([], final=True)
assert {entry.job_id for entry in recovery.pending()} == {8, 9}

# The result was verified, applied and acknowledged by the existing handler.
recovery.update(accepted_result_8)
assert [entry.job_id for entry in recovery.pending()] == [9]
result = recovery.reconcile_due(now=next_check)
assert [entry.job_id for entry in result.entries] == [9]
```

7 恢复成功即结清，无需等它执行完。8 等待补传及结果确认，重复确认不改变结论。9 在末页之前只等待上报，末页缺失时沿用原子重排规则。若复算时仍不能排除执行，9 保持未结清并给出原因和下次检查时间。若原分配已由后台安全重排，9 结清，`pending()` 为空。提前复算返回空结果，不访问未到期任务。

若 7 有待确认停止，优先继续握手，即使上报 token 过期也不恢复执行。此时注册回复只含 8，7 等待原停止请求的有效确认。详见[重连流程](../feature-walkthroughs/recovery.md)。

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

[注册层](../../app/controler/workers/registration.py) 负责分页、跨页查重、默认工作区校验和连接就绪。注册发布后、处理首批报告前建立对账单。每页以 `final=False` 处理上报。末页接着校验默认工作区，以空列表和 `final=True` 核对缺失日志，最后尝试标记就绪。未结清条目不阻塞注册。对账单和缺失项的判断归 Recovery，移除独立的 `missing_journal` 调用入口。

```python
def build_ledger(self) -> RecoveryLedger: ...
async def reconcile(self, reports: list[RecoveryDescriptor], *, final: bool) -> RecoveryResult: ...
def update(self, report: RecoveryUpdate) -> RecoveryResult: ...
def reconcile_due(self, now: datetime) -> RecoveryResult: ...
def pending(self) -> tuple[RecoveryEntry, ...]: ...
```

- **建立对账单。** 每个 Worker 和连接 epoch 独立建账。依据服务端工作区当前分配和待确认停止请求，按 Job ID 和分配 token 区分条目。保存服务端证据、最近有效上报、恢复决定、结清状态、等待原因和下次检查时间。断线后丢弃内存记录，新连接从持久化事实重建。仅 Worker 上报的旧结果也须走现有校验。
- **逐页计算。** 每页按上报顺序先处理停止，再判断普通分配。末页重新核对当前工作区归属，不能仅凭初始快照操作。未上报且仍有令牌的任务只有未记录启动时才尝试原子重排。成功则结清，已启动或写入失败时保留并复查，不发送拒绝。拒绝旧报告不得结清同一 Job 的其他有效分配。
- **更新结论。** `RecoveryResult.entries` 给出本次核对条目的最新结论，`decisions` 仅供注册回复使用。注册后的 `RecoveryUpdate` 来自[通信层](../../app/controler/workers/callbacks.py)已经校验的执行、结果和停止事件，沿用现有消息。结果已收但尚未确认时继续等待，结果确认回复成功后结清。正常停止等最终确认回复成功，`MissingExecution` 在原持久化确认成功时结清。旧 epoch、错 token、错停止请求和重复事件不能覆盖当前结论或重开已结清项。
- **到期复算。** 复用连接轮询触发检查，默认延迟取现有 `worker_poll_interval`。仅为到期未结清项重新读取分配、停止和结果事实，返回新的结论。到期本身不证明执行器已退出。复算不重放注册回复、不重复登记路由、不再次应用结果。租约和恢复期限仍由[已有扫描](../../app/controler/runtime.py)及[超时策略](../../app/domain/recovery_policy.py)处理。失去连接所有权时停止本轮处理。

[分配存储](../../app/persistence/assignments.py)继续用 Job、Worker、token 和当前连接 epoch 执行原子操作。已应用结果必须重新读取并解码持久化内容，校验来源和终态，保留 record_assignment_result 对 conflict 和 rejected 的协议错误处理。校验失败时不得记录重放成功或加入调度。

先固定现有注册、重排、恢复及确认行为。使用可控时钟验证上例、分页缺失、到期前后、状态更新与复算交错、重复消息、旧连接和同一 Job 重新分配。通过[恢复测试](../../tests/test_worker_recovery.py)、[重连](../../tests/test_remote_e2e.py)、[停止](../../tests/test_stop_protocol.py)和[结果确认](../../tests/test_worker_handler.py)验证调用顺序及持久化失败时禁止出现的副作用。实现时同步更新[组件职责](../architecture/components.md)和重连流程。

## 方案取舍

只返回每页的注册决定无法追踪等待停止、重放和缺失日志的任务。独立定时器和另一套持久化状态会增加连接替换时的清理与一致性问题。选择可重建的连接级对账单和现有轮询，代价是复算可能延迟至下一次轮询。数据库继续裁决所有权和写入结果。
