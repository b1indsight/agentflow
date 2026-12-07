# 一次执行怎样停止，工作区何时释放

运行 `agentflow flow cancel 42` 后，如果看到 `stop_pending=True`，表示控制端还有停止请求等待确认。要判断任务 42 的工作区能否重新分配，需要分别看 Flow 的归档状态、PostgreSQL 中的 `execution_stops` 记录，以及 worker 的本地执行日志。一次 stop 针对一个带有分配令牌的 Job。[CLI 入口](../../app/cli.py#L340) · [工作区释放条件](../../app/persistence/flows.py#L311)

## 谁发起停止

CLI 取消会调用 `ControlService.cancel`，以放弃为原因进入 `finish`。控制台的归档请求也进入 `finish`。服务锁住 Flow，核对当前 Attempt，进入收尾状态，在同一事务中登记停止请求、撤下排队工作并尝试归档。当前 PR 关闭未合并、或确认已合并时，工作流也会调用 `StopStore.request`。[控制台归档入口](../../app/controler/console/api.py#L355) · [工作流服务](../../app/controler/workflow/service.py#L119) · [PR 关闭](../../app/controler/workflow/lifecycle.py#L175) · [PR 合并](../../app/controler/workflow/lifecycle.py#L297)

`StopStore.request` 按当前绑定的 worker、workspace、generation 和绑定时间查找最近一次可能已派发的非 inference Job。只有准备或排队记录时，可以直接撤下；如果上一项工作已派发，而下一项仍在准备，停止请求会指向上一项。发送任务之前，控制端先持久化 `dispatch_authorized_at`，这样即使 `Started` 回执丢失，也能识别可能已经运行的 Job。数据库对 `(job_id, assignment_token)` 加唯一约束，重复请求沿用已有记录。插入 `pending` 记录会通过 PostgreSQL 通知唤醒调度。[请求与派发授权](../../app/persistence/stops.py#L53) · [表定义](../../app/persistence/schema.py#L229) · [通知触发器](../../app/persistence/schema.py#L425)

## 控制端与 worker 如何交接

1. 控制端按 worker 枚举待确认请求，收回该 Flow 尚在准备的分配，再发送 `worker.stop`。请求中的 `StopFence` 包含 request ID、Flow ID、Job ID 和 assignment token，标识这一次停止及其目标。重连注册时，控制端优先恢复已有的停止请求。[连接与派发](../../app/controler/workers/callbacks.py#L199) · [协议字段](../../app/contracts/protocol.py#L237)
2. worker 通过 Job 和令牌找到本地执行，核对日志中的身份与执行所有权，取消任务并等待清理。CLI 执行器会向进程组发信号并等待退出。清理成功后，worker 将带有 execution nonce 的 `ExecutionStopped` 回执写入本地日志。相同请求可以等待同一个停止操作，或重发已经持久化的回执。重启后若日志仍为 started、进程归属却无法确认，worker 会阻止确认。[消息入口](../../app/worker/transport/state.py#L419) · [停止执行](../../app/worker/execution/lifecycle.py#L396) · [进程清理](../../app/worker/execution/cli_process.py#L31) · [保存回执](../../app/worker/state/execution.py#L224)
3. 控制端核对消息关联、当前连接 epoch、分配身份与工作区绑定，保存回执摘要。对于 `ExecutionStopped`，worker 还会调用 `server.accept_stop`，携带回执 ID；收到对应的 `StopAccepted` 后才在本地标记已确认。若最后的响应丢失，相同回执可以在重连后重新确认，即使工作区已经分配给新任务。[控制端校验与应答](../../app/controler/workers/callbacks.py#L474) · [回执摘要](../../app/contracts/receipts.py#L161) · [worker 收尾](../../app/worker/transport/state.py#L449)

还有一种情况：任务获准派发，但 worker 从未收到。worker 查不到日志、也没有该 Job 已接受分配的本地记录时，可以返回 `MissingExecution(not_received)`。控制端还会核对工作区注册或当前分配，并要求 Job 没有启动、收取或应用结果的记录。通过后可直接确认，无需第二轮日志应答。[worker 的判断](../../app/worker/runtime.py#L305) · [控制端的判断](../../app/persistence/stops.py#L133)

## 怎样读数据库状态

| execution_stops.state | 已经发生的事 | 接下来由谁推进 |
| --- | --- | --- |
| `pending` | 控制端已登记请求，当前绑定仍受保护 | worker 连接处理器发送或重发请求 |
| `stopped` | 控制端已核验停止证据，清除匹配的 current_job_id | 有结果尚未应用或有外部操作（如创建 PR）尚待核实时，结果处理继续推进，之后重试确认 |
| `confirmed` | 控制端已接受回执并记录确认时间 | 工作流尝试归档，并单独检查绑定能否释放 |

正常回执在没有待处理结果或外部操作、合并收尾状态也允许时，可以在同一事务中从 `stopped` 进入 `confirmed`。Flow 业务上可以先归档；释放工作区还要检查当前绑定下的停止请求、Job 和外部操作都已处理，并在释放事务中递增 generation。因此判断旧工作区能否复用，应看绑定的 `released_at`。这也解释了为什么 CLI 已显示取消成功，原工作区仍可能被占用。[确认事务](../../app/persistence/stops.py#L133) · [释放与归档](../../app/persistence/flows.py#L311)

[停止协议测试](../../tests/test_stop_protocol.py)覆盖进程与子进程清理、丢失应答后的重放、worker 重启和缺少日志。[取消与资源释放测试](../../tests/test_cancel_drain.py)覆盖从未派发、派发后丢失 Started、等待外部操作，以及工作区重新绑定后重放旧回执。
