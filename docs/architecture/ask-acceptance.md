# 两类 Ask 的验收表

工作区准备和独立推理共用 Job 生命周期。逐项验收时，既要确认调用路径，也要检查混合运行时的身份、权限和资源释放。协议升级步骤见[部署说明](../operations/upgrade.md)。

| # | 验收项 | 共用实现 | 可观察的验收结果 |
|---|---|---|---|
| 1 | 提交 | `JobStore.enqueue_ask(AskTask)`、`JobStore.retry_placement(initial)` | 初次准备、重试、评审、资源评估和历史摘要均提交 Ask Job |
| 2 | 数据结构 | `AskTask`、`AskResult` | `StandaloneAskInput` 和 `PreparationInput` 均可还原。独立 Ask 不携带工作区身份 |
| 3 | 冻结与去重 | `payload.ask`、`enqueue_job` | 按来源或请求 ID 重放时复用原任务，升级保留预算 |
| 4 | 等待与消费 | `AskJobs.resolve`、`JobStore.read_answer`、`consume_failure` | 等待者按 Job ID 收到完成通知，重连补查已提交结果。轮询可重复消费失败，工作区可直接用已提交回执推进 |
| 5 | 选址与领取 | `candidates`、`lock_candidate`、`select_slot`、`claim_job` | 默认槽位和仓库槽位分别写入各自行的 `current_job_id`。并发领取不覆盖，工作区上限只统计仓库槽位 |
| 6 | 排队 | `DispatchQueue` | 同一 Flow 保持顺序，跨资源轮转，超容量拒绝不改变索引 |
| 7 | 派发 | `initialize_execution`、`authorize_dispatch`、`AssignmentArguments` | 派发前重查授权，调用 ID 由 Job ID 和分配令牌生成 |
| 8 | Worker 执行 | `WorkerExecution`、`WorkerExecutor.execute` | 共用启动、心跳和终态收集，临时执行不落盘、不参与重放 |
| 9 | 停止 | `StopArguments`、`stop_call_id`、`_request_cancel` | 旧令牌不能取消新任务，清理结束前保留槽位 |
| 10 | 拒绝 | `reject_assignment`、`_record_result` | 拒绝只写当前分配的失败回执，经结果应用释放槽位 |
| 11 | 回执 | `ExecuteResult.terminal`、`ResultInbox` | 独立 Ask 和工作区准备都用 `Succeeded` 和 `Failed`，运行时拒绝旧推理回执 |
| 12 | 结果应用 | `ResultApplication._apply`、`complete_locked_result` | 校验令牌和摘要，业务副作用与本地结算共用提交边界，重复应用无重复副作用 |
| 13 | 恢复与释放 | `decide_job_recovery`、`decide_settlement`、`settle_locked` | 已收回执优先，超时或断线按策略处理，只释放匹配的槽位和代次 |

## 追加验收

| # | 验收项 | 可观察的验收结果 |
|---|---|---|
| 18 | 超时 | 排队不扣减模型调用时间，领取后使用 Job 租约，启动和心跳续租 |
| 19 | 重试 | 单个 Ask 失败直接结算。首次评估与资源补评可针对临时失败或无效输出各新建一次重试。工作区分支命名冲突仍可携反馈重新准备 |
| 20 | 计次 | 每次领取加一，派发授权和启动不重复计次。派发前断线可重新领取 |
| 23 | 启动与退出 | 执行前发送 `Started`。停止时等待清理，核对请求、令牌和执行随机值，再确认回执并释放槽位 |

## 需要保留的策略差异

- 工作区准备使用已绑定的仓库、工具模型和持久日志，支持跨连接恢复。
- 独立推理使用默认单槽和临时目录，按模型能力和本地偏好选址。停止证明仅在当前连接有效。
- 两类 Ask 保留各自的业务字段。控制台沿用独立推理标签。升级时先[离线转换历史回执](../operations/upgrade.md)，同时更新关联的结果计划摘要。

## 回归覆盖

[结构和协议](../../tests/test_ask_contract.py)检查旧实现回流和越权绑定。[离线迁移](../../tests/test_ask_migration.py)覆盖历史回执转换、结果计划、失败回滚和重复执行。[混合队列](../../tests/test_coordinator.py)按两种完成顺序检查重复应用、失败消费和槽位隔离。[槽位升级](../../tests/test_workspace_claims.py)覆盖并发占用和关联保留。[调度](../../tests/test_worker_inference.py)覆盖排队不扣减执行超时、过期回执和断线。[停止](../../tests/test_stop_protocol.py)检查退出证明和丢失确认后的恢复。[结算策略](../../tests/test_job_policy.py)检查普通失败不重试、租约到期和取消。
