# 用一个 trace_id 串起一轮执行

排查一次开工时，值班人员应能用一个 `trace_id` 找到控制端派发、Worker 执行、失败重试、结果提交和断线恢复的日志。现有[结构化日志](m5-observability.md#2-日志契约)里的 `flow_id` 会跨轮次复用，`job_id` 又只覆盖其中一步。

以 [Attempt](../architecture/overview.md#L15) 为追踪单位。同一轮的准备、推理、编码、修订和归档共享一个随机 ID。重试、换 Worker、重连和结果补传保留原值。同一 Flow 重新开工、子 Flow 首次开工和没有所属 Attempt 的独立 Ask 各取新值。独立 Ask 重试同一个 Job 时复用原值。

本期只做执行日志关联。未关联到具体执行的 HTTP 请求、Webhook 收件和连接级日志不加 ID。暂不解析外部 `traceparent`，不引入 OpenTelemetry SDK、Span、采样或导出器。

## 验收示例

以首次交付为例，从同一轮的初始化和编码两个 Job 验证跨进程关联。下面是[远程执行场景](../../tests/test_remote_e2e.py#L392)中触发这两步的示例，预期的日志行为尚待实现。

```python
flow, server, github, worker, agent = remote_flow
initial, = store.jobs.list_jobs(flow.id)
async with remote_connection(server, worker):
    await wait_until(lambda: store.flows.get_flow(flow.id).state is models.FlowState.REVIEW)
    coding = next(j for j in store.jobs.list_jobs(flow.id) if j.kind is models.JobKind.CODING)
    print(initial.id, coding.id)
```

在部署环境中复现时，控制端和 Worker 均设置 `AGENTFLOW_LOG_FORMAT=json`，分别收集标准输出到 `serve.jsonl` 和 `worker.jsonl`。按[首次交付](../feature-walkthroughs/first-delivery.md)同时启动两个 Flow。假设其中一个 Flow 的初始化和编码 Job 分别为 41 和 43。用 41 查一次 ID，再只按该 ID 查两端日志。

```sh
trace=$(jq -r 'select(.job_id == 41 and .event == "job_started") | .trace_id' worker.jsonl | head -n 1)
jq -r --arg id "$trace" 'select(.trace_id == $id) | [.role, .event, .job_id] | @tsv' serve.jsonl worker.jsonl
```

预期能在同一 ID 下找到 41 和 43 各自的控制端 `job_dispatched`、Worker `job_started` 和控制端 `job_result`，也能找到中间的推理任务。并行 Flow 和原 Flow 归档后重开的任务均不出现。文本日志可用同一个 `trace_id=<值>` 检索。

按[掉线恢复](../feature-walkthroughs/recovery.md)在执行中替换控制端，检查恢复和最终结果仍用原值，且没有重复启动。执行异常时 `job_failed` 保留该值，日志仍不包含令牌、提示词或原始异常文本。对比旧库升级前后的待确认结果，补传不改变摘要和接纳结果。

## 跨模块约定

1. **控制端在登记时确定 ID。** 按 [OpenTelemetry TraceId 规范](https://opentelemetry.io/docs/specs/otel/trace/api/#spancontext)使用非全零的 16 个随机字节，统一表示为 32 个小写十六进制字符。领域层定义 `TraceId` 的格式与生成规则。[AttemptStore](../../app/persistence/flows.py#L87) 创建 Attempt 时持久化 `Attempt.trace_id: TraceId`。[JobStore](../../app/persistence/jobs.py#L175) 在入队事务中将所属轮次的值写入只读的 `Job.trace_id: TraceId`，无所属轮次的 Ask 才单独生成。按数据库记录的归属判断，推理槽上的 Job 也可能属于某轮。[独立归档队列](../../app/persistence/attempt_archives.py#L12) 取被归档轮次的值。重复入队保留原记录。
2. **分派协议显式传递。** [ExecuteRequest.from_job](../../app/contracts/protocol/execution.py#L394) 从已授权 Job 填入 `AssignmentArguments.trace_id: TraceId`，归档调用使用 [`FlowArchived.trace_id: TraceId`](../../app/contracts/protocol/workspace.py#L83)。接收端拒绝格式错误或全零的值。控制端处理心跳、工具调用、停止和结果时，以校验过分配关系的 Job 为准，避免迟到消息关联到新一轮。ID 只用于观测，不参与鉴权、幂等、结果摘要或模型输入。
3. **日志跟随单次执行。** 控制端在准备和[派发](../../app/controler/workers/assignment_dispatch.py#L37)时绑定 Job 上下文，授权并构造请求后记录 `job_dispatched`。[Worker](../../app/worker/execution/lifecycle.py#L170) 在创建执行任务前绑定 ID，在异步收尾、归档和重放时从分配或本地执行记录恢复。沿用 Loguru 的任务级上下文，退出后恢复外层值。同一连接上的并发任务互不继承。[日志白名单](../../app/telemetry/logging.py#L28)只输出合法值，对 JSON、文本和转入的标准日志一致生效，不增加指标标签。
4. **结果以提交为准。** 在[结果事务提交后](../../app/controler/workflow/results.py#L235)记录 `job_result`，用现有原因码区分成功和失败。挂起等待重试时不报完成。[已提交结果的重放](../../app/controler/workers/recovery.py#L370)使用同一 ID 和单独的 `job_result_replayed` 事件，避免把补传计为又一次完成。

### 升级与兼容

- PostgreSQL 升级按 Attempt 一次性补齐历史 ID，再按原归属回填 Job。归档任务按载荷里的原 Attempt 回填，无归属的独立任务逐条生成。重复升级不改已有值，不改写历史日志或收据。
- [当前协议 v73](../../app/contracts/protocol/common.py#L13) 拒绝未知字段。新增必填字段随协议升版，控制端和 Worker 需协调升级，版本不符在握手时拒绝。Worker 为新建的[本地执行记录](../../app/worker/state/record.py#L37)保存 `trace_id`。历史记录缺值仍可恢复，Worker 省略该字段，控制端通过原 Job 关联，避免补造第二个 ID。
- 实现时同步更新[组件与消息流](../architecture/components.md#L154)、[工作端存储](../architecture/worker-storage.md)及上述两份操作指南，关联远程执行、升级恢复和[并发日志隔离](../../tests/test_observability.py#L38)用例。

## 取舍

- 只用 Flow ID 会混入上次开工的迟到结果。按 Job 或请求生成则会拆散一次开工，仍需人工串联多条记录。
- 仅在进程内绑定上下文无法跨队列、进程和重启。将 ID 固定在 Job 上会多存一份值，但派发和恢复都能直接从同一条记录取值，无需回查 Flow 当前轮次。
- 直接复用消息 ID 会把一次传输当成整轮执行。独立的随机值也避免把仓库名、用户信息或分配凭据编码进可检索日志。
