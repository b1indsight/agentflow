# 用一个 trace_id 追踪整个 Flow

每个 [Flow](../architecture/overview.md#L15) 创建时生成一个 `trace_id`，整个生命周期保持不变。排查问题时，先用它汇总控制端和 Worker 的执行日志，再按 `attempt_id` 区分每次开工，按 `job_id` 定位具体步骤。

- 同一 Flow 的准备、推理、编码、修订和归档共用一个 ID。重试、换 Worker、断线恢复、结果补传和归档后重新开工都沿用原值。
- 每个子 Flow 有自己的 ID，即使它由父 Flow 执行中的工具调用创建。无所属 Flow 的独立 Ask 按 Job 生成 ID，重试同一 Job 时复用。
- 本期只做执行日志关联。未关联到具体执行的 HTTP 请求、Webhook 收件和连接级日志不加 ID。暂不解析外部 `traceparent`，不引入 OpenTelemetry SDK、Span、采样或导出器。

## 验收示例

沿用[取消后重新开工的测试场景](../../tests/test_flow_states.py#L146)，在 Worker 领取前取消首轮，再恢复同一个 Flow。对比恢复前后的 ID。

```python
flow = service.create_flow("owner/repo", 8, 42)
assert flow is not None
first = flow.required_attempt_id
service.cancel(flow)
resumed = service.resume(flow, expected_attempt_id=first)

assert resumed.required_attempt_id != first
assert resumed.trace_id == flow.trace_id
jobs = store.jobs.list_jobs(flow.id)
assert {job.attempt_id for job in jobs} == {first, resumed.required_attempt_id}
assert {job.trace_id for job in jobs} == {flow.trace_id}
```

跨进程验证时，控制端和 Worker 均设置 `AGENTFLOW_LOG_FORMAT=json`，分别收集标准输出到 `serve.jsonl` 和 `worker.jsonl`。按[首次交付](../feature-walkthroughs/first-delivery.md)完成一次执行，归档并等待工作区释放后重新开工，让两轮都实际运行。假设首轮初始化 Job 为 41，用它找到 ID 后检索两端日志。

```sh
trace=$(jq -r 'select(.job_id == 41 and .event == "job_started") | .trace_id' worker.jsonl | head -n 1)
jq -r --arg id "$trace" 'select(.trace_id == $id) | [.attempt_id, .job_id, .role, .event] | @tsv' serve.jsonl worker.jsonl
```

- 同一 ID 下能找到两轮不同的 `attempt_id`，每轮都包含控制端 `job_dispatched`、Worker `job_started` 和控制端 `job_result`。并行 Flow 和[子 Flow](../../tests/test_flow_starts.py#L52) 的日志均不出现。文本日志可用同一个 `trace_id=<值>` 检索。
- 按[掉线恢复](../feature-walkthroughs/recovery.md)在执行中替换控制端，恢复和最终结果仍用原值，且没有重复启动。新一轮开始后补传上轮已确认的结果，重放日志仍标上轮的 `attempt_id` 和原 `job_id`，不能改变新一轮的状态。
- 执行异常时 `job_failed` 保留关联字段，日志仍不包含令牌、提示词或原始异常文本。对比旧库升级前后的待确认结果，补传不改变摘要和接纳结果。

## 跨模块约定

### 在创建 Flow 的事务中确定 ID

按 [OpenTelemetry TraceId 规范](https://opentelemetry.io/docs/specs/otel/trace/api/#spancontext)使用非全零的 16 个随机字节，统一表示为 32 个小写十六进制字符。领域层定义 `TraceId` 的格式与生成规则。[FlowStore.insert_flow](../../app/persistence/flows.py#L330) 持久化只读的 `Flow.trace_id: TraceId`。[重新开工](../../app/controler/workflow/service.py#L221)只切换 Attempt，不生成或改写追踪 ID。

[JobStore](../../app/persistence/jobs.py#L176) 在入队事务中将所属 Flow 的值写入只读的 `Job.trace_id: TraceId`。以持久化归属为准，使用推理槽的 Ask 也可能属于 Flow。[独立归档队列](../../app/persistence/attempt_archives.py#L12) 从被归档的 Flow 取得 ID，保留归档对象的原轮次。重复入队保留原记录。

### 分派时传递追踪信息

[ExecuteRequest.from_job](../../app/contracts/protocol/execution.py#L410) 从已授权 Job 填入 `AssignmentArguments.trace_id: TraceId`。工作区任务沿用任务中的 `attempt_id`。对于[没有工作区身份的 Ask](../../app/contracts/protocol/execution.py#L101)，分配参数增加可空的 `trace_attempt_id: int | None`，仅在 Job 有所属轮次而任务不携带轮次时填写。它不改变工作区绑定或恢复资格。[归档调用](../../app/contracts/protocol/workspace.py#L83) 增加 `FlowArchived.trace_id: TraceId`，沿用已有的 `attempt_id`。

接收端拒绝格式错误或全零的追踪 ID。原分配仍在内存时，Worker [识别重复派发](../../app/contracts/protocol/execution.py#L341)会忽略 `trace_id` 和 `trace_attempt_id`，其余分配参数必须一致。[重启后](../../app/worker/runtime.py#L426-L438)，Worker 只能按本地日志核对 Job、分配令牌、工作区绑定和编码代理。控制端处理心跳、工具调用、停止和结果时，从已核验分配关系的 Job 读取原轮次，不用 Flow 当前轮次替代。追踪信息只用于观测，不参与鉴权、幂等、结果摘要或模型输入。

### 记录每一步和它所属的轮次

控制端在准备和[派发](../../app/controler/workers/assignment_dispatch.py#L37)时绑定 Job 上下文，授权并构造请求后记录 `job_dispatched`。[Worker](../../app/worker/execution/lifecycle.py#L180) 在创建执行任务前绑定上下文，在异步收尾、归档和重放时从分配或本地执行记录恢复。沿用 Loguru 的任务级上下文，退出后恢复外层值。同一连接上的并发任务互不继承。

[日志白名单](../../app/telemetry/logging.py#L39)增加合法的 `trace_id` 和正整数 `attempt_id`，保留已有的 `flow_id` 和 `job_id`。无所属轮次时省略 `attempt_id`。JSON、文本和转入的标准日志使用相同规则，不增加指标标签。

在[结果事务提交后](../../app/controler/workflow/results.py#L243)记录 `job_result`，用现有原因码区分成功和失败。挂起等待重试时不报完成。控制端[在同一事务内核对回执摘要和来源](../../app/persistence/assignments.py#L781-L794)。控制端生成的失败回执即使内容相同，也不进入 Worker 确认流程。只有已生效的 Worker 回执补传时，才按原 Job 记录 `job_result_replayed`。即使原连接的恢复记录已清理，也能按原轮次检索这次补传。

### 升级与兼容

- PostgreSQL 为每个历史 Flow 补一个 ID，再按原 Flow 回填所有轮次的 Job。归档任务优先按载荷里的 `flow_id` 回填，缺失时按 Attempt 查找所属 Flow。[无法确认归属的已结清归档](../../tests/test_attempt_migration.py#L194)和独立 Ask 各自获得一个追踪 ID。重复升级不改已有值，不改写历史日志或收据。
- [协议 v74](../../app/contracts/protocol/common.py#L13) 拒绝未知字段。新增必填字段随协议升版，控制端和 Worker 需协调升级，版本不符在握手时拒绝。Worker 为新建的[本地执行记录](../../app/worker/state/record.py#L37)保存 `trace_id` 和原 `attempt_id`。历史记录缺值仍可恢复，Worker 省略缺失字段，控制端通过原 Job 关联，避免补造第二个 ID。
- 参见[组件与消息流](../architecture/components.md#L154)、[工作端存储](../architecture/worker-storage.md)及上述两份操作指南。验证覆盖[远程执行](../../tests/test_remote_e2e.py#L936)、跨轮次恢复、历史回填和[混合消息的日志隔离](../../tests/test_observability.py#L74)用例。

## 取舍

- 按 Attempt、Job 或请求生成 ID 会把同一 Flow 的日志拆开。按 Flow 统一后，查询单轮需要加上 `attempt_id`，也只能查到日志系统仍保留的记录。
- 仅在进程内绑定上下文无法跨队列、进程和重启。将 ID 固定在 Job 上会多存一份值，但派发和恢复能直接从原记录取值。
- [现有日志](m5-observability.md#2-日志契约)中的数字 `flow_id` 适合定位库内对象。独立的随机值符合 OpenTelemetry 格式，也避免不同部署中相同的本地编号串到一起。
