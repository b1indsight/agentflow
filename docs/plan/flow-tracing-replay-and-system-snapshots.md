# 从全系统快照差异追到单个 Flow 的状态变化

值班人员发现任务积压时，先对照两份快照，找出哪些 Flow、作业和 Worker 发生了变化。再按 Flow 的活动版本重放，确认哪次业务事件改变了状态。需要查耗时或跨进程故障时，用同一条记录定位 OpenTelemetry Span。

首版提供运维 CLI。重放只在内存中还原账本负责的状态，不重新执行任务、投递通知、调用 GitHub 或修复数据。快照覆盖控制端管理的所有仓库和 Flow，包含控制端最后收到的 Worker 报告。Worker 本机 SQLite、工作目录和 GitHub 实时状态没有共同的事务时点，单独标明观测时间和未知项。快照不能用于灾备还原。

## 现有能力和差距

| 要回答的问题 | 当前依据 | 还缺什么 |
| --- | --- | --- |
| 谁在何时改变了 Flow 状态？ | [领取作业](../../app/persistence/assignments.py#L565)、[应用结果](../../app/controler/workflow/results.py#L682)等路径经过 [FlowStore.transition](../../app/persistence/flows.py#L439)，在业务事务内追加事实。[history](../../app/cli.py#L477) 跨轮次显示活动摘要。 | [事实查询](../../app/persistence/activity.py#L257)按版本排序但未返回版本。[普通转换](../../app/persistence/flows.py#L476)没有统一记录触发作业。需要展示版本、前后状态、轮次和有证据的触发来源。 |
| 在某个版本，Flow 应是什么状态？ | [replay_flow](../../app/domain/flow_policy.py#L117) 从最近的创建或历史快照起算。[verify](../../app/persistence/flows.py#L505) 按账本列核对当前行，历史只读数据跳过。 | 目前只能直接核对最终结果。需要指定截止版本、定位首个失败事实，区分正常跳过、无法重放和状态偏差。 |
| 两个时点之间，整个系统发生了什么？ | [批量 verify](../../app/cli.py#L446) 逐个 Flow 开事务。[指标快照](../../app/persistence/metrics.py#L13)给出聚合值。[数据库](../../app/persistence/database.py#L345)已支持可重复读的只读事务。 | 需在同一事务内导出实体及关联，保留每个 Flow 的事实版本。即使排队总数相同，也要看出哪两个任务交换了状态。 |
| 一次派发在哪个环节耗时？ | 当前主线有[日志白名单](../../app/telemetry/logging.py#L39)和 [Prometheus 指标](../../app/telemetry/metrics.py#L60)。另一个 [PR #439 的设计](https://github.com/b1indsight/agentflow/blob/90174fff05cf42bb4c76b7bff52313b6b8a3f9e0/docs/plan/global-execution-trace-id.md)给同一 Flow 的多轮执行分配稳定的日志追踪 ID。 | 该设计尚未进入评估基线，范围限于日志关联。还需要真实的 Span 父子关系、跨进程传播、采样和 OTLP 导出。 |

## 实施步骤和验收条件

| 步骤 | 依赖 | 交付内容 | 如何判定完成 |
| --- | --- | --- | --- |
| 1. 保留事实版本和来源 | 现有账本 | 统一读取带版本的事实。对能确认来源的新转换，在原事务内记录触发 Job 或操作类型。 | 回滚不留下事实。重复提交不重复记账。同状态的有效写入可见，策略忽略的请求不产生转换。旧事实缺少来源时显示未知。 |
| 2. 展示时间线并按版本重放 | 1 | 增加 `flow trace` 和 `flow replay`，让现有 `verify` 和新命令复用领域规则。 | 验证归档、重新开工、迟到的合并证据、版本跳号、错误归属及正文摘要不符。重放至最新版本与现有校验一致。 |
| 3. 生成全系统快照 | 1 | 增加 `snapshot take`，在同一只读事务中分批导出状态及每个 Flow 的最后事实版本。 | 采集中途另一个事务领取作业，产物里 Flow、Job 和绑定只出现整组旧值或整组新值。失败无半份成品。 |
| 4. 对照两份快照并回查 | 2、3 | 增加离线 `snapshot diff`。按实体报告增删和字段变化，给出受影响 Flow 的版本区间。 | 同一文件对照为空。总数不变的任务替换、仅轮次变化、只有 Job 变化都能定位。拒绝不完整或口径不兼容的文件。 |
| 5. 串联控制端与 Worker | 1、核对 #439 最终接口 | 接入 OpenTelemetry，覆盖派发、执行、结果提交、重试和恢复。可与 2–4 并行。 | 测试收集器能按 Flow 找到两端 Span。并行 Job 不串线，补传不产生第二次执行，关闭采样或收集器离线不影响 1–4。 |
| 6. 联合验收与发布 | 2–5 | 用首次交付、掉线恢复、归档后重新开工串起快照、重放和链路查询，更新操作手册。 | 验证凭据和正文未导出，旧数据可读，协议升级失败可识别。用大量已归档任务测量采集耗时、峰值内存和对领取事务的影响。 |

## 验收演示

以下是拟新增的命令和预期结果。假设测试库中 Flow 42 的首轮为 7，作业 81 正在排队。创建事实为 v1，v2 是展示记录。两次采集之间让 Worker 领取作业，产生 v3 的 `job_claimed` 事实，暂不返回结果。

```sh
agentflow snapshot take --output before.jsonl
# 等待 Worker 领取作业 81
agentflow snapshot take --output after.jsonl
agentflow snapshot diff before.jsonl after.jsonl
agentflow flow trace 42 --after-version 1 --through-version 3
agentflow flow replay 42 --through-version 2
agentflow flow replay 42 --through-version 3
agentflow flow verify 42
```

- 对照结果列出 Flow 42 和 Job 81 从 `queued` 变为 `running`，并给出 Flow 42 的事实区间 `(1, 3]`。时间线在该区间只列出 v3，包含 Attempt 7、Job 81、事件、前后状态和时间。启用采样时，可凭关联标识查询派发和执行 Span。
- 截至 v2，最后生效的事实为 v1，状态仍是 `queued`。截至 v3，状态为 `running`。历史版本与当前行不同是预期行为。此时执行已有的 `verify` 应报告 `1 flow(s) match their ledger`。
- 如果 v3 错绑到其他轮次，回放至 v2 仍成功。回放至 v3 报告 Flow、失败版本和归属错误，非零退出，不输出伪造的最终状态。若作业之后重新排队，两个端点都可能是 `queued`，对照仍应给出推进过的版本区间。

## 跨模块接口与兼容边界

### 单个 Flow 的状态由领域策略重建

- 存储层提供 `versioned_flow_facts(flow_id, through_version)`，返回按版本升序的 `(version, observed_at, fact)`。沿用[账本筛选口径](../architecture/flow-ledger.md#L21)，保留事实的 `occurred_at`。版本只在一个 Flow 内可比，可以不连续。业务时间早于上一条时也按版本处理。
- 领域层提供 `replay_steps(flow_id, facts, *, task_content)`，逐步给出版本、事件、轮次和转换前后的账本状态。原有 `replay_flow` 取同一过程的终态。来源和遥测字段与状态输入分开，禁止把观测字段混入起点模型、比较列或幂等判断。业务层已知触发 Job 时在写入处提供关联，不能按时间猜测。
- 先按截止版本截断，再选最近的合法起点。展示区间的下限只过滤输出，前缀仍需重放。默认上限为本次读取的活动头，超出活动头或缺少起点要报错。历史快照之前缺少证据时声明可用范围。`history_only` 单列为跳过。任务原文仅在库内读取后供领域层校验摘要，输出只含允许展示的状态字段。
- 保留 `history` 和 `verify` 的输出、退出码和锁语义。追踪、重放和快照采集共用[诊断入口](../../app/persistence/diagnostics.py)，只读取数据库配置，在一次可重复读的只读事务内检查现有结构。由[活动存储](../../app/persistence/activity.py)定义事实筛选条件，快照和重放共用。无建表权限的只读账号也应能完成采集和重放。

### 全系统快照由控制端一次读取，差异可离线计算

由持久层的 `capture_snapshot(database)` 在同一个 `Database.read_snapshot()` 内按稳定键分批读取，调用方不得在中途重新开连接或逐项调用带锁的 `verify`。按[控制端表结构](../../app/persistence/schema.py)划定首版范围。

| 范围 | 比较的对象和字段 |
| --- | --- |
| Flow 与轮次 | 包含已归档和历史只读的 Flow、当前 Attempt、状态、归档原因、各轮交付状态、依赖及等待关系。记录各 Flow 的活动头和最后事实版本，缺失时显式标记。 |
| 执行与容量 | 全部 Job，包括独立任务、所属轮次、状态、分配代次、Worker、工作区绑定、租约是否过期、停止请求及调度配额。Worker 用标识和工作区联合定位，保留最后上报时间。 |
| 异步处理 | Webhook 收件、结果应用及副作用、待处理评审、通知、定时任务、GitHub 同步和项目投影的状态及关联键。外部数据只反映最近一次持久化的观测。 |

首行记录格式版本、部署标识、范围、采集时间和来源，之后按实体类型和稳定键输出，尾行记录各类数量和内容校验值。仅允许读取完整文件。限制本地文件权限，写完再原子发布，采集超时则中止。字段按白名单导出，排除凭据、令牌、路径、任务与评审正文、结果载荷和异常原文。

`diff_snapshots(before, after)` 无需数据库。先校验格式、来源、范围、唯一键和完整性，再输出新增、移除、变化及字段旧值和新值。默认忽略采集时间、单纯心跳刷新等噪声，保留在线状态、过期状态和事实版本变化。只推进展示活动头不算业务变化。缺报不能解释为已删除。给出可追溯的 Flow ID 和区间，历史追查需访问同一来源的账本。Job、父子关系及 Worker 状态只能比较采集时的值，不能从 [Flow 账本](../architecture/derivable-flows.md#L79)补出所有中间过程。

### OpenTelemetry 关联执行过程，账本保留持久证据

1. 实施前复核 [#439](https://github.com/b1indsight/agentflow/pull/439) 的实际合入接口。若已合入，复用其 Flow 级标识、原始轮次、作业归属和恢复逻辑。若尚未合入，按部署、Flow、Attempt 和 Job 的现有标识关联，省略缺失的全局标识，不重复迁移或另发一套 Flow ID。
2. 遥测模块管理 SDK、采样和[批量 OTLP 导出](https://opentelemetry.io/docs/languages/python/exporters/)，默认关闭。以一次派发为一条执行链，Span 记录稳定的 `agentflow.trace_id`、Flow、Attempt、Job 和操作类型。区分跨重试不变的 Flow 标识和本次执行的 OTel Trace ID。保留原日志字段，增加 `otel_trace_id`、`span_id` 供精确跳转。单个 Flow 可查到多条执行链，避免长期持有跨数日的根 Span。
3. [控制端派发](../../app/controler/workers/assignment_dispatch.py#L37)按作业注入 [W3C traceparent](https://opentelemetry.io/docs/languages/python/propagation/)。Worker 按分配提取上下文，执行、回传和控制端应用结果建立关联。按单项传递，不给整批[混合消息](../../app/contracts/protocol/messages.py#L170)套同一上下文。[严格协议](../../app/contracts/protocol/common.py#L32)随字段变更协调升版。恢复缺少上下文时按已验证的原 Job 关联，标明链路中断，不伪造父 Span。
4. 活动存储在写入事实时提供 Flow ID、版本和事件。数据库事务负责传递保存点和最外层事务的结果，遥测模块在最外层提交后才将状态变更 Span 标为成功。回滚的版本可以复用，因此用时间线的 `(flow_id, version)` 只查已提交的 Span，用原始轮次和 Job 检索相关派发。重试、回滚和回执补传分别标记。遥测字段不参与权限、结果摘要和去重，不能把上下文当作身份凭证。禁传任意 baggage、原始消息和模型内容。不增加按 Flow 区分的 Prometheus 标签。导出使用有界队列，超时或丢弃可观测，导出故障不能阻塞业务事务。

实现时同步更新[组件职责](../architecture/components.md)、[事实账本](../architecture/flow-ledger.md)、[工作端存储](../architecture/worker-storage.md)、[首次交付](../feature-walkthroughs/first-delivery.md)、[恢复流程](../feature-walkthroughs/recovery.md)和[运维手册](../operations/runbook.md)，在操作示例旁链接对应行为测试。

## 取舍

- 只拼接历史输出和日志会漏掉轮次归属与未采样事件。采用已有账本可复用状态策略，代价是无法追溯历史上从未记录的触发者。
- 逐个查询最新行可能混入多个提交时点。采用单个只读事务可以保持控制端数据一致，代价是大库采集要限制事务时长。跨 Worker 同时冻结会影响执行，且无法覆盖离线节点，因此保留上报时间和未知状态。
- 直接比较数据库备份会连同敏感载荷、心跳及内部存储变动一起导出。选择有版本的字段白名单，新增业务状态时需同步维护导出范围和兼容规则。
