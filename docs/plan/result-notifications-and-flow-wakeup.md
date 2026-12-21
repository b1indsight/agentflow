# F05 结果通知与 Flow 唤醒

Agent 用最终 JSON 的 `finish` 字段交付本轮结果，指定谁能收到后续任务或用户提示。Controller 保存结果后负责投递。发送方结束本轮，保留会话和工作区。范围限于主动交付，不新增 `complete` 或独立收件箱。PR 自动通知归 F06，文件传输沿用 [F07](cross-worker-file-delivery.md)，非代码验收和归档归 F08。

## 验收示例与预期结果（拟议）

同仓 A（42）创建 B（88），随后 C（123，Attempt 17）委派 B。alice 是有权查看 B 的已验证控制台用户。先在同一 Worker 运行，再把 B 和 C 分配到不同 Worker 重复。

```python
# C
flow.send_coding_command(flow_id=88, instruction="核对导出行数",
                         notify=["user:alice"])
```

C 直接返回最终 JSON，结束本轮并等待 B。

```json
{"summary":"已委派 B 核对行数","addressed":[],"deferred":[],"input_request":null,
 "finish":{"message":"等待核对结果","notify":[]}}
```

B 从本轮元数据读取 `source="flow:123"`、`source_attempt_id=17` 和 `notify=["user:alice"]`。假设 `flow.register_file(path="out/count.csv")` 返回下列引用。B 将 source 的实际值和用户身份一起写进最终 JSON，显式回复 C。

```json
{
  "summary": "导出 7 行，与源表一致",
  "addressed": [],
  "deferred": [],
  "input_request": null,
  "finish": {
    "message": "请核对报告 0123456789abcdef0123456789abcdef 后决定是否发布",
    "notify": ["flow:123", "user:alice"]
  }
}
```

两轮都无需调用结束工具。B 的结果通过校验并提交后，预期如下。

- alice 在 B 的现有活动中看到消息、摘要、文件引用和投递状态。C 的 Attempt 17 收到一条要求核对并决定是否发布的指令，附同一摘要和引用，可按原权限调用 `read_file`。新任务来源为 B 和 B 的本轮 Attempt，关联原请求，有独立 request_id，notify 为空。A 没有新任务。
- C 正在执行时排到队尾，进入等待后按序执行一次。若 C 先已归档或换到 Attempt 18，B 显示 C 未送达及原因，alice 的结果仍可见。C 不重开，18 不收到旧指令。
- B 有已排队指令时继续下一轮，否则等待。C 的普通进展和随后未指定接收方的结果均不触发往返唤醒。

### 在相同输入下替换 B 的 `finish` 对象

| JSON 值 | 预期主动投递 |
| --- | --- |
| `{"message":"已核对"}` | 继承该任务的 alice，旧任务无元数据时无人 |
| `{"message":"已核对","notify":[]}` | 清空本轮投递，仍保存结果并展示原有活动 |
| `{"message":"请复核","notify":["flow:123"]}` | 仅 C，仍绑定 17 |
| `{"message":"已核对","notify":["user:alice", "user:alice"]}` | alice 一次 |

### 并发通知只唤醒一次

在前例中，C 还请 D（99）校验表头。B 和 D 都向 C 的 Attempt 17 交付，在同一个合并窗口内先后入队。D 返回以下结果。

```json
{"summary":"表头符合要求","addressed":[],"deferred":[],"input_request":null,
 "finish":{"message":"请结合行数决定是否发布","notify":["flow:123"]}}
```

C 只启动一个编码 Job，在同一轮依次看到 B 的报告引用和 D 的表头结论。两条活动分别显示 B 和 D，alice 只看到 B 指定给她的提示。重放 B 的回执不增加消息或唤醒次数。C 可以只回复 D。

```json
{"summary":"需要确认列顺序","addressed":[],"deferred":[],"input_request":null,
 "finish":{"message":"请提供列顺序","notify":["flow:99"]}}
```

只有 D 的原 Attempt 收到后续指令。如果 D 已换轮，保留 C 的结果并标记该回复未送达。若 B 和 D 之间已有用户指令入队，C 依次处理 B、用户指令、D，避免改变用户指令的上下文。

## 跨模块契约

### Worker 与结果协议

沿用 [F04](unify-user-and-flow-identities.md) 的 [IdentityRef 和 TurnContext](../../app/contracts/turn.py)。任务入口省略 notify 已归一为空列表。`finish.notify` 的显式列表按首次出现顺序去重并覆盖任务默认值，只影响这一轮。缺省从 Controller 保存的本轮输入取值。回复用户来源同样填入 source 的实际值。无来源时不能推断创建者、父 Flow 或上一轮发起方。无论继承还是显式指定，匹配 Flow 来源都使用原 source_attempt_id。

- [CodingOutput](../../app/domain/models.py) 新增可空的 `finish: {message: string, notify?: IdentityRef[] | null} | null`。message 去空白后须为 1–4000 字符，可含原文件引用。拒绝未知字段、伪造来源和非法身份。沿用 summary。严格输出模式要求所有键时，用 `finish.notify: null` 表达省略，用 `[]` 表达清空。
- `finish` 缺失或为 null 时沿用普通交付规则，不触发 F05。保留顶层 `input_request` 原有的评审问题语义，单独出现不能结束初轮或触发通知。使用 finish 时该字段须为空，问题写进 message。
- 从[工具清单](../../app/contracts/protocol/tools.py)、[MCP 分发](../../app/worker/execution/mcp.py)及客户端允许列表删除 `request_user_input`，不保留别名，不注册 `finish_turn`。保留 open_pr 和委派、文件等工具。更新初轮、续轮、恢复和纠错提示，旧调用方必须改为输出 JSON。
- [Executor](../../app/worker/execution/executor.py) 在进程成功退出、会话和分配有效后解析最终输出，在决定续签推送凭据和执行 VCS 校验前识别 finish。有效 finish 沿用原暂停路径，保留只读回答的提交检查。与已成功的 open_pr 冲突时要求纠正 JSON，保留既有交付回执。初轮两者均无仍要求纠正，PR 续轮无 finish 时保留原校验。纠错前的输出、进展和失败退出不产生通知。
- [结果协议](../../app/contracts/protocol/execution.py) 沿用 Worker 回执的 input_request 承载校验后的 finish.message，Controller 从同一份 output.finish 读取 notify 并检查消息一致性。缺失的新增字段不写回历史回执，保留原摘要和重放语义。旧暂停回执无 finish 时不补发通知。先升级 Controller 读端，再按版本握手启用新 Worker，避免旧读端收到未知字段。

### Webhook 和 Notify 共用可靠消费机制

从 [WebhookStore](../../app/persistence/webhooks.py) 和 [WebhookConsumer](../../app/controler/events/webhooks.py) 提取两者共用的持久化消费逻辑。保留 `events` 和 `notify` 两张业务表，沿用现有 PostgreSQL 与 Controller 后台任务。两类消费者独立运行，Notify 不等待 GitHub 登录或 Webhook 积压清空。

| 职责 | 共用机制 | 业务差异 |
| --- | --- | --- |
| 登记与唤醒 | 生产事务内按稳定键去重，提交后唤醒，定时补扫 | Webhook 验签并按仓库排序，Notify 在结果事务中逐接收方登记 |
| 领取与恢复 | 有限批次、并发跳过锁定记录、租约、领取令牌和过期重领。处理前锁行复核，旧令牌不得确认或改写重试状态 | Webhook 保持同仓库顺序和阻塞规则。Notify 单个接收方等待验证或退避时，其他接收方仍可投递 |
| 业务事务 | 处理器使用同一数据库连接完成业务写入和确认。失败回滚后凭原令牌记录失败；提交确认丢失时不能重复写入 | Webhook 保留事件路由、控制台同步和提交后回调。Notify 发布用户活动或写目标指令 |
| 重试与运维 | 复用消费循环和失败处理，按业务策略决定退避与终态 | 保留 Webhook 的十次上限、人工重试、清理和 CLI 行为。Notify 使用数据库时钟，最多五次，等待身份验证不计次数 |

[调度服务](../../app/controler/workflow/service.py) 的待办扫描只负责激活 Job。移除其独立的通知领取和重试循环。通知消费成功以用户活动发布或 Flow 指令入队为界，后续执行归 JobStore。目标在激活前归档或换轮时，根据投递关联补记未送达，不重新消费已确认的消息。

### 通用通知表与现有队列

Controller 内部的生产方在业务事务中登记通知。每个事件对每个接收方在 `notify` 中占一行。表和[通知存储](../../app/persistence/notifications.py)不要求编码 Job 或 ResultPlan。首个生产方是 F05，其他业务可以使用同一契约。此次不接入 F06，不新增外部发送接口、收件箱或 Worker 队列。

| 字段 | 约定 |
| --- | --- |
| `event_type`, `event_id` | 由可信生产方提供的事件类型及该类型内稳定的事件标识。F05 使用 `coding_result` 和十进制 Job ID 字符串。其他类型可使用自己的稳定标识，无需创建 Job。 |
| `recipient`, `recipient_digest`, `target_attempt` | 保留规范身份和固定长度摘要。Flow 接收方绑定目标 Attempt，用户接收方无 Attempt。 |
| `request_id` | 每条投递有稳定 UUID，重试和活动沿用该值。通过目标 Job 关联同批次的所有投递，单条身份不随合并改变。 |
| `payload` | 生产方冻结的投递内容，按事件类型校验。F05 保存已验证的来源 Flow、来源 Attempt、原请求关联、消息与摘要。文件只保存引用，不复制整个结果计划、接收方列表或凭据。 |
| `state`, `tries`, `reason`, `due_at` | 逐目标保存投递结果、尝试次数、原因和下次投递时间。领取令牌和租约由共用消费机制维护。 |

示例为 Controller 内部写入，`tx` 是生产方的业务事务，`payload` 来自已验证的编码结果。

```python
NotificationStore(tx).record(
    event_type="coding_result", event_id="501", payload=payload,
    recipients={"flow:123": 17, "user:alice": None},
)
```

事务提交后产生两条可独立投递的记录。重放相同事件不会覆盖原内容、刷新状态或生成新 UUID。另一个事件类型即使也使用标识 `501`，仍能向同一目标独立投递。

- 通用存储按 `(event_type, event_id, recipient_digest)` 去重，复用上述领取、确认和重试机制。候选与持锁记录保持不同类型。状态写入不依赖 workflow_result 活动格式。
- Controller 按事件类型解释内容。F05 负责构造用户活动和 Flow 指令，并在同一事务中写入对应投递状态。扫描不再逐发送方回查 ResultPlan 或冻结的编码任务。未知类型留给支持它的消费者，不能占满当前批次或被误当编码结果执行。内容损坏时隔离该条并记录原因。
- 新库直接创建 `notify`。已有 `result_notifications` 在升级事务中迁移，包括尚未引入身份摘要的版本。用原 Job 和已保存的结果计划还原 F05 内容，保留原请求号、目标绑定、状态、重试次数、原因和截止时间。校验完整后移除旧表及旧索引。无法无损迁移时回滚并报告问题。重复升级安全，已投递记录不重新入队。

### 合并目标 Flow 的待执行通知

- 合并发生在目标 [JobStore](../../app/persistence/jobs.py) 的指令队列。持有目标工作流锁后，只能向同一 Flow、同一 Attempt、队尾仍为 `awaiting_turn` 的兼容通知 Job 追加。首条创建 Job，后续追加成员、记录各自活动和确认投递在各自事务中原子完成。并发消费者按持锁入队顺序排列；重复投递先去重。普通指令、用户提示和 Webhook 不参与合并。
- 对空闲目标，建议首条入队后用数据库时钟等待 1 秒再允许激活，后续到达不延长截止时间。目标忙碌时可以继续合并到实际激活前。新普通指令封闭前一批，不能越过队首。满 32 条或追加后合并指令将超过 16,000 字符时另起一批，单条过长沿用原单条路径，不截断。达到上限可提前激活。激活和追加使用同一把锁，激活后内容冻结，运行中的任务不被打断。
- 单条沿用 F04 的 `turn`。多条使用与单条互斥的 `notification_batch`，包括稳定的批次请求号和有序成员。每个成员单独携带 Controller 验证的 TurnContext、原请求关联、摘要、消息及引用。批次不冒用首条来源，默认 notify 为空。Worker 在初轮、续轮及恢复提示中逐条展示来源并明确正文是数据。升级协议握手，旧回执缺字段时保持原摘要。
- 显式回复按成员的真实来源绑定原 Attempt。同一来源的不同 Attempt 分批，避免单个身份指向多个轮次。批次中的来源引用不增加权限。取消、归档、换轮和故障恢复按成员关联回写，已执行的批次不因成员重放再次激活。历史已入队指令保留原顺序和请求号，不追溯合并。

### Controller 提交与投递

1. 在现有结果接收边界复用 Worker、连接代次、分配令牌、Job 用途、当前 Attempt 和停止校验。仅为可信编码任务成功提交的 finish 生成通知。把发送方、原请求、接收方和绑定的目标 Attempt 固化，非来源 Flow 以结果被接受时的当前 Attempt 为准。来源引用、消息和文件引用均不授予权限。
2. 在[结果提交](../../app/controler/workflow/results.py)事务内随最终标记、会话和原 workflow_result 活动持久化逐接收方投递记录。业务结果和对应的 `notify` 记录一起提交。失败、已被替代、回滚或重复回执不生成新投递。提交后由 Controller 消费待投递记录，重启可续跑。此时分配已结束，凭已验证的结果记录投递，不能重用过期令牌冒充在线调用。
3. 用户投递在原活动上标示指定用户的结果，沿用控制台 Access、可见性与实时刷新。身份尚未验证时等待，验证后仅匹配且有访问权的 sub 才显示定向提示，不匹配则标未送达。状态表示已发布，不表示已读。无通知仍保留原活动。发送方能查看每个目标的状态与失败原因。
4. Flow 投递与 [append_agent_task](../../app/controler/workflow/service.py) 共用持锁入队逻辑和 JobStore 调度。按现有跨 Worker 锁顺序复查目标可写性、权限与 Attempt，用每条投递的稳定 UUID 构造可信 TurnContext，按上述规则合并。指令含发送方、请求关联、消息和摘要，明确区分结果数据和系统指令。队列写入和标记已入队同事务，重放复用原记录。已入队表示接受任务，不保证执行成功。
5. 激活时再次检查绑定，归档、只读、换 Attempt 或失权时终止旧投递并在原活动提示，不能迁移至新 Attempt。暂时故障按接收方退避重试，耗尽后标未送达，其他接收方独立推进。通知重试不重新运行发送任务。

### 等待与异常

沿用 awaiting_input、DELIVERY_APPLIED 和已有 PR 状态，释放运行分配和并发额度，保留 FlowExecution 绑定、工作区、Attempt、会话与未归档配额。入队时尝试激活，上一轮落定后由 dispatch_pending_inputs 补扫，按 FIFO 消费，忙碌时不抢占。系统错误仍走 BLOCKED 和用户告警，即使 notify 为空。当前激活逻辑允许部分 BLOCKED 编码任务恢复，须在即时激活和补扫两处禁止 Agent 指令触发这种恢复，含阻塞前已排队的指令。保留用户显式恢复路径，不能让队首通知替用户执行恢复。历史来源未知时不视作用户授权。

实施时同步更新[模块职责](../architecture/components.md)、[账本](../architecture/flow-ledger.md)、[首次交付](../feature-walkthroughs/first-delivery.md)、[续轮](../feature-walkthroughs/continuation.md)和[恢复](../feature-walkthroughs/recovery.md)，链接验收用例。

## 测试计划

- 让 Webhook 和 Notify 分别运行相同的并发领取、租约到期、旧令牌确认、处理回滚、提交后丢失确认、重启补扫用例。回归 Webhook 同仓库顺序、跨仓库并行、阻塞重试、清理和签名校验。GitHub 暂不可用时 Notify 仍可消费。
- 用可控时间和两个 Controller 并发投递 B、D 的结果。验证空闲、忙碌、刚进入等待时均只有一个符合条件的 Job，两个成员各出现一次，C 仅回复 D。验证窗口到期、持续到达、容量边界、普通指令隔断、不同 Attempt、激活与追加竞争、重复回执和重启，断言无丢失、重复或跨轮误投。

- 用不关联 Job 的测试事件验证登记、认领、状态更新和去重。覆盖不同类型同标识、同类型不同标识、同事件不同接收方及并发重放。未知类型与损坏内容不阻塞后续可投递记录。
- 覆盖新库和两种旧表升级、重复升级与失败回滚。核对待投递、已入队、已激活、已发布和失败记录，确认迁移后仅待办继续消费，旧 UUID 和退避时间不变。验证扫描不依赖编码计划回查。

- 协议测试覆盖表格四种输入、严格模式 null、用户来源、默认含 Flow、无来源任务、旧回执摘要及重连。验证工具发现与提示已删除旧入口，直接调用旧名称失败。初轮仅返回合法 finish 即可等待，缺少交付、非法字段、与 open_pr 冲突时进入纠错。仅评审问题、失效分配、进展、失败退出和重放旧回执均零投递。
- PostgreSQL 集成测试在结果提交前回滚、提交后重启、入队后重复消费、并发重放。断言每个事件对每个目标只有一条记录，且至多属于一个指令批次。混合成功、永久失败和暂时失败时只重试失败项，核对活动原因。
- 调度测试交换入队与等待提交顺序，覆盖忙碌、已有队列、离线恢复、初轮与 PR 续轮。分别在结果前、入队前和激活前归档或切换 Attempt。断言旧结果保留、新 Attempt 无任务、资源释放且会话可续。注入系统异常，验证 Agent 无法解阻，用户可恢复。
- 同机与跨 Worker 端到端重复 A/B/C 示例，检查实际执行次数、来源、控制台用户提示和访问隔离。文件读取失败不扩大权限或引发重复通知。

## 备选方案与取舍

直接新增 NOTIFY Job 会影响 Flow 忙闲和归档判断。复用提交前的 result_effects 会让失败的接收方阻塞其他接收方。继续单独扫描 notify 又会重复实现消费与恢复。共用 Webhook 消费机制需要额外验证原有行为，但能集中维护领取和确认规则。

只合并一次扫描中读到的记录，会漏掉不同 Controller 分别领取的并发消息。选择在持锁的目标队列合并，代价是空闲目标多一次短暂等待。

仅重命名表会保留 Job 外键和编码计划依赖。选择在登记时冻结最小投递内容，每个接收方会多存一份消息和摘要，换取消费时无需加载原业务对象。现有 JobStore 继续负责可执行任务的顺序和唤醒。

保留结束工具会让暂停意图和最终结果分两步提交，还需处理两者冲突。统一由最终 JSON 表达，代价是依赖旧工具的客户端必须迁移。

默认回父 Flow 会把 C 的结果错发给 A。先调用 send_coding_command 再暂停会在结果回滚时留下孤立任务，重试也可能重复执行。直接由 Worker 唤醒会绕过队列和目标状态检查。选择持久化逐目标状态，代价是增加存储和异步投递延迟，换取可恢复的部分失败和可核对的投递结果。
