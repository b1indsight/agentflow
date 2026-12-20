# 在 Codex 首轮编码结束前跨 Flow 只读查询进度

同一仓库、同一安装下，Flow A 的编码 Agent 可以按需读取 Flow B **当前 Attempt 已经写入的公开对话和工具状态**。即使两台 Worker 不共享文件系统，B 也无需接收新指令、重新运行或等待首轮退出。查询只反映读到的记录，不能证明进程仍存活或工具执行成功。

HTTP 会话查询、`fork_flow` 和 `read_flow_history` 共用绑定单个 Attempt 的 `HistoryWindows`。调用方按 Attempt 读取，不传后端会话 ID。只有 `read_flow_history` 可以读取首轮运行中的观测会话。控制台、`fork_flow` 和后续编码仍使用正式会话。不增加普通消息、收件箱、命名空间、UUID 迁移、实时插入指令或订阅。

## 验收示例

在隔离环境运行两个 Worker，各有独立的工作区和 `CODEX_HOME`。A 和 B（示例 ID 42）各有一个正在执行的编码 Job。B 是首次编码，当前 Attempt 7 没有正式会话。此时[按正式会话读取](../../app/controler/workers/conversation.py)仍找不到它。

1. B 的可控 Codex 子进程先等待。观察到 `server.execution_started` 已在启动前发出。此时 A 查询得到 `no_session`。
2. 让子进程分两次向 stdout 写出同一行 `{"type":"thread.started","thread_id":"019eac3b-a60c-7a93-a442-3718f660fc8c"}` 和换行并刷新。在 B 本机写入匹配的 rollout 元数据、用户消息「检查导出」、助手消息「正在检查表头」和一个工具调用，保持进程等待。**以下查询必须在解除等待前返回**。

```python
# mcp is Flow A's client. Values below are the structuredContent of each reply.
page = (await mcp.call_tool("read_flow_history", {"flow_id": 42, "limit": 2})).structuredContent
# {"status":"ok","attempt_id":7,"items":[
#   {"kind":"message","role":"assistant","text":"正在检查表头","truncated":false},
#   {"kind":"tool","ref":"t3","status":"not_complete"}],
#  "older_cursor":"C1","next_cursor":"C2","has_more":false}

older = (await mcp.call_tool("read_flow_history", {"flow_id": 42, "cursor": page["older_cursor"]})).structuredContent
# items = [{"kind":"message","role":"user","text":"检查导出","truncated":false}]

poll = {"flow_id": 42, "cursor": page["next_cursor"]}
idle = (await mcp.call_tool("read_flow_history", poll)).structuredContent
# status = "no_updates", items = [], next_cursor = "C2"

# B appends the matching result and another assistant message, then waits again.
delta = (await mcp.call_tool("read_flow_history", poll)).structuredContent
# items = [{"kind":"tool","ref":"t3","status":"completed"},
#          {"kind":"message","role":"assistant","text":"表头已核对","truncated":false}]
# next_cursor = "C3", has_more = false
```

3. 在 B 的工具名、调用 ID、参数、结果、截图、系统和开发者消息中分别放入可识别的测试标记。检查 A 收到的文本、结构化内容、游标和错误都没有这些标记或文件访问链接。B 只收到 `worker.history` 查询。对比读前和读后，Flow、输入、编码与推理 Job 均无新增，B 的分配、进程、工作区和交付状态不变。
4. 放行 B，返回相同 ID 和正常交付结果。原 Job 只结算一次，正式会话可用于下一轮，A 用 C3 仍能读到后续追加。另测等待用户输入、失败和终态重放，对照未启用早报的执行，得到相同生命周期结果。

| 额外场景 | 可观察结果 |
| --- | --- |
| 同一个 Worker 承载 A、B，或 A、B 同时互查 | 不占用新的编码槽位，不阻塞本连接上的历史回复、心跳、停止或终态。 |
| B 已登记，文件尚未出现，随后只写了半行 | 文件缺失返回 `history_unavailable`。半行不消费，补齐换行后续读只出现一次。 |
| 登记前后分别断网、重复上报、终态先到 | 尚未登记时返回 `no_session`，已知会话但断网时返回 `worker_unavailable`。原执行获准恢复后可补报，重复无副作用。终态先到可独立登记，迟到事件不能改写。 |
| 旧连接、错误 token、其他后端、已停止、已换 Attempt 的事件 | 不产生绑定，不续租，不释放工作区，不影响新分配。 |
| 提前登记 S，后报 T，或终态携带 T | 第二次事件不能替换 S。终态冲突按会话不一致失败，不能交付或让 T 成为可续跑会话。 |
| 登记后进程失联且无终态 | 继续执行原有恢复、停止和超时阻塞规则。不可据此自动重跑、恢复会话或激活排队输入。 |
| 工具并行、乱序返回、分页切开调用与结果 | 只更新匹配的引用。未匹配结果不推断成功，结果正文不可见。增量超过一页时沿 `next_cursor` 读完，无重复或遗漏。 |
| 跨仓库、跨安装、仅历史、归档、执行绑定已释放、目标不存在 | 统一返回 `source_unavailable`，不暴露目标是否存在，不发历史请求。 |
| 读取期间 A 的分配失效、B 换轮或释放，或重用其他会话的游标 | 丢弃在途内容。授权失效拒绝访问，已换来源的游标返回 `cursor_invalid`，不得跳到新会话。 |

### 三个入口读取同一段历史

让 B 的两次正式 Attempt 分属不同 Worker。旧会话只有一条消息，当前会话依次写入用户消息、工具调用、对应结果和助手消息。让调用和结果分属两个 Worker 响应页。用同一批记录检查三个入口，工具引用只要求前后匹配。

| 入口与操作 | 预期结果 |
| --- | --- |
| [HTTP 会话查询](../../tests/test_conversation_proxy.py#L339) 用重构前签发的第一页游标继续读取，再在末尾追加消息 | 先前的旧会话不会重复，后续页从当前会话所属 Worker 读取。末尾游标只读到新增消息。旧 Worker 离线仍可跨过缺口，新 Worker 离线仍报告不可用。 |
| [fork 历史选择](../../tests/test_lossy_flow_fork.py) 分别截到调用和末尾助手消息 | 前一个截点中调用仍未完成，后一个截点中已配对。保留原有 XML 掩码、聚合和重复命中候选。验收只检查选取结果，无需创建 Flow。 |
| [跨 Flow 查询](../../tests/test_flow_history.py) 在结果写入前取最近一条，回看后用原游标续读 | 先看到匿名调用，回看只得到当前会话的用户消息。追加结果后，续读更新同一引用并返回助手消息，无原始工具内容。HTTP 和 MCP 互换游标时，各入口按原有参数或游标校验拒绝读取。 |

## 跨模块契约与取舍

### 会话发现只提供读取线索

- 保留 [Worker 的启动顺序](../../app/worker/transport/state.py#L371-L386)和 [Controller 的启动确认](../../app/controler/workers/callbacks.py#L412-L426)。`server.execution_started(job_id, assignment_token)` 仍是启动前的独立通知。
- 在编码执行上下文提供可选的 `on_session_started(session_id)`。仅 Codex 编码调用接入 [observe_stdout](../../app/worker/agents/cli_process.py#L117-L163)，按完整 JSONL 记录识别顶层 `thread.started` 的合法 Codex ID。兼容分块、多行、无关或损坏记录和同一 Job 内的纠正回合。保留输出、超时、取消、字节上限和终态解析。观察回调不等待网络，不把 stdout 传给 Controller。
- Worker 以当前执行身份独立发送 `server.session_started(job_id, assignment_token, session_id)`。只为活动执行保留首个有效 ID，断线时由同一执行在新连接取得 [resume 授权](../../app/worker/transport/state.py#L259-L265)后重报。仅重放结果、恢复被拒或执行已停止时不重发。丢报不阻断终态，不另建持久回执或恢复依据。
- Controller 在同一事务内按[分配约束](../../app/persistence/assignments.py#L58-L67)核对连接 epoch、Worker、Job、token、有效租约和工作区代次。只接受已启动、未收终态、没有停止或归档、属于当前 Attempt 的 Codex 编码 Job。身份从持久化分配解析。与终态接收串行，旧事件无写入，同 ID 幂等，不同 ID 不覆盖已登记或正式会话，仅记不含敏感值的冲突诊断。
- 在 Controller 的 `jobs` 增加可空 `observed_session_id`，仅属于本次分配，换分配时清空。查询优先使用当前 Attempt 的正式 ID，否则仅使用其仍在执行的对应 Job 的观测值。断连待恢复时保留归属，不能改投在线机器。已收结果待应用时，只有相符的会话才可延续读取。停止、失效或换轮后不回退到旧 Job。
- 成功结果仍须携带 `CodingResult.session_id`。保持原始回执及摘要，在生成 PR 等结果操作前核对观测值、原有正式 ID 和终态 ID。冲突走失败路径，禁止写回冲突 ID。终态缺少 ID 时，即使有观测值也不能判定成功。相符或没有早报时仍按[原结果提交规则](../../app/controler/workflow/results.py#L487-L513)登记，包括原本允许记录会话的失败结果。超时、重放和已被取代的交付沿用原规则。

直接提前写 `Attempt.codex_session_id` 会影响[任务续跑](../../app/controler/workflow/attempts.py#L196)和[阻塞后的输入派发](../../app/controler/workflow/service.py#L290-L307)。单独增加一个可空字段的代价是一次增量迁移，收益是[是否可能已执行](../../app/domain/recovery_policy.py#L41-L50)、恢复和重试判断完全无需读取这个字段。把会话 ID 塞进启动通知则必须延后启动确认，失去启动前的保护。

### HistoryWindows 只读取一个 Attempt

[ConversationService](../../app/controler/workers/conversation.py) 按 Attempt 创建 [HistoryWindows](../../app/controler/workers/history.py)，跨 Attempt 时切换窗口。每个窗口只读绑定的那一轮，内部解析会话和所属 Worker。三个入口共用同一条 Worker 单页查询路径，统一构造查询、检查游标是否推进、处理页尾和跨页续读。移除各入口独立请求下一页和推进原生游标的代码。保留 [ConversationBroker](../../app/controler/workers/conversation.py#L33-L74) 对连接、请求关联、会话身份和响应大小的校验。

| 调用方保留的职责 | 交给 HistoryWindows 的职责 |
| --- | --- |
| 会话服务按顺序遍历各轮，保留 HTTP 外层游标、历史缺口和末尾续读位置 | 按指定 Attempt 的正式会话查找原 Worker，读取一页并返回原生续读位置。 |
| [fork](../../app/controler/workers/flow/fork_history.py) 选择截点、生成候选、组织 XML、聚合并交给摘要流程 | 在选定的正式会话中逐页提供条目。与 MCP 共用公开正文筛选及跨页工具配对，按原顺序交付调用和结果，由 fork 决定在哪个截点确认完成。 |
| [Flow 工具服务](../../app/controler/workers/flow/service.py) 负责鉴权、确定当前来源，提供重新校验的方法 | 管理 MCP 游标、最近页、回看和增量读取。每次等待 Worker 后调用来源复核，再交付公开条目或不可用状态。匿名配对和游标隔离到相应查询，不能在调用方之间共享进度。 |

保留两种外部游标。HTTP 客户端和控制台同步要能沿用已保存的跨会话位置，MCP 则必须隐藏底层位置并绑定调用方。把这两种游标合并会破坏旧检查点或放宽读取范围。继续让各入口分别翻页，则每处都得处理空页、游标停滞和末尾追加。

[ActivityStore.page()](../../app/persistence/activity.py#L288-L350) 继续按数据库快照分页，包含 GitHub 活动和历史版本。它的排序键和可见范围与 Worker 文件位置不同。控制台同步通过会话服务复用上述分页，浏览已入库的活动无需连接 Worker。

### MCP 只返回经过筛选的单轮历史

- `read_flow_history(flow_id: int, limit: int = 20, cursor: str | None = None)` 接受正整数 Flow ID 和 1–100 条的上限。新增独立查询 `flow.read_flow_history`，Worker 附带调用方 `ExecutionIdentity`。返回有类型的页或固定错误码。与 `fork_flow` 对同一组编码调用方开放，不占用完成工具，不接受目标 Worker、路径、会话 ID 或指定旧 Attempt。
- 复用 [fork 的调用方和目标校验](../../app/controler/workers/flow/service.py#L74-L120)。在读前、跨页和返回前核验调用方仍有活动的 code 分配和当前连接，目标仍属同一仓库和安装，当前 Attempt、执行绑定、原 Worker、会话及代次一致。网络等待不持数据库锁。同一会话由观测值转为正式值不算换源。
- 仅 MCP 只读查询开启 `worker.history` 的 `read_only` 选项。此模式仅查本地已有记录，保留凭据脱敏，跳过截图落盘、[文件链接登记](../../app/worker/runtime.py#L370-L397)和需要导出回填的旧历史。找不到可读记录就报告不可用。沿用独立查询并发限制与超时，取消时释放等待资源。
- 只输出已脱敏的 user、assistant 消息正文及截断标志。工具仅输出本次读取范围内的匿名引用和状态，`not_complete` 表示尚未见匹配结果，`completed` 只表示已见结果。跨页结果可更新此前的引用。忽略系统、开发者、内部推理和未配对的原始结果。禁止透传 `HistoryItem`、工具名称、参数、原始 ID、输出、图片、文件能力或底层异常。历史文本作为引用数据处理。

### 最近一页、往前翻与向后续读

- 首次返回最近的可见条目，页内按源记录顺序排列。原生历史只支持正向分页，首版在限定总时间、页数和字节数内正向读取到当次末尾，只保留最近一页。预算耗尽返回 `history_limit`，不把早期片段当最新进度。单页响应限制 128 KiB，长消息显式截断，不越过因页满未返回的条目。
- `older_cursor` 只读本页之前的片段，到头为空。回看不移动首次查询的追踪位置。`next_cursor` 从已交付位置向后取增量，`has_more` 表示仍有后续页，到末尾也保留可轮询的位置。复用 [Worker 的文件身份和完整行游标](../../app/worker/agents/codex/history.py#L321-L374)，追加期间不会把半行当成消息。
- MCP 游标用 Controller 限量、短期保存的随机句柄，绑定调用方、目标 Flow、Attempt、会话代次、执行绑定、方向和源位置。只保留分页位置与配对所需的匿名信息，不缓存原始正文或工具数据。过期、重启、文件替换、来源变化或伪造返回 `cursor_invalid`，调用方重新取最近一页。每次仍独立鉴权。
- 有可见内容返回 `ok`。已成功读到末尾但没有可见新增时返回 `no_updates`、空列表和可续读游标。没有会话为 `no_session`，原 Worker 离线为 `worker_unavailable`。已登记但源文件缺失或后端不支持为 `history_unavailable`。忙、超时、数据损坏或页校验失败沿用会话错误码，不能解释为没有进展。

沿用正向分页会增加首次读取长会话的成本，换取不新增持久历史副本或后端倒序索引。直接复用控制台活动快照可能滞后并包含其他轮次。直接调用 fork 会触发摘要推理和创建任务，发编码指令则会唤醒目标，两者均不满足只读要求。

## 兼容与验证范围

在线协议从 [v54](../../app/contracts/protocol/common.py#L13) 升至 v55，Controller 与 Worker 同步升级，沿用版本不匹配拒绝机制。已有 Job 的观测值默认为空，无需回填。保留历史回执、Worker journal、已有正式会话和原查询默认行为。Amp、agy 不要求提前上报，按既有结果登记并读取可用历史。初始化、命名、独立推理不发送本事件。

实现时用受控子进程、真实传输和隔离目录覆盖主示例，复查[跨页掩码](../../tests/test_lossy_flow_fork.py#L197-L235)、[历史分页](../../tests/test_conversation_history.py)、[恢复并发](../../tests/test_recovery_concurrency.py)、[停止协议](../../tests/test_stop_protocol.py)和[结果重放](../../tests/test_result_recovery.py)。同步更新[组件职责](../architecture/components.md)、[会话查询](../architecture/conversation-api.md)、[会话走查](../feature-walkthroughs/conversation.md)和[升级说明](../operations/upgrade.md)，在走查中关联验收测试。
