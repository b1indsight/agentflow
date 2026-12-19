# Flow 会话查询：按执行归属读取编码记录

要核对「Agent 看到了哪条评审意见，又调用了什么工具」，需要找到执行那轮任务的编码后端。`GET /api/flows/{flow_id}/conversation` 让客户端只凭 Flow ID 就能查询：control 负责找出会话和 Worker，Worker 负责读记录。这个 GET 不保存正文、不发送任务，也不改变 [Flow 账本](flow-ledger.md)。日常在网页上读到的「会话」则来自 control 已经采集的活动快照；两处内容可能暂时不同。[实时路由](../../app/controler/http/api.py#L139-L171) · [控制台活动路由](../../app/controler/http/console.py#L394-L422)

## 请求经过哪些模块？

用 Flow 查会话，要回答三个问题：谁有权读、该去哪里读、哪些记录属于这次查询。下面按请求经过的顺序列出各模块的职责；排查错误时也可以据此判断应该看 control 还是 Worker。

- **HTTP 入口**在 control 上。它识别 owner，校验 Flow ID 和分页参数，启动一次只读查询，把查不到 Flow、等待超时等结果译成 HTTP 状态。调用者只需要能访问 control，不需要知道执行机的地址，更不需要在浏览器里持有 Worker 的连接凭据。[入口实现](../../app/controler/http/api.py#L139-L171)
- **归属与分页服务**把一个 Flow 下的多轮执行整理成有序的会话清单。Flow 是用户跟踪的任务，Attempt 是该任务的一轮执行；后端 session 是编码工具实际写对话的地方。三者不能互换：一轮尚未启动时可能还没有 session，重新开工后还是原来的 Flow，却可能要去另一台机器找另一份记录。[清单构造](../../app/controler/workers/conversation.py#L87-L103)
- **Broker 和 Worker 传输层**负责一次有期限的问答。Broker 在 control 的已注册连接中找到指定 Worker；Worker 收到请求后交给自己的历史读取逻辑。连接上还可能有其他请求或业务结果，所以仅仅收到一个看起来像历史页的回复，并不代表能把它交给这次 GET。[发起请求](../../app/controler/workers/conversation.py#L34-L75) · [回包关联测试](../../tests/test_conversation_proxy.py#L409)
- **源记录读取器**在 Worker 进程一侧工作。Codex 读取本机 rollout，Amp 读取 worker 采集的公开事件，agy 读取本机 transcript。三个驱动都返回 [`HistoryPage`](../../app/contracts/conversation.py)。消费者应原样使用 `next_cursor`；条目 ID 不是文件行号。

还有一个容易混淆的读者：control 的后台采集器也调用这个服务，但它会另外把归一化的条目交给活动存储。网页请求 `/activity` 时看的是那次发布的内容；直接请求 `/conversation` 时，则会触发本次 Worker 读取。比如 Worker 掉线后，前者仍能给出早先保存的说明，后者可能返回 503。选择接口取决于要核对「已保存了什么」还是「现在还能从源头读到什么」。[采集与发布](../../app/controler/console/sync.py#L102-L121)

## 配置与请求

请求经 Cloudflare Access 登录后到达 control。control 验证 `Cf-Access-Jwt-Assertion` 的签名和应用身份，并检查唯一 owner 邮箱；仅有邮箱请求头、Cookie 或普通 Bearer Token 不能直接通过后端验证。`AGENTFLOW_ACCESS_ISSUER`、`AGENTFLOW_ACCESS_AUDIENCE`、`AGENTFLOW_ACCESS_OWNER_EMAIL` 须一起配置；缺一部分会导致配置校验失败，全部未设时接口返回 503。API 响应标记 `Cache-Control: no-store`。[部署设置](../deployment/access.md) · [鉴权测试](../../tests/test_conversation_api.py#L28-L84)

```http
GET /api/flows/42/conversation?limit=1
```

将 `42` 换成正整数 Flow ID。`limit` 默认 100，可取 1–500；首次不要传 `cursor`，续读时原样传回服务返回的 `next_cursor`（1–2048 字符）。下面是响应形状示例，游标是占位符。[路由参数](../../app/controler/http/api.py#L139-L149) · [响应合同](../../app/contracts/conversation.py#L57-L113)

```json
{
  "flow_id": 42,
  "items": [{
    "id": "019eac3b-a60c-7a93-a442-3718f660fc8c:1024",
    "attempt_id": 3, "session_id": "019eac3b-a60c-7a93-a442-3718f660fc8c", "session_generation": 0,
    "timestamp": null, "role": "assistant", "kind": "tool_call", "call_id": "call-1",
    "content": {"text": "", "name": "exec_command", "arguments": "{\"cmd\":\"pytest\"}"}, "truncated": false
  }],
  "sessions": [{
    "attempt_id": 3, "session_id": "019eac3b-a60c-7a93-a442-3718f660fc8c", "session_generation": 0,
    "status": "available", "starts_at_beginning": true, "reached_end": true
  }],
  "next_cursor": "<opaque-cursor>", "has_more": false, "unavailable_reason": null
}
```

`items` 按源记录顺序返回，`kind` 是 `message`、`tool_call` 或 `tool_result`，可用 `call_id` 配对工具调用与结果。`role` 可为 `user`、`assistant`、`tool`、`system`、`developer`；其中 `user` 表示编码后端收到的输入，可能是一段由系统整理的任务提示，不足以识别 GitHub 评论作者。`truncated` 提醒调用者正文或参数被截短，不应当作完整原文。[条目定义](../../app/contracts/conversation.py#L68-L105) · [角色与工具记录测试](../../tests/test_conversation_history.py#L37-L68)

### 从一条工具记录能得出什么结论？

以上面的响应为例，`flow_id=42` 是整页的查询对象，`attempt_id=3` 是这条记录的执行归属。记录中出现 `exec_command` 和字符串形式的 `arguments`，说明历史里有一次调用；要知道测试有没有通过，应继续找同一会话、同一 `call_id` 的 `tool_result` 并读其正文。不能仅凭函数名或助手随后说的「完成」填一条成功结果。若调用和结果刚好在两页，保留调用直到读到下一页；若中间有缺口，标为未找到结果。`timestamp` 允许为空，不要因缺少时间就扔掉调用，或把它和另一轮恰好同名的命令配成一对。[字段约束](../../app/contracts/conversation.py#L68-L109)

一个实际的 [Codex 读取用例](../../tests/test_conversation_history.py#L37-L68)依次写入用户的 `Fix PR feedback`、对应的重复通知、内部推理、公开的 `Checking tests`、运行 `pytest` 的调用和 `passed` 结果。用两条为上限开始读，只得到用户与助手的公开消息；续页得到调用和结果，两者的 `call_id` 都是 `c1`。这里不能以「源文件行数减去显示条数」估计丢了几条消息，因为跳过重复通知和内部内容本来就是格式转换的一部分。

Amp 的例子展示了另一个区别。一条原生消息可以含多个块：同一助手消息里的公开文本和工具调用可以各占一个返回条目；工具结果即使在导出文件的 `user` 消息里，也会成为 `role=tool`。两条文字完全相同的 GitHub 更新，一条有自动化事件标记，另一条来自普通用户，在测试中分别得到 `system` 和 `user`。读取方应保留返回的角色和种类；按正文前缀猜作者会把两者混在一起。[原生块、事件来源及已读前缀修改的测试](../../tests/test_conversation_history.py#L197-L246)

## 谁找到原来的 Worker？

`ConversationService` 先查 Flow 和执行绑定，再按 Attempt 的创建时间、ID 排序，从 `codex_session_id` 取会话（该字段也承载 Amp 和 agy 会话 ID），对相同 session 保留首次归属，最多 128 个。读每一页前，[HistoryWindows](../../app/controler/workers/history.py) 按该 Attempt 最近一次有 Worker 的 `initial` / `revision` 作业选 Worker。于是即使重新开工时换了机器，也不会向新机器索取旧轮次的历史。[归属查询](../../app/persistence/flows.py#L273-L289) · [两台 Worker 的行为测试](../../tests/test_single_session_history.py#L39-L105)

`ConversationBroker` 在这台 Worker 的在线连接上发送一次 `worker.history`：交给后端 `session_id`、`cursor`、`limit` 和可选的 `read_only`。回复要匹配本次调用和连接，Broker 还检查会话 ID、条目数、ID 前缀和续读位置。只有 control 能给结果附上 `attempt_id`、`session_id`、`session_generation`。断连不会把旧请求改投另一台机器；查询取消或超时会释放名额。[请求与回包校验](../../app/controler/workers/conversation.py#L34-L75) · [标注与翻页](../../app/controler/workers/conversation.py#L150-L190)

以开头的请求为例，假设 Attempt 3 在 `worker-a` 上执行。沿一次读取看，三处的“页”各有用途：

| 调用边界 | 传什么，返回什么 |
|---|---|
| [HTTP 路由](../../app/controler/http/api.py#L139-L170) → [ConversationService.read](../../app/controler/workers/conversation.py#L118-L128) | 路由完成 owner 验证后传 `flow_id=42, cursor=None, limit=1`。服务负责返回整个 `ConversationPage`，客户端不提供 Worker 地址或后端会话 ID。 |
| [HistoryWindows.read](../../app/controler/workers/history.py#L154-L164) → [ConversationBroker.query](../../app/controler/workers/conversation.py#L41-L75) | 窗口用 `session_worker(3)` 找到 `worker-a`，传给 Broker 的是这个 Worker ID 和 `HistoryQuery`。数据库归属查询已结束，等 Worker 回包时不持有 Flow 事务。Broker 返回经过校验的 `HistoryPage`，它只描述这一份源记录。 |
| [WorkerBusinessCallbacks.on_history](../../app/worker/transport/business.py#L114-L128) → [WorkerRuntime.read_history](../../app/worker/runtime.py#L386-L411) | Worker 按会话 ID 选读取器，`T-` 开头交给 Amp，`agy-` 开头交给 agy，裸 UUID 交给 Codex；只在发出的副本上处理文件链接。读到的页或 `ConversationFailure` 错误码由[回包逻辑](../../app/worker/transport/business.py#L86-L96)关联到原调用。control 再给条目标上 Attempt 3，并生成供下次 GET 使用的外层游标。 |

例如 Worker 的历史和模型目录查询共用两个异步查询名额，用满时 `on_history` 直接回 `query_busy`。即使 Broker 自己还有名额，这次 GET 也会返回 503：由 HTTP 客户端稍后按原游标重读，运行中的编码 Job 不参与重试。[Worker 名额检查](../../app/worker/transport/business.py#L53-L71) · [HTTP 错误映射](../../app/controler/http/api.py#L161-L166)

| Worker 上的读取器 | 读什么、何时返回不完整结果 |
|---|---|
| [Codex](../../app/worker/agents/codex/history.py) | 在执行所用的 `CODEX_HOME`（默认 `~/.codex`）先查 `sessions` 再查 `archived_sessions`，验证 rollout 文件身份和 `session_meta.id`。按 JSONL 行提取公开 `response_item` 消息和工具操作，跳过重复事件及内部推理；末尾尚未写完的一行留待下次查询。目录最多检查 50,000 项，单页扫描预算 8 MiB。普通记录上限 256 KiB；顶层 `compacted` 检查点可达 8 MiB，只传一条系统消息，不传历史副本或密文。消息用相邻 `token_count` 估算压缩前后上下文，另列输入、输出、总用量；仅当响应 ID 匹配时标为本次压缩调用。缺少一侧计数不计算降幅。 |
| [Amp](../../app/worker/agents/amp/history.py) | 编码首轮与续聊把输入、助手消息和工具活动脱敏后追加到 `worker_root/amp-history/`，按字节游标分页。旧会话没有文件、文件损坏或写入中断时，空闲 worker 用 `threads export` 流式回填；原始导出和候选文件各限 64 MiB，导出限时 20 秒。只有覆盖已知条目且没有并发续写才替换。回填后的旧游标返回 `cursor_invalid`；失败保留旧数据，可再次查询。正常分页不调用 Amp，不跟踪其他客户端的新增或编辑。 |
| [Antigravity CLI](../../app/worker/agents/agy/history.py) | 按 `agy-<UUID>` 读取 `<app_data_dir>/brain/<UUID>/.system_generated/logs/transcript_full.jsonl`，仅当完整日志不存在时读取同目录的 `transcript.jsonl`。目录取 `ANTIGRAVITY_APP_DATA_DIR`，默认是 `~/.gemini/antigravity-cli`，其中 `~/.gemini` 可通过 `ANTIGRAVITY_GEMINI_DIR` 指定。用户请求、助手回复、工具调用和结果可分页查询。忽略内部推理和上下文摘要。CLI 已截短的记录会标记 `truncated`，文件未生成或已清理时返回 `not_found`。[Google 日志路径说明](https://antigravity.google/docs/hooks?tab=cli) · [CLI 日志格式样本](https://github.com/rimio-ai/rimz/blob/main/docs/externals/agent-adapter/antigravity-reference.md#transcripts) |

Codex 登记会话内的相对 Markdown 文件链接时，从原始会话的 `session_meta.cwd` 把路径转为绝对路径。只有在该目录内实际存在的目标才会登记。链接处理不接收该目录，Worker 也不改写原始日志或游标。已经同步过的消息可通过控制台的会话刷新重新读取。agy 按会话 ID 只读查询本机 `conversation_summaries.db`，从 `workspace_uris` 的首项取得原始工作目录；后续附加目录用于本轮 MCP 和图片。两种后端都只登记解析后仍在原工作目录内的相对链接。Amp 和缺少可用工作目录的会话保留相对链接原文。

Codex 工具结果中结构化内嵌 PNG 的数据不计入普通行的 256 KiB 上限，但计入每页 8 MiB 的扫描预算。读取器按内容摘要将 PNG 保存到 `worker_root/history-files/`，出站历史按普通文件登记，只有登记成功的位置才返回文件链接。清理该目录会影响已有链接。

Amp 新采集的条目用工具调用 ID 区分调用与结果，普通文本的 ID 取最近工具锚点及段内序号。回填在两个已知锚点间按顺序匹配，保留已发布的 ID；补入中段的记录不会改变后续文本的序号。若有多种匹配，返回 `history_unreadable`，不替换本地文件。仅从 export 读取的旧会话继续使用原生条目 ID。见[回填验收测试](../../tests/test_amp_driver.py)。

各读取器的条目页预算为 256 KiB。文本和工具参数不按字符数截短；当前页放不下的条目留到下一页，仅当条目单独超过页预算时才截短并标记 `truncated`。已知凭据会脱敏，但不要把响应当作已排除所有秘密的公开日志。Broker 限全局 64 个、每连接 4 个待响应查询；回复条目加共享协议头上限 512 KiB，单次往返预算 30 秒。[Codex 测试](../../tests/test_conversation_history.py#L136-L160) · [Amp 测试](../../tests/test_conversation_history.py#L247-L275)

控制端和 worker 的连接按到达顺序分发消息，处理器由连接单独调度。每条消息内的处理器依次执行，涉及同一作业或同一次请求的消息也保持顺序，结果提交后才发送确认。等待处理器时，连接仍能分发并执行独立的消息，包括历史回复和附件登记。历史回复同其他消息一样经过连接校验和请求匹配。[端到端并发测试](../../tests/test_conversation_e2e.py) · [回包匹配与关闭测试](../../tests/test_conversation_proxy.py)

### 方法契约：什么样的回包可以交给调用者？

从 control 看，`query(worker_id, query)` 要么给出一个校验通过的源页，要么报告失败。`worker_id` 必须对应已注册且已建立连接代次的 Worker；它不是一个可随意换成其他在线节点的负载均衡提示。连接换代后，旧连接上迟到的回复不能完成新请求。等待期间连接关闭，调用者得到 `worker_unavailable`；等待到期得到 `query_timeout`；两条路径和成功路径都会在退出时归还并发名额。[Broker 的进入和退出条件](../../app/controler/workers/conversation.py#L34-L75) · [替换连接的测试](../../tests/test_conversation_proxy.py#L223-L251)

举个回包格式错误的例子：客户端要 `limit=1`，Worker 确实回答了这次请求，且条目也来自正确的 session，却送回两条。Broker 拒绝整页，HTTP 为 `502 invalid_response`，不会替它裁成一条后发布。否则下一游标可能已经越过第二条，客户将永远少读一条。同样，Worker 声明 `has_more=true` 却没给 `next_cursor` 时，control 也不能代猜下一位置。这里的 502 与检索成功但 `items=[]` 是两种结果；不要用吞掉异常并返回空数组的方式兼容它们。[源页校验](../../app/controler/workers/conversation.py#L49-L75) · [坏页用例](../../tests/test_conversation_proxy.py#L280-L325)

`read(flow_id, cursor, limit)` 在这层校验之外负责整个 Flow 的范围。外层游标包含与有序 Attempt、session 和代次有关的指纹。即使原来的后端文件还在，如果这份清单变了，服务也不能保证按照旧清单继续读不会漏掉一轮；旧游标会失效。内层游标则必须属于正在读的 session，源位置非负，身份字段合法。两层分别回答「清单里的哪一段」和「这一段的哪里」，客户端一律保存服务交付的外层值即可。[外层校验](../../app/controler/workers/conversation.py#L128-L153) · [内层校验](../../app/contracts/conversation.py#L21-L54)

## 分页与轮询

每个 HTTP 页最多检查一个 session。内层游标指向该源记录的位置；外层游标绑定 Flow、有序会话及代次。`sessions` 只描述本页：`starts_at_beginning` 表示是否从该会话开头查起，`reached_end` 表示返回的源页已无下一页。最后一条记录来自旧 session 时，可以同时看到 `reached_end: true` 和 `has_more: true`，此时下一次 GET 会切换到另一个 session。最终 `has_more: false` 表示本次已经追到尾部；保留 EOF 游标稍后再查，可以读到新追加的记录。[续读实现](../../app/controler/workers/conversation.py#L118-L190) · [跨轮续读测试](../../tests/test_conversation_e2e.py#L119-L145)

### 客户端如何保存进度

假设两个会话分别只有一条 `one` 和 `two`。首次请求不带游标，即使上限是 100，仍只收到旧会话的 `one`；`has_more=true` 告诉客户端有第二个会话。下一页拿到 `two`，`has_more=false`。此时可结束本次追读，但要留下第二页的游标。若新会话随后追加 `tail`，用这个游标再次查询就只收到 `tail`。如果从第一页重来，先前的 `one`、`two` 又会出现。这个行为在[双 Worker 与尾部追加测试](../../tests/test_single_session_history.py#L39-L84)中有完整的调用顺序。

实现消费者时，可以让一次页面处理同时保存四项：Flow 标识、本页条目、`sessions` 的覆盖说明和响应给出的续读游标。先处理完条目再确认进度：如果写入条目失败却提前推进游标，下次可能跳过整页；如果先保存条目、确认前断线，可以从原游标再读，并用条目 ID 在同一会话下识别重复。这里描述的是客户端的处理建议；GET 本身没有「已读回执」，也不会替读者记住读到了哪里。[服务构造返回页](../../app/controler/workers/conversation.py#L159-L190)

不要用 `len(items) < limit` 结束循环。读取预算可能先于条数上限用完：测试把扫描预算缩小到读完一个不展示的 `turn_context`，第一页没有条目却给出 `has_more=true`，按游标继续才读到 `later`。反过来，Codex 在尾部碰到一条只写了一半的消息时，此次看不到新内容；等换行和剩余字节齐全，继续轮询才会读到完整的 `Done`。两种空页的操作分别是立即翻页和保留末尾游标稍后再查。[扫描预算用例](../../tests/test_conversation_history.py#L151-L160) · [半行追加用例](../../tests/test_conversation_history.py#L55-L68)

## 错误与边界

单条未知消息会显示为系统消息 `[masked]`，混合内容中的未知块只替换该块。页面仍为 `available`，可以继续翻页和从历史创建 Flow。占位符不包含原始类型或正文，不能代替用户要求。损坏的 JSON、身份不匹配和读取超限仍按原有错误处理。[历史分页测试](../../tests/test_conversation_history.py)

旧版 [Amp 历史缓存](../../app/worker/agents/amp/history.py)可能保留 `unsupported=true` 标记。Worker 升级后读取这些缓存时，仍可能将含有可读消息的页面标为 `unsupported`。此时 [fork_flow](../../tests/test_lossy_flow_fork.py) 会继续使用可读消息。如果该页的 `items` 为空，则返回 `history_unavailable`。

看到空 `items` 时，先读同一响应的状态。有 Flow 但无执行绑定或无会话 ID，首次请求返回 200、`unavailable_reason: no_worker` 或 `no_session`。查到了会话但找不到源记录会标 `sessions[].status: not_found`；`unsupported` 表示当前后端无法提供可用的会话格式。旧会话的 Worker 不可用且后面还有会话，则返回 `worker_unavailable` 的空页并允许继续；最后一个会话的 Worker 不可用才返回 HTTP 503。`reached_end` 不能单独证明整段历史完整。[空页与归属处理](../../app/controler/workers/conversation.py#L87-L127) · [旧会话缺失/离线测试](../../tests/test_single_session_history.py#L82-L105)

| HTTP | `detail` 或响应 | 如何处理 |
|---|---|---|
| 401 / 403 | `unauthorized` / `forbidden` | 重新登录或检查 owner、应用身份，避免原样反复请求。 |
| 404 / 422 | `flow_not_found` / FastAPI 参数校验详情 | 核对 ID、limit 和 cursor 长度。 |
| 409 | `cursor_invalid` / `flow_read_only` | 前者清空旧分页状态，从首屏重读；后者是只读历史 Flow，改读已经保存的活动。 |
| 502 | `history_unreadable`、`history_limit`、`invalid_response` | 分别检查源格式/权限、读取上限或 Worker 返回的页面；单纯增加重试次数不能修复坏文件。 |
| 503 | `conversation_api_disabled`、`access_keys_unavailable`、`database_unavailable`、`worker_unavailable`、`query_busy` | 配置缺失先修配置；依赖恢复或并发下降后可重试同页。 |
| 504 | `query_timeout` | 稍后用原游标重读；不必因此重开任务。 |

业务错误通常为 `{"detail":"<code>"}`。HTTP 客户端主动断开时，路由取消未完成的查询；本次 GET 不留下待交付的业务任务。需要对照网页和原始分页结果时，见[会话走查](../feature-walkthroughs/conversation.md)。[错误映射](../../app/controler/http/api.py#L139-L171) · [断连测试](../../tests/test_conversation_api.py#L181-L215)

### 用同一个 Flow 区分三种「目前读不到」

以一项新建任务为例，没有执行绑定时从第一页读，得到的是 200 空页，`sessions=[]`，并带 `no_worker`。作业分配后已有绑定，但 Attempt 尚未写入会话 ID，再读同一地址，原因变成 `no_session`。这两次返回都没有可推进的页；之后有了会话再从头查询。若此时反而带了来自别处的游标，就不能当作正常首屏，服务会拒绝这个续读位置。[无归属分支](../../app/controler/workers/conversation.py#L87-L127) · [从无绑定到有会话的测试](../../tests/test_conversation_proxy.py#L327-L354)

另一种情况是已经有合法会话 ID，Worker 也可以接受请求，但文件早已被移走，两个历史目录都找不到它。此时应查看会话条目上的 `not_found`，记录哪一轮缺资料。若找到的文件宣称属于另一个 session，读取器会报 `history_unreadable`，不能把该文件内容当成本轮历史。这能帮助排查人员区分「源不存在」与「不能确认所读的是正确的源」。释放工作区绑定本身也不等于查无此会话；原 Worker 和源仍可用时可继续读历史。[源缺失用例](../../tests/test_single_session_history.py#L92-L105) · [身份不符用例](../../tests/test_conversation_history.py#L69-L85) · [绑定释放后的查询](../../tests/test_conversation_proxy.py#L343-L354)

## 跨 Flow 的单轮只读查询

[read_flow_history](../../app/controler/workers/flow/service.py) 只接受仍在编码的调用方，目标必须属于同一安装和仓库、有未释放的执行绑定，且未归档、未停止、非历史导入。读取当前 Attempt 时优先选正式会话，首次编码期间可以使用当前 Job 的观测值。

首次授权得到[来源快照](../../app/controler/workers/history.py#L58-L79)，记录调用方 Job、目标执行绑定、Attempt、会话和代次。一次查询最多创建一个读取窗口。每次返回页面或不可用状态前，控制端重新鉴权并将新快照与首次快照比较。来源变化时丢弃在途结果，返回 `cursor_invalid`。同一轮的观测会话经终态确认后，原游标仍然有效。

此路径用 `worker.history(read_only=true)`，禁用文件登记、截图落盘及 Amp 导出回填。Worker 清空工具内容并将配对 ID 摘要化。Worker、Controller 和 fork 共用 [HistoryItem.public_role](../../app/contracts/conversation.py#L83-L88) 筛选 user 和 assistant 消息。查询结果只包含这些消息的正文与匿名工具状态。工具结果只更新匹配的调用。控制台和 fork 保留默认读取方式。

Worker [按格式脱敏](../../app/worker/workspace/credentials.py)正文中回显的完整临时 MCP 令牌，即使没有 `Bearer` 前缀、签发任务已结束也能识别。读取不会改写原始会话文件。旧版签发的无标记裸令牌无法靠格式识别。

[HistoryWindows](../../app/controler/workers/history.py) 绑定当前 Attempt，首次读取时正向扫描到末尾，保留最近一页。向前翻页会重新读取到上次窗口的起点。增量读取从上次 Worker 位置开始。单次扫描最多 64 页，控制端总时限 35 秒。时间或页数耗尽时分别报 `query_timeout` 或 `history_limit`。正文会按请求条数分配长度预算，截断的条目标记 `truncated`。

Controller 在内存中保存最多 1024 个随机游标，15 分钟后失效。游标关联调用方 Job、目标执行绑定、Attempt、会话和代次，只保存位置和工具配对信息。服务重启、游标被淘汰、源文件替换或来源变化后，需重新读取最近一页。详见[行为测试](../../tests/test_flow_history.py)。
