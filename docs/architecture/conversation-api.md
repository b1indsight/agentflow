# 控制面怎样同步会话历史

网页会话页通过 [`GET /api/flows/{flow_id}/activity`](../../app/controler/http/console.py) 读取已发布的活动，包括 Worker 消息、工具摘要和 GitHub 讨论。请求加上 `refresh=true` 会安排后台同步，当前响应仍返回本地已有的快照。Worker 离线时已保存的活动仍可读。详见[会话走查](../feature-walkthroughs/conversation.md)。

[SSE 订阅](../../app/controler/web/api.ts)将 Job 完成事件中的 Flow ID 交给 [App](../../app/controler/web/App.tsx)。App 只为当前打开的会话合并通知。[会话读取模块](../../app/controler/web/useConversation.ts)等在途读取结束，从已读游标续读本地快照，并按 Worker 同步状态决定是否补读。该路径不请求来源同步，详见[控制台读取说明](../../app/controler/web/README.md#为什么刷新一次会出现一串-activity-请求)。

## 控制面如何保存历史？

Flow 状态变化、活动绑定的 Worker 重连或手动刷新会触发[后台同步](../../app/controler/console/sync.py)。控制面主动查询 Worker，每页最多 50 条，无需打开网页。已有 JSONL 查询游标的 Flow 继续增量同步，旧版摘要游标从头补读。已离线或已丢失的源记录无法凭活动摘要恢复。

[本地归档](../../app/persistence/history_archive.py)写入 `$AGENTFLOW_HISTORY_ROOT/<flow_id>/<attempt_id>.jsonl`。默认根目录为 `~/.local/share/agentflow/history`。Docker Compose 的 `serve_data` 和 Kubernetes 的 `agentflow-serve-history` 将数据持久化到容器内的 `/var/lib/agentflow/history`。每套数据库使用独立的私有目录，备份时停服并一起备份 PostgreSQL 和该目录。迁移时保留原文件，单独清空目录不会重置数据库游标。

每个 Attempt 单独保存一份 JSONL。每行是一条 UTF-8 编码的 `HistoryItem`，按发布顺序追加。Worker 对外使用 Attempt 前缀，控制端落盘时去掉该前缀。例如 Attempt 3 的 `3:recorded:42` 保存为 `recorded:42`。工具参数和来源截断标记原样保留，附件只保存返回的引用。文件可能含敏感对话，请限制访问并监控磁盘用量，目前不会自动清理。

[同步进度](../../app/persistence/console_sync.py)保存在 PostgreSQL 的 `console_sync` 表。每个 Flow 的 `worker` 行保存下一次查询用的游标，`worker:<attempt_id>` 行保存本地已提交的字节数。

[活动索引](../../app/persistence/activity.py)在 PostgreSQL 的 `console_activity` 中保留 Worker 活动的身份、时间、版本、工具名等元数据。`body` 为空字符串，内部字段 `metadata._history` 记录文件偏移、字节长度和校验摘要。活动列表、正文分页、旧快照和版本对比按索引读取 JSONL。Flow 事件和 GitHub 讨论仍从数据库读取。

- 增量同步和完整重读都只追加新版本。重复读到相同版本时跳过，内容变化时保留旧行，确保旧快照可读。先写文件并执行 `fsync`，再提交活动索引和两个游标。中途退出时，下次同步会截掉未提交的尾部。写盘失败保留原进度，显示 `history_write_failed`，30 秒后重试。
- 控制面启动时单独运行一次[旧正文迁移](../../app/persistence/history_migration.py)。它和后台同步共用 Flow 发布锁，按 Attempt 将数据库中的旧正文写入 JSONL，只有工具摘要时保留截断标记。文件校验通过后才清空数据库正文。无法确定 Attempt 或迁移失败时保留数据库原文，活动列表只显示元数据，正文请求返回 HTTP 503。下次启动会重试已有 Attempt 归属的记录。
- 已建立索引的正文没有数据库副本。文件缺失、记录不完整或校验失败时，相关读取返回 HTTP 503（`history_unavailable`）。请停服并从同一次备份恢复数据库和历史目录，单独刷新无法恢复旧版本。

## 哪些查询会访问 Worker？

网页、MCP 和 Fork 共用 [ConversationService](../../app/controler/workers/conversation.py) 的活动索引和 JSONL 读取逻辑。各入口沿用原有的授权范围和响应格式。

| 入口 | 读取方式 |
| --- | --- |
| 网页活动列表、正文和版本 | 读取控制面已发布的快照。刷新会另行安排同步。 |
| MCP `read_flow_history`、Fork | 只读控制面已提交的 JSONL 快照。归档未就绪时立即报告 `history_unavailable`。 |
| 同步服务 | 只有后台循环领取同步任务，向 Worker 请求历史并发布新版本。 |

MCP 和 Fork 每次打开快照时，[活动索引查询](../../app/persistence/activity.py)一次选出各条消息的最新版本，按首次发布顺序排列。单个快照最多保留 32,000 条索引，超限返回 `history_limit`。同一快照内[分页读取](../../app/persistence/history_archive.py)只按索引定位 JSONL，无需重新分组。后续请求会重新打开快照并校验游标，期间追加或修订的内容不影响已打开的快照。

跨 Flow 只保留公开消息文本，遮蔽附件链接，并用匿名标识匹配工具调用和结果。Fork 沿用原消息 ID 定位截取边界。已选定的归档缺失或校验失败时返回 `history_unavailable`，避免在一次查询中混合两个来源。

## 请求经过哪些模块？

[后台同步器](../../app/controler/console/sync.py) 领取来源为 `worker` 的同步任务，调用 [ConversationService.read](../../app/controler/workers/conversation.py)。它传入 Flow ID、同步游标和页大小。网页活动分页使用独立的游标，无法拿它续读 Worker 记录。

- **归属与分页服务**按顺序列出 Flow 的各轮 Attempt。重新开工可能换到另一台机器，每轮都向当时执行任务的 Worker 查询。[清单构造](../../app/controler/workers/conversation.py)
- **Broker 和 Worker 传输层**负责一次有期限的问答。Broker 在 control 的已注册连接中找到指定 Worker；Worker 收到请求后交给自己的历史读取逻辑。连接上还可能有其他请求或业务结果，所以仅仅收到一个看起来像历史页的回复，并不代表能把它交给当前同步任务。[发起请求](../../app/controler/workers/conversation.py) · [回包关联测试](../../tests/test_conversation_proxy.py)
- **源记录读取器**在 Worker 进程一侧工作。Codex 按 Attempt 读取本机 SQLite，Amp 读取 worker 采集的公开事件，agy 读取本机 transcript。三个驱动都返回 [`HistoryPage`](../../app/contracts/conversation.py)。消费者应原样使用 `next_cursor`；条目 ID 不是文件行号。

Codex 游标按 Attempt 校验，按已返回的记录数续读。旧文件游标失效时，同步器从首页重新读取。详见[存储与恢复](worker-storage.md#codex-的标准历史)。

[查询服务](../../app/controler/workers/conversation.py)遇到旧轮次历史缺失且还有后续轮次时，返回空的 `items`、`attempts[0].status="history_unavailable"`、`reached_end=false` 和指向下一轮的游标。控制台保留该缺口，直到完整重读该段成功。末轮有缺口时仍返回错误，读者可原位重试。

[HistoryPageBuilder](../../app/worker/agents/history_file.py) 按条数和字节数构建页。Codex 以 SQLite 记录数定位下一页，文件读取器按文件边界续读。

## 谁找到原来的 Worker？

[查询服务](../../app/controler/workers/conversation.py)先查 Flow 和执行绑定，按创建时间和 ID 排列 Attempt。每个 Flow 最多读取 128 轮。每次查询前，控制端根据该 Attempt 的[作业记录](../../app/persistence/flows.py)定位原 Worker。

`ConversationBroker` 通过原 Worker 的在线连接发送 `worker.history`，参数包括 `attempt_id`、`cursor`、`limit` 和可选的 `read_only`。Broker 校验调用、连接、Attempt、条目数、ID 前缀和续读位置。断连时请求不会改投另一台机器。查询取消或超时会释放名额。[请求与回包校验](../../app/controler/workers/conversation.py)

例如 Flow 42 的 Attempt 3 在 `worker-a` 上执行，首次同步经过以下步骤。

| 调用边界 | 传什么，返回什么 |
|---|---|
| [后台同步器](../../app/controler/console/sync.py) → [ConversationService.read](../../app/controler/workers/conversation.py) | 传入 `flow_id=42, cursor=None, limit=50`，返回内部使用的 `ConversationPage`，包含本页记录、来源归属和续读位置。 |
| [ConversationService.read](../../app/controler/workers/conversation.py) → [ConversationBroker.query](../../app/controler/workers/conversation.py) | 会话服务用 `attempt_worker(3)` 找到 `worker-a`，传给 Broker 的是这个 Worker ID 和 `HistoryQuery`。数据库归属查询已结束，等 Worker 回包时不持有 Flow 事务。Broker 返回经过校验的 `HistoryPage`，它只描述这一份源记录。 |
| [WorkerBusinessCallbacks.on_history](../../app/worker/transport/business.py) → [WorkerRuntime.read_history](../../app/worker/runtime.py) | Worker 用 Attempt 3 查询本地绑定，选择后端读取器。Codex 可直接按 Attempt 查已录制的条目。Worker 在回复副本中处理文件链接并将 ID 前缀换成 `3:`。控制端生成下次同步用的外层游标。 |

Worker 查询名额用满时，`on_history` 返回 `query_busy`。[同步器](../../app/controler/console/sync.py) 保留原游标，稍后重试。该重试不会重新派发编码任务。[Worker 名额检查](../../app/worker/transport/business.py)

| Worker 上的读取器 | 读什么、何时返回不完整结果 |
|---|---|
| [Codex](../../app/worker/agents/codex/__init__.py) | 按控制端指定的 Attempt 调用 `HistoryStore.read_items()`，按序组装 `HistoryPage`。没有记录时返回 `not_found`。旧会话需从可信 rollout 显式恢复，实时录制与恢复共用 `CodexHistoryConverter.convert()`。 |
| [Amp](../../app/worker/agents/amp/history.py) | 编码首轮与续聊把输入、助手消息和工具活动脱敏后追加到 `worker_root/amp-history/`，按字节游标分页。旧会话没有文件、文件损坏或写入中断时，空闲 worker 用 `threads export` 流式回填；原始导出和候选文件各限 64 MiB，导出限时 20 秒。只有覆盖已知条目且没有并发续写才替换。回填后的旧游标返回 `cursor_invalid`；失败保留旧数据，可再次查询。正常分页不调用 Amp，不跟踪其他客户端的新增或编辑。 |
| [Antigravity CLI](../../app/worker/agents/agy/history.py) | 按 `agy-<UUID>` 读取 `<app_data_dir>/brain/<UUID>/.system_generated/logs/transcript_full.jsonl`，仅当完整日志不存在时读取同目录的 `transcript.jsonl`。目录取 `ANTIGRAVITY_APP_DATA_DIR`，默认是 `~/.gemini/antigravity-cli`，其中 `~/.gemini` 可通过 `ANTIGRAVITY_GEMINI_DIR` 指定。用户请求、助手回复、工具调用和结果可分页查询。忽略内部推理和上下文摘要。CLI 已截短的记录会标记 `truncated`，文件未生成或已清理时返回 `not_found`。[Google 日志路径说明](https://antigravity.google/docs/hooks?tab=cli) · [CLI 日志格式样本](https://github.com/rimio-ai/rimz/blob/main/docs/externals/agent-adapter/antigravity-reference.md#transcripts) |

Codex 录制和恢复时调用 `register_files()` 校验并登记文件，在写入前把完整的本地链接存入正文。普通查询调用 `publish_files()` 后只替换 32 字节的文件 ID，保留编码后的文件名。只读请求及发布失败时使用等长遮蔽。Codex 只读查询在分页前校验原始工具 ID，使用存储的匿名 ID 配对并移除工具载荷。Worker 对其他适配器返回的原始条目执行相同的只读过滤。SQLite 保存的完整公开内容上限为 8 MiB，读取仍受单页预算限制。

agy 从本机 `conversation_summaries.db` 的 `workspace_uris` 首项取得工作目录，只有解析后仍在该目录内的相对链接才能登记。Amp 和缺少可用工作目录的会话保留相对链接原文。

Worker 按内容摘要将历史中的内嵌图片和 `input_audio.audio_url` 中的 WAV、MP3 保存到 Worker 私有目录。仅登记成功的位置返回文件链接，损坏、超限或登记失败时保留占位符。清理目录会影响已有链接。普通文件、历史媒体和 Amp 附件共用 [2 MiB 文件限制](../../app/contracts/files.py#L8)，图片上传仍限 1 MiB。先升级控制端再升级 Worker，避免旧控制端拒收超过旧上限的文件回复。

Amp 新采集的条目用工具调用 ID 区分调用与结果，普通文本的 ID 取最近工具锚点及段内序号。回填在两个已知锚点间按顺序匹配，保留已发布的 ID；补入中段的记录不会改变后续文本的序号。若有多种匹配，返回 `history_unreadable`，不替换本地文件。仅从 export 读取的旧会话继续使用原生条目 ID。见[回填验收测试](../../tests/test_amp_driver.py)。

各读取器的条目页预算为 256 KiB。文本和工具参数不按字符数截短；当前页放不下的条目留到下一页，仅当条目单独超过页预算时才截短并标记 `truncated`。已知凭据会脱敏，但不要把响应当作已排除所有秘密的公开日志。Broker 限全局 64 个、每连接 4 个待响应查询；回复条目加共享协议头上限 512 KiB，单次往返预算 30 秒。[Codex 测试](../../tests/test_conversation_history.py) · [Amp 测试](../../tests/test_conversation_history.py)

控制端和 worker 的连接按到达顺序分发消息，处理器由连接单独调度。每条消息内的处理器依次执行，涉及同一作业或同一次请求的消息也保持顺序，结果提交后才发送确认。等待处理器时，连接仍能分发并执行独立的消息，包括历史回复和附件登记。历史回复同其他消息一样经过连接校验和请求匹配。[端到端并发测试](../../tests/test_conversation_e2e.py) · [回包匹配与关闭测试](../../tests/test_conversation_proxy.py)

### 工具请求与回复

同一 Attempt 内按调用 ID 配对，一次请求对应一次返回。请求和回复可能分处两页，也可能与其他调用交错。缺少 ID 时不要按相邻位置猜测，也不能跨轮配对。[历史读取](../../app/controler/workers/history.py)

### 方法契约：什么样的回包可以交给调用者？

从 control 看，`query(worker_id, query)` 要么给出一个校验通过的源页，要么报告失败。`worker_id` 必须对应已注册且已建立连接代次的 Worker；它不是一个可随意换成其他在线节点的负载均衡提示。连接换代后，旧连接上迟到的回复不能完成新请求。等待期间连接关闭，调用者得到 `worker_unavailable`；等待到期得到 `query_timeout`；两条路径和成功路径都会在退出时归还并发名额。[Broker 的进入和退出条件](../../app/controler/workers/conversation.py) · [替换连接的测试](../../tests/test_conversation_proxy.py)

例如同步器只请求一条记录，Worker 却返回两条，Broker 会拒绝整页并报告 `invalid_response`。直接截掉第二条可能导致游标越过未保存的内容。Worker 声明 `has_more=true` 却没有提供下一页游标时，Broker 也会拒绝该页。[回包校验测试](../../tests/test_conversation_proxy.py)

外层游标绑定 Flow 和有序 Attempt 列表。增加轮次会使旧游标失效。内层游标校验当前 Attempt 和源位置，客户端只需保存外层值。[外层校验](../../app/controler/workers/conversation.py) · [内层校验](../../app/contracts/conversation.py)

## 分页与轮询

每个同步页最多检查一个 Attempt。`attempts` 只描述本页。`starts_at_beginning` 表示是否从本轮开头查起，`reached_end` 表示本轮已无下一页。若同时有 `has_more=true`，下次同步将进入下一轮。最终 `has_more=false` 表示已追到尾部，保留 EOF 游标可继续查询新记录。[续读实现](../../app/controler/workers/conversation.py) · [跨轮续读测试](../../tests/test_conversation_e2e.py)

### 同步器如何保存进度

假设第一次开工在 A 上写了 `one`，第二次在 B 上写了 `two`。即使请求上限很大，读到 A 的结尾仍可能有下一页。用返回的游标继续，才能进入 B。B 后来写入 `tail` 时，从上次末尾继续应只看到新增记录。[双 Worker 测试](../../tests/test_conversation_proxy.py#L339)

1. 同时查看 `items`、`attempts` 和 `has_more`。扫描预算可能让一页没有展示项，仍应沿返回的游标继续。
2. 旧 Worker 离线或文件缺失时，记录对应会话的缺口。若还有后续会话，继续向后读。当前末尾 Worker 离线时保留位置，等待恢复。
3. `has_more=false` 表示本次读到了末尾。轮询时保留末尾游标。切换 Flow、替换源文件或增加 Attempt后，旧游标可能失效。

不要用 `len(items) < limit` 结束循环。页字节预算可能先于条数上限用完。若 `has_more=true`，使用返回的游标继续翻页。轮询同一 Attempt 时保留末尾游标，后续提交的新记录从该位置开始返回。[历史分页用例](../../tests/test_conversation_history.py)

## 错误与边界

单条未知消息会显示为系统消息 `[masked]`，混合内容中的未知块只替换该块。页面仍为 `available`，可以继续翻页和从历史创建 Flow。占位符不包含原始类型或正文，不能代替用户要求。损坏的 JSON、身份不匹配和读取超限仍按原有错误处理。[历史分页测试](../../tests/test_conversation_history.py)

旧版 [Amp 历史缓存](../../app/worker/agents/amp/history.py)可能保留 `unsupported=true` 标记。同步器会记录该段缺口。Fork 需要已完成同步的快照，无法使用 Worker 返回的部分页面。

首次查询得到空页时，先看 `unavailable_reason`。`no_worker` 表示缺少执行归属，`no_attempt` 表示尚无执行轮次。等业务状态变化后再查首屏。[归属与已释放绑定](../../tests/test_conversation_proxy.py)

Worker 查询返回 `cursor_invalid` 时，同步器清空查询游标并安排重读。遇到 `worker_unavailable`、`query_timeout` 或 `query_busy` 时，保留进度等待重试。来源缺口和本次同步失败会分别记录。[同步器错误处理](../../app/controler/console/sync.py) · [覆盖状态测试](../../tests/test_console_sync.py)

Worker 能接受请求但找不到记录时，检查对应 Attempt 上的 `not_found`。本地来源的身份校验失败时，读取器会报 `history_unreadable`。释放工作区后，只要原 Worker 和记录仍可用，后台仍可查询。[源缺失与绑定释放](../../tests/test_conversation_proxy.py) · [身份校验](../../tests/test_conversation_history.py)

## 跨 Flow 的单轮只读查询

[read_flow_history](../../app/controler/workers/flow/service.py) 只接受仍在编码的调用方，目标必须属于同一安装。默认可读同仓库的 Flow，跨仓目标必须由管理员在 [`AGENTFLOW_FLOW_READ_RULES`](../../env.example) 中为调用方逐个授权。控制端先检查目标权限，再解释游标，拒绝时统一返回 `source_unavailable`。目标还须有未释放的执行绑定，且未归档、未停止、非历史导入。授权跟随 Flow ID，切换 Attempt 后仍只读取当前 Attempt 已发布的历史归档。

首次授权得到[来源快照](../../app/controler/workers/history.py)，记录调用方 Job、目标执行绑定、Attempt。一次查询最多创建一个读取窗口。每次返回页面或不可用状态前，控制端重新鉴权并将新快照与首次快照比较。来源变化时丢弃在途结果，返回 `cursor_invalid`。

当前 Attempt 尚无可读归档时，MCP 和 Fork 返回 `history_unavailable`。查询不会入队、等待同步或访问 Worker。

跨 Flow 读取只取 [HistoryItem.public_role](../../app/contracts/conversation.py) 允许的 user 和 assistant 消息，遮蔽附件链接并通过匿名标识匹配工具状态。不会把网页中可见的工具参数或结果正文传给调用方。

Worker [按格式脱敏](../../app/worker/workspace/credentials.py)正文中回显的完整临时 MCP 令牌，即使没有 `Bearer` 前缀、签发任务已结束也能识别。读取不会改写原始会话文件。旧版签发的无标记裸令牌无法靠格式识别。

[HistoryCursors.read_history](../../app/controler/workers/history.py) 绑定当前 Attempt，首次读取时正向扫描到末尾，保留最近一页。向前翻页会重新读取到上次窗口的起点。增量读取沿用上次的来源和位置。归档追加新消息后可继续取增量。归档未就绪时，续读同样返回 `history_unavailable`。若已发布消息的公开内容发生修订，旧归档游标返回 `cursor_invalid`，需从最新一页重新查询。单次扫描最多 64 页，控制端总时限 35 秒。时间或页数耗尽时分别报 `query_timeout` 或 `history_limit`。正文会按请求条数分配长度预算，截断的条目标记 `truncated`。

Controller 在内存中保存最多 1024 个随机游标，15 分钟后失效。游标关联调用方 Job、目标执行绑定、Attempt，只保存位置和工具配对信息。服务重启、游标被淘汰、源文件替换或来源变化后，需重新读取最近一页。详见[行为测试](../../tests/test_flow_history.py)。

后台同步和跨 Flow 工具使用各自的游标，不能互换。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_conversation_api.py tests/test_conversation_e2e.py tests/test_console_sync.py tests/test_conversation_history.py tests/test_conversation_proxy.py
```

确认分页不会吞掉半行或重复前一页。错误的回复身份不能完成查询，旧 Worker 离线也不能掩盖后续会话。

## 历史依据

[重写前的说明](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/architecture/conversation-api.md)
