# 按 Attempt 顺序增量保存公开历史

打开[会话页](../feature-walkthroughs/conversation.md)时，控制端按字节补齐所需范围，浏览器流式解析并按消息组织页面。会话接口取消按条分页和精确消息总数。Job 完成后，即使页面关闭，控制端也会把完整公开历史保存到自己的持久卷。Worker 离线时仍可读已保存内容。运行中 Job 在同一数据库快照下可以增长。

从 main 的 [Job 活动键和索引](console-activity-job-keys-and-indexes.md)出发，独立替换[后台逐页发布 Worker 活动](../../app/controler/console/sync.py)和[仅从数据库分页](../../app/persistence/activity.py)的路径。保留其他来源的同步、权限、通知、归档、MCP、Fork 和实时查询语义。无需迁移旧任务、支持旧 Amp 格式或兼容旧协议。控制端与 Worker 配套升级。

## 验收示例

Flow 42 的 Attempt 7 只有一个运行中的 Job。先准备正文为序号的 100 条消息，等浏览器追到末端再追加 50 条。期间数据库活动版本不变。以下示例中的 `createActivityParser()` 创建的对象代表拟议的浏览器解析器，逐段消费响应流，返回本次读取的快照、续读游标和状态。仅在这个小样例里收集解析出的序号。

```js
async function read(params = {}) {
  const numbers = []
  const parser = createActivityParser()
  let page
  do {
    const query = new URLSearchParams({ max_bytes: "65536", ...params })
    const response = await fetch("/api/flows/42/activity?" + query)
    if (!response.ok) throw Error(String(response.status))
    page = await parser.consume(response.body, message => numbers.push(Number(message.body)))
    if (page.error) throw Error(page.error)
    params = { snapshot: page.snapshot, cursor: page.next_cursor }
  } while (page.has_more)
  return { numbers, ...params, pending: page.history_pending }
}
const first = await read()
const { snapshot, cursor } = first
// Append messages 101 through 150 on the Worker here.
const delta = await read({ snapshot, cursor })
const replay = await read({ snapshot })
console.log(first.numbers.length, first.pending, delta.numbers, replay.numbers.length)
```

- 首轮解析出 100 条，末端仍有续读游标，`has_more=false` 且 `history_pending=true`。增量恰好是 101 至 150，从头重读得到 150 条。浏览器验证键和顺序，完成回执重放也不会重复展示。
- 单条公开正文达 1000 MB，后接一条短消息。让窗口切在中文字符、转义序列和正文中间。验证首段可独立落盘、断线后按字节续传、两条消息均完整可读。逐段核对正文，检查各层内存不随单条长度线性增长。不能因超出一个窗口就丢弃、截断或替换正文。
- 另一次在请求首次观察到第 100 条末端后暂停读取，让另一控制端追加 50 条并重建索引。本次响应的字节、前后游标和 `has_more` 仍受原末端限制，下一次可见新增内容。
- 在 Job A 运行期间登记评论，再追加 A 的消息，随后同会话启动 B。即使 Worker 时钟偏移，最终顺序也是 A 的全部消息、评论、B。浏览器已读到评论时也能发现新增消息。淘汰正文缓存后一次按准确键和版本取回该评论。
- 空卷读取 A 时首个窗口只产生 20 条就断线。返回已读消息和错误，保留缺口前的位置。重试从有效末端继续，所需字节范围可读即返回，不等待 B。请求最新一条时按序补到末端。确认 A 未产生历史才可标明缺口并继续 B。

- 同一 Attempt 的公开历史已经缓存前 96 KiB。从 64 KiB 处读 64 KiB，控制端先取本地 32 KiB，再用缓存末端的续读游标向 Worker 补足余下 32 KiB。重复读取该范围时断开 Worker，结果仍相同，远程请求数为零。示例中的位置只用于核对公开字节，测试让 Worker 返回无法按数字排序的游标。
- 读取中途收到结束消息，后台从同一缓存末端续读。让另一个控制端先写入一块，再恢复原请求。确认两边都从锁内复核的连续末端推进，已写内容无遗漏、无重复。重复投递结束消息、停止后重放回执以及 Worker 重启均沿用已确定的终点。

## 职责与数据流

### Worker 提供边界，控制端登记顺序

[执行器](../../app/worker/execution/executor.py)在新会话从头取起点，复用会话在执行前记下已有完整记录末端。通过[会话与完成回执](../../app/contracts/protocol/execution.py)携带来源和原生边界。停止、失败和重启恢复保留起点，确认进程退出后才采集独占终点。Worker 在发送结束回执前持久化已确定的终点。重放已有结束回执时原样返回，避免重新采样时包含下一个 Job 的内容。边界采集独立于普通读取配额。假设来源只追加。

Worker 独占原生游标的解析、校验和范围裁剪。读取请求携带来源、起点游标、字节长度和适用的终点标志。运行中的首次读取由 Worker 固定本次末端。Worker 返回范围内的公开内容、下一游标和是否已到该末端，后续窗口原样带回该标志。Job 结束消息传递最终终点标志并触发控制端补齐，正文仍由控制端按需拉取。

控制端核实分配关系后，用 `job_key` 和已有 `(flow_id, attempt_id, key)` 索引幂等追加 `job:123:started` 和 `job:123:completed`。记录 Worker、后端、来源、会话及代次、已知边界和结束状态。拒绝冲突回执。开始事件版本确定整个 Job 在外部活动间的位置，内部按原生顺序和转换顺序排列。边界不计作展示消息。历史正文、逐条位置、块版本和同步进度均不入库。历史对应的 `console_sync` 只持久唤醒和定位来源，移除旧的 Worker 分页进度及重扫逻辑。

### 控制端按字节提供会话范围，浏览器分条展示

以下是模块间的拟议接口。Worker 原生字节偏移、转换后公开流的字节偏移、JSONL 文件物理位置分别计算。浏览器用不透明游标续读，游标绑定会话范围、稳定键和段内公开字节位置，避免评论移位改变已读位置。

```python
ActivityReader.stream(flow_id, *, snapshot, cursor, backward, max_bytes, since, parent) -> ActivityStream
HistorySync.read(scope, start_cursor, length) -> HistorySlice
AttemptHistory.read(scope, start_cursor, length) -> HistorySlice
AttemptHistory.append(expected_tail, block) -> Tail
```

1. [浏览器](../../app/controler/web/useConversation.ts)按会话请求 `GET /api/flows/{flow}/activity`。ActivityReader 合并 ActivityStore 的外部活动和 HistorySync 返回的公开历史，按登记顺序交错输出有界帧。它只提交所需的起点游标和字节长度，不选 Job、不访问 Worker、不循环同步。控制端保留权限校验和接收者判定。详情与版本读取共用身份校验。
2. 控制端对历史只提供一个范围读取入口 `HistorySync.read`。在已授权的会话范围内，本地 AttemptHistory 是 Worker 公开历史的持久缓存。命中时直接返回，部分命中只补缺少的后缀。若所需起点超出连续缓存末端，从末端按序填补中间缺口。每次向 Worker 请求一个字节窗口，前台所需范围可读就返回。控制端只保存和转交 Worker 游标与终点标志，不解码、不比较原生偏移、不按后端类型分支。
3. 结束消息登记最终终点并持久唤醒后台读取。后台反复调用同一个范围读取入口，从连续缓存末端读到 Worker 确认的最终终点，再确认唤醒。前后台按 Attempt 去重，按开始版本依次填补各 Job。已结束且明确无历史的 Job 标明缺口后继续。有起点缺终点、来源冲突或读取失败时保留缓存，禁止跨过缺口。运行中读到临时末端只结束本次读取。
4. Worker 的 Codex、Amp、Agy 适配器流式解析、筛选公开字段、脱敏并按字节分段。必要时从原生行首重放转换并跳过已输出的公开字节。即使结束消息或并发追加发生在请求中途，原请求仍沿用首次观察的末端标志。控制端按本次返回的可见范围限制响应和游标，索引重载不能扩大该范围。跨请求只用 snapshot 固定外部活动和可见 Job 集合。
5. 浏览器跨网络分块和连续请求增量解码 UTF-8、解析公开消息并分段渲染正文，复用角色分组、摘要、附件、`metadata.slot` 和「给你的结果」。限制可见区外的正文缓存，避免整条拼接后调用 `JSON.parse`。反向读取返回的区间内部仍按正序排列。公开片段带稳定消息键、段内偏移和起止标记，从中段进入时可按需向前补读，缺少开头的片段不能误当成新消息。

### 文件末端是唯一进度

控制端独占持久卷，配置 `AGENTFLOW_HISTORY_ROOT/flow-<flow>/attempt-<attempt>.jsonl` 及稀疏 `.idx`，同步更新部署挂载。AttemptHistory 只负责本地读写、校验、索引和恢复，无数据库、Worker 或同步器依赖。HistorySync 使用同一 Attempt 文件锁协调多个控制端，在锁内复核有效末端，每轮至多推进一个窗口。锁内发现其他写入者已推进时，直接从复核后的文件索引读取新增范围，不另存一份分组进度。每行保存一个有界块，含身份、原生续读信息、公开字节范围、可无损还原的片段及校验信息。块可在消息中间结束，文件恢复只要求块完整。即使没有可见消息也保存已消费的原生进度。持久化成功后才发布。

索引按稀疏位置记录公开字节偏移与文件物理位置的对应关系，可离线从 JSONL 重建。正常追加增量维护，复用已验证范围。截断或中间损坏只保留连续有效前缀，从最后有效块对应的续读位置顺序续拉。临时 I/O 故障保留文件并允许重试。只访问当前范围涉及的 Attempt。

写入、读取、详情、范围、游标及完成确认均核验 Flow、Attempt、Job、Worker 来源和会话身份。数据库 ID 复用后隔离不匹配的旧卷内容，禁止混读、拼接或错误确认。

### 尾部刷新与失败

正向续读与向前加载均使用字节游标。评论位置变化后按键和版本定位。页面可见且 `history_pending` 时即使版本未变也从未完成历史的已读字节末端刷新受影响区间，按键合并并恢复评论顺序。仅有评论时从该段起点刷新。用 `has_more` 表达当前范围还有可读字节。完成后停止额外轮询，页面隐藏时暂停。失败返回可读部分及错误，游标不跨缺口，允许原位重试。仅确认游标失效时返回 409。

## 验证范围

- 后端以验收示例覆盖正反向字节读取、并发增长、完成竞态和重复回执。覆盖三种后端的跨窗口中文、长记录、半行、空投影、工具分组、复用会话、无历史失败、部分历史、停止与重启恢复。
- 并发页面、后台与多控制端争用时验证去重和锁内复核。模拟离线重建、中段损坏、截断、索引暂时不可读、无关 Attempt 故障、旧卷及 ID 复用，逐个验证读写与确认边界。检查拉取次数、索引扫描、数据库查询和版本分配。
- 前端单测和浏览器回归覆盖滚动、评论移位与缓存淘汰、原位重试、可见性切换、尾部刷新停止及原有展示。更新[会话走查](../feature-walkthroughs/conversation.md)、[账本职责](../architecture/flow-ledger.md)和[会话接口](../architecture/conversation-api.md)，说明新数据流与恢复行为。

## 取舍

- 服务端精确统计消息数、按条分页会让读取依赖消息边界。改用字节预算后，浏览器负责跨窗口解析和按需补读，页面不再依赖总条数定位。
- 逐条入库或为每块分配活动版本会放大写入，并使数据库与文件各有一套进度。选择控制端持久卷，接受冷读最新一页需按序补齐前缀的成本。
- 按 Job 分页再由浏览器拼接会分散顺序和重试规则。文件层回调同步器也会反转依赖。前台和后台共用 HistorySync 的缓存读取路径，ActivityReader 只合并读取结果。
- 严格重放运行中 Job 的旧快照需要跨请求保存额外边界，并阻止原快照读到增长。只限制单次响应。独立修复队列也会重复维护进度，直接复用正常续拉路径。
