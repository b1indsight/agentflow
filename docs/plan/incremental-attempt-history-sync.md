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

- Attempt 7 已缓存前 96 KiB。调用 `read(attempt7, 65536, 65536)`，前 32 KiB 命中缓存，Worker 只收到 `read(attempt7, 98304, 32768)`。断开 Worker 重读，结果逐字节相同。请求中没有 Job、原生 session、条数、行内序号或原生游标。
- Agy 单行含 501 个工具调用。在第 500 个调用中间切开，按返回字节数续读，拼接结果与一次读完相同。回执确认、执行日志被下一次执行替换、Worker 重启后仍能从同一偏移续读。
- A 的公开终点已固定为 100 KiB，回执尚未送达时原生文件继续增长。A 的终点不变。B 的内容进入同一 Attempt 后，一次范围读取可跨越 A 和 B 的分界。缓存不把整块归给 A，页面按边界把评论排在 A 和 B 之间。
- 读取中途收到结束消息，后台从同一缓存末端续读。让另一个控制端先写入一块，再恢复原请求。确认两边都从锁内复核的连续末端推进，已写内容无遗漏、无重复。重复投递结束消息、停止后重放回执以及 Worker 重启均沿用已确定的终点。

## 职责与数据流

### Worker 提供边界，控制端登记顺序

[执行器](../../app/worker/execution/executor.py)从任务分配取得 Attempt 身份。Worker 持久保存 Attempt 与原生来源的绑定，覆盖复用会话的起点、后端、来源代次及会话更换。绑定独立于[可被后续任务替换的执行日志](../../app/worker/state/execution.py)。只收录本 Attempt 的原生区间。确认退出后固定原生终点，停止、失败及重启恢复也遵守这一规则。确定终点后禁止继续把后续追加计入这段历史。

Worker 将这些区间按顺序流式转换成一条从零开始的公开 JSONL 字节流。为保证断线、附件变化及重启后相同偏移仍对应相同内容，拟在 Worker 本地按 Attempt 增量持久化已生成的公开字节及其原生续读位置。已有前缀不可改写，转换在按需读取或关闭区间时推进。原生边界采集独立于普通读取名额。结束时转换到已固定的原生终点，持久化对应的公开字节终点再发送[结束回执](../../app/contracts/protocol/execution.py)，重放沿用同一终点。回执传递边界并唤醒后台，正文由控制端拉取。

Worker 读取入口只接受已授权的 Attempt、公开字节偏移和长度。返回本次可见末端及所请求半开区间内的字节，短读须能区分到达末端和失败。一次请求以首次观察的末端限制后续窗口的长度。原生文件位置、后端格式和会话定位仅由 Worker 解释。

控制端核实分配关系后，用 `job_key` 和已有 `(flow_id, attempt_id, key)` 索引幂等追加 `job:123:started` 和 `job:123:completed`。记录来源身份、代次、公开字节边界和结束状态。拒绝冲突回执。开始事件版本确定整个 Job 在外部活动间的位置，内部按原生顺序和转换顺序排列。边界不计作展示消息。历史正文、逐条位置、块版本和同步进度均不入库。历史对应的 `console_sync` 只持久唤醒和定位来源，移除旧的 Worker 分页进度及重扫逻辑。

### 控制端按字节提供会话范围，浏览器分条展示

以下接口中的 `attempt` 表示已校验归属的 Attempt，包含 Flow 和来源身份，避免仅凭可复用的数字 ID 定位。两端的 `offset` 与 `length` 均按同一公开流的 UTF-8 字节计算，计入 JSON 转义和换行。控制端文件封装的物理位置只供本地索引使用。浏览器用不透明游标续读，绑定会话范围、稳定键和段内公开字节位置。

```python
ActivityReader.stream(flow_id, *, snapshot, cursor, backward, max_bytes, since, parent) -> ActivityStream
HistorySync.read(attempt, offset, length) -> HistorySlice
Worker.read(attempt, offset, length) -> HistorySlice
AttemptHistory.read(attempt, offset, length) -> HistorySlice
AttemptHistory.append(expected_tail, block) -> Tail
```

1. [浏览器](../../app/controler/web/useConversation.ts)按会话请求 `GET /api/flows/{flow}/activity`。ActivityReader 合并 ActivityStore 的外部活动和 HistorySync 返回的公开历史，按登记顺序交错输出有界帧。它按已登记的公开字节边界划分展示区间，只提交 Attempt、字节偏移和长度，不选 Job、不访问 Worker、不循环同步。控制端保留权限校验和接收者判定。详情与版本读取共用身份校验。
2. 控制端对历史只提供一个范围读取入口 `HistorySync.read`。在已授权的会话范围内，本地 AttemptHistory 是 Worker 公开历史的持久缓存。命中时直接返回，部分命中只补缺少的后缀。若所需起点超出连续缓存末端，从末端按序填补中间缺口。每次向 Worker 请求一个字节窗口，前台所需范围可读就返回。范围读取不加载 Job 列表、不检查 Job 运行状态，也不传递原生游标。缓存块可跨 Job，不能按请求发起时的 Job 标记整块。
3. 结束消息登记公开终点并持久唤醒后台。后台向同一个读取入口请求从连续缓存末端到目标终点的缺失字节。已覆盖目标时直接确认对应唤醒。前后台按 Attempt 去重。明确无历史的区间在页面标明缺口后继续。来源冲突、终点缺失或转换失败时，Worker 只提供连续可确认的前缀，禁止跨过缺口。
4. Worker 的 Codex、Amp、Agy 适配器流式解析、筛选公开字段、脱敏并按字节分段。移除该路径的按条分页和行内序号续读，窗口允许切在任意字节。即使结束消息或并发追加发生在请求中途，原请求仍沿用首次观察的末端标志。控制端按本次返回的可见范围限制响应和游标，索引重载不能扩大该范围。跨请求只用 snapshot 固定外部活动和可见 Job 集合。
5. 浏览器跨网络分块和连续请求增量解码 UTF-8、解析公开消息并分段渲染正文，复用角色分组、摘要、附件、`metadata.slot` 和「给你的结果」。限制可见区外的正文缓存，避免整条拼接后调用 `JSON.parse`。反向读取返回的区间内部仍按正序排列。公开片段带稳定消息键、段内偏移和起止标记，从中段进入时可按需向前补读，缺少开头的片段不能误当成新消息。

### 文件末端是唯一进度

控制端独占持久卷，配置 `AGENTFLOW_HISTORY_ROOT/flow-<flow>/attempt-<attempt>.jsonl` 及稀疏 `.idx`，同步更新部署挂载。AttemptHistory 只负责本地读写、校验、索引和恢复，无数据库、Worker 或同步器依赖。HistorySync 使用同一 Attempt 文件锁协调多个控制端，在锁内复核有效末端，每轮至多推进一个窗口。锁内发现其他写入者已推进时，直接从复核后的文件索引读取新增范围，不另存一份分组进度。每行保存一个有界块，含Attempt 来源身份、公开字节范围、可无损还原的片段及校验信息。块可在消息中间结束，文件恢复只要求块完整。持久化成功后才发布。

索引按稀疏位置记录公开字节偏移与文件物理位置的对应关系，可离线从 JSONL 重建。正常追加增量维护，复用已验证范围。截断或中间损坏只保留连续有效前缀，从最后有效块的公开字节末端顺序续拉。临时 I/O 故障保留文件并允许重试。只访问当前范围涉及的 Attempt。

读写和索引按 Flow、Attempt 和来源代次校验。Worker 校验实际会话绑定。展示、详情、游标与完成确认另核验相应 Job 的登记身份和公开范围。数据库 ID 复用后隔离不匹配的旧卷内容，禁止混读、拼接或错误确认。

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
- 每次从头重放原生转换会重复扫描历史，附件解析结果变化也可能改变已有字节偏移。Worker 保留稳定公开前缀的代价是额外磁盘占用，以及结束回执需要等待剩余转换完成。控制端仍以自己卷上的连续有效末端作为唯一缓存进度。
- 严格重放运行中 Job 的旧快照需要跨请求保存额外边界，并阻止原快照读到增长。只限制单次响应。独立修复队列也会重复维护进度，直接复用正常续拉路径。
