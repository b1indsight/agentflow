# 按 Attempt 顺序增量保存公开历史

打开[会话页](../feature-walkthroughs/conversation.md)时，控制端只补到页面所需位置。Job 完成后，即使页面关闭，控制端也会把完整公开历史保存到自己的持久卷。Worker 离线时仍可读已保存内容。运行中 Job 在同一数据库快照下可以增长。

从 main 的 [Job 活动键和索引](console-activity-job-keys-and-indexes.md)出发，独立替换[后台逐页发布 Worker 活动](../../app/controler/console/sync.py)和[仅从数据库分页](../../app/persistence/activity.py)的路径。保留其他来源的同步、权限、通知、归档、MCP、Fork 和实时查询语义。无需迁移旧任务、支持旧 Amp 格式或兼容旧协议。控制端与 Worker 配套升级。

## 验收示例

Flow 42 的 Attempt 7 只有一个运行中的 Job。准备 100 条转换后各占一项、正文为序号的消息，等第一轮读完再追加 50 条。期间数据库活动版本不变。按[现有接口](../../app/controler/http/console.py)每页最多读 50 条。

```js
async function read(params = {}) {
  const query = new URLSearchParams({ limit: "50", ...params })
  const response = await fetch("/api/flows/42/activity?" + query)
  if (!response.ok) throw Error(String(response.status))
  return response.json()
}
const first = await read()
const snapshot = first.snapshot
const next = page => read({ snapshot, cursor: page.next_cursor })
const second = await next(first)
// Append messages 101 through 150 on the Worker here.
const delta = await next(second)
const a = await read({ snapshot })
const b = await next(a)
const c = await next(b)
console.log(delta.items.map(item => item.body), delta.total)
console.log([...a.items, ...b.items, ...c.items].length)
```

- 第二页读到 100，保留末条游标，返回 `has_more=false` 和 `history_pending=true`。增量恰好是 101 至 150，总数和重读长度都是 150，原有键和顺序不变。完成回执重放也不会重复计数。
- 另一次在请求首次观察到 100 条后，暂停读取，让另一控制端追加 50 条并重建索引。本次页、总数及前后游标仍止于 100，下一次可见 150。
- 在 Job A 运行期间登记评论，再追加 A 的消息，随后同会话启动 B。即使 Worker 时钟偏移，最终顺序也是 A 的全部消息、评论、B。浏览器已读到评论时也能发现新增消息。淘汰正文缓存后一次按准确键和版本取回该评论。
- 空卷读取 A 时首个窗口只产生 20 条就断线。返回已读消息和错误，保留缺口前的位置。重试从有效末端继续，第 50 条可读即返回，不等待 B。请求最新一条时按序补到末端。确认 A 未产生历史才可标明缺口并继续 B。

## 职责与数据流

### Worker 提供边界，控制端登记顺序

[执行器](../../app/worker/execution/executor.py)在新会话从头取起点，复用会话在执行前记下已有完整记录末端。通过[会话与完成回执](../../app/contracts/protocol/execution.py)携带来源和原生边界。停止、失败和重启恢复保留起点，确认进程退出后才采集独占终点。边界采集独立于普通读取配额。假设来源只追加。

控制端核实分配关系后，用 `job_key` 和已有 `(flow_id, attempt_id, key)` 索引幂等追加 `job:123:started` 和 `job:123:completed`。记录 Worker、后端、来源、会话及代次、已知边界和结束状态。拒绝冲突回执。开始事件版本确定整个 Job 在外部活动间的位置，内部按原生顺序和转换顺序排列。边界不计作展示消息。历史正文、逐条位置、块版本和同步进度均不入库。历史对应的 `console_sync` 只持久唤醒和定位来源，移除旧的 Worker 分页进度及重扫逻辑。

### 会话分页只向同步层提出需求

以下是模块间的拟议接口。范围和 offset 指会话可读位置，文件字节位置由文件层管理，原生游标只在同步和存储边界内传递。

```python
ActivityReader.page(flow_id, *, snapshot, cursor, backward, limit, since, parent) -> ActivityPage
HistorySync.ensure(scope, required_range) -> ReadWindow
HistorySync.on_completed(source) -> None
AttemptHistory.read(scope, positions, window) -> HistorySlice
AttemptHistory.append(expected_tail, block) -> Tail
```

1. [浏览器](../../app/controler/web/useConversation.ts)按会话请求 `GET /api/flows/{flow}/activity`，不选 Job。ActivityReader 从 ActivityStore 取外部活动和可见边界，合并 AttemptHistory 本地记录。需要补齐时一次提交范围给 HistorySync，不解释原生游标、不访问 Worker、不循环同步。复用公开消息展示逻辑，包括角色分组、摘要、附件、`metadata.slot` 和按接收者显示的「给你的结果」。详情和版本读取共用身份校验与展示规则。
2. HistorySync 合并同一 Attempt 的前后台需求，按开始版本选第一个未完成同步的 Job。每次主动向 [Worker](../../app/contracts/conversation.py) 请求一个字节窗口，受 Job 边界约束，预算独立于页长和 Job 大小。Codex、Amp、Agy 均先读字节再切完整记录，保留脱敏、截断提示与传输限制。将完整转换后的公开记录交给文件层。达到前台范围立即释放该请求，后台继续至已完成 Job 的终点，持久唤醒在核实对应来源已完成后才确认。只取相关边界，避免每块持锁加载整个 Flow。
3. 已结束且明确无历史的 Job 标明缺口后继续。有起点缺终点、来源冲突、读取失败或未读到终点均阻止越过该 Job。运行时可读到当次观察的末端。各 Attempt 独立推进。
4. HistorySync 为本次请求固定首次观察的运行中末端，后续窗口沿用上限。返回的 ReadWindow 限定本次可见前缀。ActivityReader 在重载索引、并发写入或完成回执到达后仍按同一上限计算记录、总数和游标。跨请求只用 snapshot 固定外部活动和可见 Job 集合，允许已可见 Job 补全。

### 文件末端是唯一进度

控制端独占持久卷，配置 `AGENTFLOW_HISTORY_ROOT/flow-<flow>/attempt-<attempt>.jsonl` 及稀疏 `.idx`，同步更新部署挂载。AttemptHistory 只负责本地读写、校验、索引和恢复，无数据库、Worker 或同步器依赖。HistorySync 使用同一 Attempt 文件锁协调多个控制端，在锁内复核有效末端，每轮至多推进一个窗口。完整块含身份、原生起止、公开记录及校验信息。即使没有可见消息也保存已消费的原生进度。持久化成功后才发布。

索引按稀疏位置记录文件字节偏移和累计条数，可离线从 JSONL 重建。正常追加增量维护，复用已验证范围。截断或中间损坏只保留连续有效前缀，从最后有效块对应的原生游标顺序续拉。临时 I/O 故障保留文件并允许重试。只访问当前范围涉及的 Attempt。

写入、读取、详情、计数、游标及完成确认均核验 Flow、Attempt、Job、Worker 来源和会话身份。数据库 ID 复用后隔离不匹配的旧卷内容，禁止混读、拼接或错误确认。

### 尾部刷新与失败

分页锚点使用登记位置和稳定键，保留正向末条及反向翻页语义。评论位置变化后按键和版本定位。页面可见且 `history_pending` 时即使版本未变也从未完成历史的末条位置刷新受影响区间，按键合并并恢复评论顺序。仅有评论时从该段起点刷新。用 `has_more` 表达当前范围还有可翻页内容。完成后停止额外轮询，页面隐藏时暂停。失败返回可读部分及错误，游标不跨缺口，允许原位重试。仅确认游标失效时返回 409。

## 验证范围

- 后端以验收示例覆盖正反分页、并发增长、完成竞态和重复回执。覆盖三种后端的跨窗口中文、长记录、半行、空投影、工具分组、复用会话、无历史失败、部分历史、停止与重启恢复。
- 并发页面、后台与多控制端争用时验证去重和锁内复核。模拟离线重建、中段损坏、截断、索引暂时不可读、无关 Attempt 故障、旧卷及 ID 复用，逐个验证读写与确认边界。检查拉取次数、索引扫描、数据库查询和版本分配。
- 前端单测和浏览器回归覆盖滚动、评论移位与缓存淘汰、原位重试、可见性切换、尾部刷新停止及原有展示。更新[会话走查](../feature-walkthroughs/conversation.md)、[账本职责](../architecture/flow-ledger.md)和[会话接口](../architecture/conversation-api.md)，说明新数据流与恢复行为。

## 取舍

- 逐条入库或为每块分配活动版本会放大写入，并使数据库与文件各有一套进度。选择控制端持久卷，接受冷读最新一页需按序补齐前缀的成本。
- 按 Job 分页再由浏览器拼接会分散顺序和重试规则。文件层回调同步器也会反转依赖。统一由 HistorySync 推进，ActivityReader 只合并可读范围。
- 严格重放运行中 Job 的旧快照需要跨请求保存额外边界，并阻止原快照读到增长。只限制单次响应。独立修复队列也会重复维护进度，直接复用正常续拉路径。
