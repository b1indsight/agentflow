# 前端按会话分页，Controller 按 Job 拉取并按 Attempt 存文件

Controller 在收到 Job 完成回执或用户请求会话时，向原 Worker 拉取缺失内容。前端只等待本页所需范围，Controller 独立补齐已完成 Job。Controller 按 Flow 组织历史，每个 Attempt 的所有 Job 共用一份文件。Session 用于定位 Worker 上的原始记录。Controller 只向 `console_activity` 追加 Job 开始与结束事件，文件层维护同步进度。新采集的 Worker 消息、工具参数和结果均写文件，数据库不保存这些正文或摘要。GitHub 活动、用户提交的指令、业务事件及任务结果回执保持原有职责。

## 验收示例

Flow 42 的第一个 Attempt 在同一 Session 中先后执行 A、B 两个 Job。构造一段会话，最新 20 条活动来自 B，上一页同时包含 A、B 和一条 GitHub 活动。先让完成时的拉取因 Worker 离线而中断，初始缓存为空。恢复 Worker 后打开 Flow 详情，再进入[会话页](../feature-walkthroughs/conversation.md)，沿用现有的活动接口。

```js
const read = async params => {
  const query = new URLSearchParams({ backward: 'true', limit: '20', ...params })
  return (await fetch('/api/flows/42/activity?' + query)).json()
}
const latest = await read({})
const earlier = await read({ cursor: latest.previous_cursor, snapshot: latest.snapshot })
const again = await read({})
```

- 打开详情不请求 Worker 正文。读取最新一页时 Controller 只拉取 B。浏览器收到 20 条独立的活动记录，工具调用和结果沿用原有展示方式。
- 向前翻页时 Controller 按需补齐 A 和 B 未缓存的区间，和 GitHub 活动按会话顺序合并，跨页不重不漏。两段历史写入同一个 Attempt 文件。再次读取已缓存的页面不访问 Worker。重启 Controller、断开 Worker 后仍能查看已缓存的页面。
- 在 Worker 在线的情况下，B 结束后，Flow 42 在第二个 Attempt 中复用原 Session 执行 Job C。读取 C 时只将 C 的区间写入第二份文件。第一份文件保持不变，跨轮次浏览时 A、B、C 各出现一次。删除第二份缓存再读取 C，只重新拉取 C。
- 若 B 仍在运行，刷新 B 只从已缓存末端继续，半行待写完再展示。结束后以最终边界封口。未缓存区间遇到 Worker 离线应明确显示缺口并允许重试，不能把它当作空历史。
- 检查数据库中每个 Job 的边界事件，确认消息和工具正文没有进入正文列或元数据。长工具输出受原有 Worker 公开数据限制，取消[采集器额外的 2,000 字符截断](../../app/controler/console/sync.py#L191-L204)，保留来源截断标记。

### Job 边界事件只追加

以 Job 123 为例，在开始、结束、重放回执和恢复文件索引后分别查询：

```sql
SELECT version, key, metadata
FROM console_activity
WHERE flow_id = 42 AND attempt_id = 7
  AND key IN ('job:123:started', 'job:123:completed')
ORDER BY version;
```

- 确认开始后只有 `job:123:started`。确认结束后追加 `job:123:completed`，开始行的版本和内容保持原样。两条记录的版本无需连续。结束事件表示执行进入终态，历史是否同步完整仍需校验文件。
- 重放相同回执、分次拉取、断线重试和重建稀疏索引后，查询仍返回原来的两行。对同一事件收到冲突的来源或范围时报告缺口，不覆盖原记录，也不追加第二份冲突凭证。
- 只看结束事件之前的快照时，不能把后来收到的最终游标当成本次读取的目标。

### 页面返回与后续同步

- 给 Job A 写入长短不同的记录，让一次字节读取停在中文字符中间，下一次停在一条长工具结果中间。拼接后每条记录只能出现一次。让 Worker 在已覆盖页面所需末端后暂停，前端此时应收到页面。后续请求失败不能撤销已返回的页面，页面关闭后 Controller 仍可补齐至 Job 最终游标。
- 交错写入同一 Attempt 的两个 Job，删除稀疏索引并重启。重建后使用原游标正向和反向读取，消息顺序、边界和内容都应保持一致，不能读到未发布的尾部。
- 无人打开会话时，完成回执也触发补齐。若此时已经有前端请求拉取同一范围，两者共用进度。重放回执不重复写入。读取最新一页必须先确定末端，不能将当前已缓存的最后一条当作最终消息。
- 运行中首次请求在取得 Worker 末端前失败，显示可读消息和错误。期间又产生 5 条消息。重试取得末端后用新版本发布，持有旧版本的另一客户端能通过刷新看到新增记录。若失败前已经确定末端，则同版本重试只补到该末端。
- 让 Worker 时钟快两分钟，Job 执行期间插入一条 GitHub 评论。按下面的排序提案，先后分页、反向翻页和缓存恢复都应得到同样的顺序，每条记录恰好出现一次。

### 同一版本中断后重试

另取一个已结束的 Job，快照 16 下只有它的 100 条消息。浏览器请求前 50 条。控制 Worker 在已交付的字节范围恰好覆盖 20 条完整消息时断线，恢复后重试。这里的条数用于核对展示结果。

```js
const readPage = async () => (await fetch('/api/flows/42/activity?snapshot=16&limit=50')).json()
const page = await readPage()
console.assert(page.snapshot === 16 && page.items.length === 20)
console.assert(page.error === 'worker_unavailable')
// 恢复 Worker 连接后，重放原请求。
const retry = await readPage()
console.assert(retry.snapshot === 16 && retry.items.length === 50 && !retry.error)
console.assert(new Set(retry.items.map(item => item.key)).size === 50)
```

- 首次响应显示已同步的 20 条和可重试错误。浏览器保留当前阅读位置，停止自动翻页。切走再回来仍能重试。没有一条可读时返回空列表和错误，不能显示为已读完。
- Controller 从上次连续落盘的来源游标续拉。重试成功后，浏览器按原请求替换临时页，前 20 条不重复。用成功响应的游标读取下一页，最终 100 条各出现一次。补齐过程不产生新活动版本或新增消息通知。
- 再模拟中间一个文件块不可读。仍展示同页可读的消息和 GitHub 活动，提示缺口。重试后按原顺序插回缺失记录，不能从最后一条可见消息继续而跳过中间缺口。

## 模块边界与契约

### Worker 确定来源边界，Controller 决定何时拉取

- Worker 在调用 Agent 前后记录当前 Session 的原生起止游标，区间左闭右开。新建会话从起点开始；续用会话从本次调用开始前的完整记录边界开始。随[执行协议](../../app/contracts/protocol/execution.py)中的会话绑定、结果或停止回执传递边界元信息，不主动发送历史正文。运行中仅有起点，读取上限为本次请求可见的完整记录末端。
- Controller 依照已确认的执行归属登记 Job、Attempt、Worker、后端、Session 和代次。一个 Job 如因[回退](../../app/worker/state/record.py#L29-L34)跨会话，在结束事件中按调用顺序列出各自区间。重放回执不重复建档。无法确认起止位置时标记缺口，不用时间戳推算，不跨入下一 Job。
- 扩展 [worker.history](../../app/contracts/conversation.py#L25-L54) 支持独占终点。Controller 传入原生游标，Worker 校验来源、边界和顺序并按字节预算读取，随后分条转换。保留公开投影、脱敏和分页预算。游标由后端解释，例如 [agy 的行内位置](../../app/worker/agents/agy/history.py#L121-L149)和 [Amp 的文件代次](../../app/worker/agents/amp/history.py#L270-L291)。旧调用不传终点时保持原语义。
- 成功、失败和停止回执都保留可用的历史范围。失败结果经网络往返后，终态 ID 必须与 Worker 持久化的 ID 一致。重启后收到停止指令时，从已保存的执行结果恢复范围。
- Amp 检查点损坏时标记历史不可用，不能阻止编码开始或覆盖执行结果。无需兼容旧版 Amp 检查点。Agy 实时登记与终态解析都识别首个非空初始化事件。

### Controller 管理文件、索引和访问权限

- [活动存储](../../app/persistence/console_schema.py#L188-L210)只向 `console_activity` 追加事件。沿用 `flow_id`、`attempt_id`、`key`、`version` 和 `metadata`。开始事件 `job:{job_id}:started` 确定 Job 的排序位置，记录当时已知的来源身份和起点。结束事件 `job:{job_id}:completed` 记录成功、失败或停止的终态及可确认的完整来源区间。新会话的 Session 若到结束时才确定，由结束事件补充。按快照分别查找两个键，不能只取同一键的最新版本。既有业务键和索引的迁移不在本次范围内。
- 拉取、重试和文件修复均不更新或删除活动行，也不追加逐块进度事件。文件层维护目标末端、连续落盘进度和本地字节位置。Worker 原生游标用于续拉和完整性校验，转换后 JSONL 的字节位置用于读取本地文件。转换会改变长度，不能混用两种游标。浏览器只持有不透明的 Flow 活动游标。
- 每个 Attempt 共用一份 JSONL 正文。文件存储层按字节间隔建立可重建的稀疏索引，保留 Job 区间起点和完整行边界。JSONL 内保留重建所需的 Job 归属、原生范围、版本与校验信息。索引缺失或过期时只从已发布的文件范围恢复。数据库无需分块索引表、逐条时间戳或不断增长的 JSONB 数组。
- 先按字节游标定位，按字节预算读取，再按换行符切分完整记录并解码。跨窗口的半行留到下一次读取，反向读取也要补全边缘记录。分页游标指向实际消费的记录边界，预读的内容不能被跳过。同步进度由来源游标决定，即使转换后没有可见消息也能推进。
- 假设 Worker 原始历史只追加。Job 的起止游标界定应读取的区间，最后一个连续落盘的文件块的续读游标表示进度。只有转换支持完整覆盖、已取得最终游标且进度与其相等时，才能确认拉取完成。无需 Worker 额外扫描或计算摘要。Controller 按块校验已保存内容，重取结果须与原摘要一致才能沿用原版本。
- 首次缓存正文时按 Flow ID 和 Attempt ID 定位文件，例如 `history/flow-42/attempt-1.jsonl`。同一 Attempt 内不同 Session 的记录共用该文件，索引分别保存来源和游标。跨 Attempt 复用 Session 时只读取本轮 Job 的区间，不能按 Session ID 合并两轮索引。按请求到达顺序追加已脱敏的记录块，通过索引定位，允许先读后面的 Job。并发读取同一缺口只拉取一次。先持久化文件，首次创建时还要同步新增文件和目录在其父目录中的条目，再发布索引。中断后忽略未发布内容，不能让索引指向未写完的记录。来源替换或代次变化时，旧游标不可用于新来源。
- [Controller 部署](../../deploy/k8s/base/serve.yaml#L47-L66)需配置可写持久卷，所有提供读取的实例必须能访问相同文件并协调写入。每次读取先验证 Flow 访问权限及 Job 归属，包括缓存命中。文件丢失时按需重取，磁盘写入失败时保留已发布区间并报告失败。文件生命周期跟随历史保留策略，归档后仍可读。
- 用按 Job 触发的拉取替代原来按 Flow 轮询的[采集器](../../app/controler/console/sync.py#L102-L121)。Worker 只提交边界，Controller 在完成回执提交后或会话读取时发起拉取。运行中只拉到本次确定的末端，收到最终回执后继续到 Job 终点。中断后从连续持久化的位置续拉。单纯打开详情不额外触发拉取。保留 GitHub 等其他来源同步，不专门迁移旧版 Worker 可用性提示。
- 页面所需的记录和分页边界一旦确定，立即响应。前端断开不取消已完成 Job 的补齐。页外同步失败保留进度，只在请求覆盖缺口时报告。缓存命中与新拉取均按请求范围和当前进度判断是否还有后续记录。

### 前端按会话分页，Controller 负责合并

- [会话列表](../../app/controler/web/useConversation.ts#L332-L382)沿用 `GET /api/flows/{flow_id}/activity` 和 [ActivityPage](../../app/contracts/console.py#L341)。不增加按 Job 读取的公开接口、可见性监听或独立分页状态。每条消息、工具调用和结果各自占一行，继续由原有虚拟列表负责窗口上限、正文回收和滚动位置恢复。
- [活动接口](../../app/controler/http/console.py)由 Controller 按请求方向、快照和游标定位候选区间，优先读取已发布的文件块，只向 Worker 拉取缺失区间。由 [活动存储](../../app/persistence/activity.py) 统一确定排序与分页边界。Job 由控制端排序，Job 内遵循原生游标的读取顺序，同一原生记录拆出的消息按转换顺序排列。Worker 时间仅用于展示。`limit` 只限制合并后返回的记录数，文件定位与读取均使用字节游标，一个 Job 可分多页，一页也可跨多个 Job。内部索引行不参与展示和计数。跳到最新时不扫描所有旧 Job 的正文。
- 混排提案（待确认）：Job 在控制端登记开始时取得稳定位置，整段消息占据这个位置。GitHub 评论等活动按控制端首次登记顺序占位，编辑保留原位。例如 A 开始、登记评论、B 开始，显示 A 的全部消息、评论、B 的全部消息。运行中 A 继续增长时，刷新需识别已显示评论之前的插入，不能仅从页面末尾追加。
- `snapshot` 固定逻辑历史范围。已结束 Job 的记录归属其确定的区间，补齐该范围的文件不会改变 `snapshot`、`since` 或变更通知。运行中尚未取得目标末端时，保留待重试状态，不预留旧版本。建议通过响应中的可重试错误码区分该情形，前端重试原读取位置并允许新快照。已确定末端后，同次拉取的块共享版本，后来的终态回执不扩大旧快照。若响应将返回更新版本，先检查该版本新增的 Job。已发布的同一条记录在同一版本下内容不变。仅凭据相同且正文校验通过时才能修复原位置索引。
- [ActivityPage](../../app/contracts/console.py#L341) 和[前端类型](../../app/controler/web/types.ts#L308)增加可选的 `error` 字段。当前读取范围缺失时返回 HTTP 200、可读的 `items` 和脱敏的读取错误码，如 `worker_unavailable`。成功时 `error` 缺省或为 `null`。其他来源的覆盖限制继续由 `sources` 描述。未请求的更早历史不触发本页错误。鉴权、参数和游标错误仍走原来的 HTTP 错误路径。
- `total` 反映当前已知的活动记录数，不能用于判断是否补齐。`has_more` 和前后游标只负责分页，不承担错误信号。失败页不得推进已确认的分页边界越过缺口。已确定目标末端时，前端以原始方向、游标、范围和响应中的快照重试，Controller 独立维护 Worker 续读游标。成功后才采用新分页边界。
- [会话读取逻辑](../../app/controler/web/useConversation.ts#L332-L382)区分临时显示和已确认的页面。收到部分结果时保留已有可读内容，展示[重试入口](../../app/controler/web/App.tsx#L2079)，暂停自动翻页，不把临时页写入完整页缓存。重试成功时按稳定键合并并清除本次错误。验证跳到最新、回看、刷新、正文回收后重读及重试仍失败的情形，保留正文展开、附件授权和阅读位置。验收时覆盖超过 60 条的单个 Job，确认浏览器没有按 Job 发起请求。
- 文件与数据库共用同一套回复展示逻辑，包括旧格式的总结和澄清问题。可见记录被截断时透传来源警告。缺失或无效的时间标为未知，不能把回退时间当成原始时间。
- 旧版逐条入库的历史继续按旧快照展示。以 Job 切换边界区分旧记录与新索引，不批量回填，不为同一段重复展示。旧 Worker 无法提供可靠边界时保留已存记录并明确标注缺口。上线前验证混合版本、取消、重试、同一 Session 跨 Job、跨 Worker 和越权读取。
- 本次范围为控制台历史。MCP 实时查询与 Fork 的可见性和读取契约不变。实施时同步更新[组件说明](../architecture/components.md)、[Worker 存储说明](../architecture/worker-storage.md#L131)和[会话操作指南](../feature-walkthroughs/conversation.md)。

## 取舍

为每次补拉增加版本会把早已存在的消息计为新活动。整页返回 HTTP 错误会连带隐藏可读内容。仅标记来源状态又无法让浏览器识别哪个请求需要重放。因此读取错误跟随当前页返回，版本继续表示历史本身的变化。

逐条入库会让工具输出量决定活动表规模。每个 Job 单独建文件会把连续会话拆散。按 Flow 共用一个文件时，文件损坏会影响多轮缓存。按 Session 存储时，[多个 Attempt 可能复用同一个 Session](../architecture/conversation-api.md#L57)，无法独立清理某一轮的文件。按 Attempt 存储能把重建范围限制在一轮内，代价是跨轮浏览需要通过 Job 索引定位不同文件，并维护乱序写入时文件和索引的一致性。完成后主动补齐会增加无人查看时的读取量，但能降低后续对原 Worker 在线状态的依赖。文件层的稀疏索引减少了数据库写入，代价是索引丢失时需要扫描已发布的 JSONL 范围重建。
