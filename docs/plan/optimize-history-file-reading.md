# 前端按会话分页，Controller 按 Job 惰性拉取并按 Attempt 存文件

控制台只在用户实际读取某段会话时向原 Worker 拉取缺失内容。Controller 按 Flow 组织历史，每个 Attempt 的所有 Job 共用一份文件。Session 用于定位 Worker 上的原始记录。每个 Job 在 `console_activity` 中保留元信息和区间索引。新采集的 Worker 消息、工具参数和结果均写文件，数据库不保存这些正文或摘要。GitHub 活动、用户提交的指令、业务事件及任务结果回执保持原有职责。

## 验收示例

Flow 42 的第一个 Attempt 在同一 Session 中先后执行 A、B 两个 Job。构造一段会话，最新 20 条活动来自 B，上一页同时包含 A、B 和一条 GitHub 活动。初始缓存为空。打开 Flow 详情后进入[会话页](../feature-walkthroughs/conversation.md)，沿用现有的活动接口。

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
- 检查数据库中每个 Job 的逻辑索引，确认消息和工具正文没有进入正文列或元数据。长工具输出受原有 Worker 公开数据限制，取消[采集器额外的 2,000 字符截断](../../app/controler/console/sync.py#L191-L204)，保留来源截断标记。

### 同一版本中断后重试

另取一个已结束的 Job，快照 16 下只有它的 100 条消息。让 Worker 每次返回 20 条，在第二次读取时断线。浏览器请求前 50 条，随后在 Worker 恢复后重试。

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
- Controller 从第 21 条续拉。重试成功后，浏览器按原请求替换临时页，前 20 条不重复。用成功响应的游标读取下一页，最终 100 条各出现一次。补齐过程不产生新活动版本或新增消息通知。
- 再模拟中间一个文件块不可读。仍展示同页可读的消息和 GitHub 活动，提示缺口。重试后按原顺序插回缺失记录，不能从最后一条可见消息继续而跳过中间缺口。

## 模块边界与契约

### Worker 确定来源边界，Controller 决定何时拉取

- Worker 在调用 Agent 前后记录当前 Session 的原生起止游标，区间左闭右开。新建会话从起点开始；续用会话从本次调用开始前的完整记录边界开始。随[执行协议](../../app/contracts/protocol/execution.py)中的会话绑定、结果或停止回执传递边界元信息，不主动发送历史正文。运行中仅有起点，读取上限为本次请求可见的完整记录末端。
- Controller 依照已确认的执行归属登记 Job、Attempt、Worker、后端、Session 和代次。一个 Job 如因[回退](../../app/worker/state/record.py#L29-L34)跨会话，仍保留一个逻辑索引，按调用顺序列出各自区间。重放回执不重复建档。无法确认起止位置时标记缺口，不用时间戳推算，不跨入下一 Job。
- 扩展 [worker.history](../../app/contracts/conversation.py#L25-L54) 支持独占终点。Controller 传入原生游标，Worker 校验来源、边界和顺序并限制每页范围。保留公开投影、脱敏和分页预算。游标由后端解释，例如 [agy 的行内位置](../../app/worker/agents/agy/history.py#L121-L149)和 [Amp 的文件代次](../../app/worker/agents/amp/history.py#L270-L291)。旧调用不传终点时保持原语义。

### Controller 管理文件、索引和访问权限

- [活动存储](../../app/persistence/console_schema.py#L188-L210)按 Job 发布索引，记录来源区间、执行状态、服务端文件标识及已缓存区间的位置和续读游标。沿用活动版本规则，活动快照固定 Job 的来源范围，首次拉取后用分页游标固定本次读取的末端。服务端文件位置独立于 Worker 游标，浏览器只沿用现有活动记录和不透明分页游标，Job 索引留在服务端。
- 假设 Worker 原始历史只追加。Job 的起止游标界定应读取的区间，最后一个连续落盘的文件块的续读游标表示进度。只有转换支持完整覆盖、已取得最终游标且进度与其相等时，才能确认拉取完成。无需 Worker 额外扫描或计算摘要。Controller 按块校验已保存内容，重取结果须与原摘要一致才能沿用原版本。
- 首次缓存正文时按 Flow ID 和 Attempt ID 定位文件，例如 `history/flow-42/attempt-1.jsonl`。同一 Attempt 内不同 Session 的记录共用该文件，索引分别保存来源和游标。跨 Attempt 复用 Session 时只读取本轮 Job 的区间，不能按 Session ID 合并两轮索引。按请求到达顺序追加已脱敏的记录块，通过索引定位，允许先读后面的 Job。并发读取同一缺口只拉取一次。先持久化文件，再发布索引。中断后忽略未发布内容，不能让索引指向未写完的记录。来源替换或代次变化时，旧游标不可用于新来源。
- [Controller 部署](../../deploy/k8s/base/serve.yaml#L47-L66)需配置可写持久卷，所有提供读取的实例必须能访问相同文件并协调写入。每次读取先验证 Flow 访问权限及 Job 归属，包括缓存命中。文件丢失时按需重取，磁盘写入失败时保留已发布区间并报告失败。文件生命周期跟随历史保留策略，归档后仍可读。
- 移除 [Worker 后台采集](../../app/controler/console/sync.py#L102-L121)、[自动入队](../../app/persistence/console_schema.py#L159-L171)和[刷新清空 Worker 游标](../../app/persistence/console.py#L440-L456)的路径，保留其他来源同步。单纯打开详情、重连、定时任务或刷新索引均不预取正文。

### 前端按会话分页，Controller 负责合并

- [会话列表](../../app/controler/web/useConversation.ts#L332-L382)沿用 `GET /api/flows/{flow_id}/activity` 和 [ActivityPage](../../app/contracts/console.py#L341)。不增加按 Job 读取的公开接口、可见性监听或独立分页状态。每条消息、工具调用和结果各自占一行，继续由原有虚拟列表负责窗口上限、正文回收和滚动位置恢复。
- [活动接口](../../app/controler/http/console.py)由 Controller 按请求方向、快照和游标定位候选区间，优先读取已发布的文件块，只向 Worker 拉取缺失区间。按 [活动存储](../../app/persistence/activity.py) 的时间和稳定键顺序与其他活动合并。`limit` 按合并后的记录数计算，一个 Job 可分多页，一页也可跨多个 Job。内部索引行不参与展示和计数。跳到最新时不扫描所有旧 Job 的正文。
- `snapshot` 固定逻辑历史范围。已结束 Job 的记录归属其确定的区间，补齐该范围的文件不会改变 `snapshot`、`since` 或变更通知。运行中新增的记录继续按活动版本发布。已发布的同一条记录在同一版本下内容不变。仅凭据相同且正文校验通过时才能修复原位置索引。
- [ActivityPage](../../app/contracts/console.py#L341) 和[前端类型](../../app/controler/web/types.ts#L308)增加可选的 `error` 字段。当前读取范围缺失时返回 HTTP 200、可读的 `items` 和脱敏的读取错误码，如 `worker_unavailable`。成功时 `error` 缺省或为 `null`。其他来源的覆盖限制继续由 `sources` 描述。未请求的更早历史不触发本页错误。鉴权、参数和游标错误仍走原来的 HTTP 错误路径。
- `total` 反映当前已知的活动记录数，不能用于判断是否补齐。`has_more` 和前后游标只负责分页，不承担错误信号。失败页不得推进已确认的分页边界越过缺口。前端以原始方向、游标、范围和响应中的快照重试，Controller 独立维护 Worker 续读游标。成功后才采用新分页边界。
- [会话读取逻辑](../../app/controler/web/useConversation.ts#L332-L382)区分临时显示和已确认的页面。收到部分结果时保留已有可读内容，展示[重试入口](../../app/controler/web/App.tsx#L2079)，暂停自动翻页，不把临时页写入完整页缓存。重试成功时按稳定键合并并清除本次错误。验证跳到最新、回看、刷新、正文回收后重读及重试仍失败的情形，保留正文展开、附件授权和阅读位置。验收时覆盖超过 60 条的单个 Job，确认浏览器没有按 Job 发起请求。
- 旧版逐条入库的历史继续按旧快照展示。以 Job 切换边界区分旧记录与新索引，不批量回填，不为同一段重复展示。旧 Worker 无法提供可靠边界时保留已存记录并明确标注缺口。上线前验证混合版本、取消、重试、同一 Session 跨 Job、跨 Worker 和越权读取。
- 本次范围为控制台历史。MCP 实时查询与 Fork 的可见性和读取契约不变。实施时同步更新[组件说明](../architecture/components.md)、[Worker 存储说明](../architecture/worker-storage.md#L131)和[会话操作指南](../feature-walkthroughs/conversation.md)。

## 取舍

为每次补拉增加版本会把早已存在的消息计为新活动。整页返回 HTTP 错误会连带隐藏可读内容。仅标记来源状态又无法让浏览器识别哪个请求需要重放。因此读取错误跟随当前页返回，版本继续表示历史本身的变化。

逐条入库会让工具输出量决定活动表规模。每个 Job 单独建文件会把连续会话拆散。按 Flow 共用一个文件时，文件损坏会影响多轮缓存。按 Session 存储时，[多个 Attempt 可能复用同一个 Session](../architecture/conversation-api.md#L57)，无法独立清理某一轮的文件。按 Attempt 存储能把重建范围限制在一轮内，代价是跨轮浏览需要通过 Job 索引定位不同文件，并维护乱序写入时文件和索引的一致性。惰性拉取也意味着首次读取依赖原 Worker 和源文件仍然可用。
