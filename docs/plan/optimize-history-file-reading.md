# 按 Session 保存历史文件，按 Job 惰性读取

控制台只在用户实际读取某段会话时向原 Worker 拉取缺失内容。Controller 为同一 Session 保存一份文件，多个 Job 共享，每个 Job 在 `console_activity` 中保留元信息和区间索引。新采集的 Worker 消息、工具参数和结果均写文件，数据库不保存这些正文或摘要。GitHub 活动、用户提交的指令、业务事件及任务结果回执保持原有职责。

## 验收示例

同一 Session 连续执行 A、B 两个 Job，各产生一段可识别的公开消息和工具结果。两段均能在一次读取内返回。服务端尚未缓存内容，先打开 Flow 详情，再进入[会话页](../feature-walkthroughs/conversation.md)。以下示例使用现有活动接口和拟新增的 Job 历史接口，假设 Job 101 和 102 分别对应 A 和 B。

```js
const get = async path => (await fetch('/api/flows/42/' + path)).json()
const index = await get('activity?limit=20')
const b = await get('jobs/102/history?limit=20')
const a = await get('jobs/101/history?limit=20')
const again = await get('jobs/102/history?limit=20')
```

- 详情和索引请求不拉取 Worker 正文。当前 Activity 列表按消息和工具记录分页，改后这里返回两个 Job 索引及其他来源的活动。
- 先读 B 只取 B，随后读 A 只取 A。两段落在同一个 Session 文件中，展示顺序由原始区间决定。再次读 B 不访问 Worker。重启 Controller、断开 Worker 后仍能查看已缓存的 A 和 B。
- 若 B 仍在运行，刷新 B 只从已缓存末端继续，半行待写完再展示。结束后以最终边界封口。未缓存区间遇到 Worker 离线应明确显示缺口并允许重试，不能把它当作空历史。
- 检查数据库中两个 Job 的逻辑索引，确认消息和工具正文没有进入正文列或元数据。长工具输出受原有 Worker 公开数据限制，取消[采集器额外的 2,000 字符截断](../../app/controler/console/sync.py#L191-L204)，保留来源截断标记。

## 模块边界与契约

### Worker 确定来源边界，Controller 决定何时拉取

- Worker 在调用 Agent 前后记录当前 Session 的原生起止游标，区间左闭右开。新建会话从起点开始；续用会话从本次调用开始前的完整记录边界开始。随[执行协议](../../app/contracts/protocol/execution.py)中的会话绑定、结果或停止回执传递边界元信息，不主动发送历史正文。运行中仅有起点，读取上限为本次请求可见的完整记录末端。
- Controller 依照已确认的执行归属登记 Job、Attempt、Worker、后端、Session 和代次。一个 Job 如因[回退](../../app/worker/state/record.py#L29-L34)跨会话，仍保留一个逻辑索引，按调用顺序列出各自区间。重放回执不重复建档。无法确认起止位置时标记缺口，不用时间戳推算，不跨入下一 Job。
- 扩展 [worker.history](../../app/contracts/conversation.py#L25-L54) 支持独占终点。Controller 传入原生游标，Worker 校验来源、边界和顺序并限制每页范围。保留公开投影、脱敏和分页预算。游标由后端解释，例如 [agy 的行内位置](../../app/worker/agents/agy/history.py#L121-L149)和 [Amp 的文件代次](../../app/worker/agents/amp/history.py#L270-L291)。旧调用不传终点时保持原语义。

### Controller 管理文件、索引和访问权限

- [活动存储](../../app/persistence/console_schema.py#L188-L210)按 Job 发布索引，记录来源区间、执行状态、服务端文件标识及已缓存区间的位置和续读游标。沿用活动版本规则，活动快照固定 Job 的来源范围，首次拉取后用分页游标固定本次读取的末端。服务端文件位置独立于 Worker 游标，浏览器只接收有权访问的 Job 标识和不透明分页游标。
- 在 Flow 和执行归属范围内，每个 Session 代次使用一份持久化文件。按请求到达顺序追加已脱敏的记录块，通过索引定位，允许先读后面的 Job。并发读取同一缺口只拉取一次。先持久化文件，再发布索引。中断后忽略未发布内容，不能让索引指向未写完的记录。来源替换或代次变化时隔离新旧内容，禁止拼接。
- [Controller 部署](../../deploy/k8s/base/serve.yaml#L47-L66)需配置可写持久卷，所有提供读取的实例必须能访问相同文件并协调写入。每次读取先验证 Flow 访问权限及 Job 归属，包括缓存命中。文件丢失时按需重取，磁盘写入失败时保留已发布区间并报告失败。文件生命周期跟随历史保留策略，归档后仍可读。
- 移除 [Worker 后台采集](../../app/controler/console/sync.py#L102-L121)、[自动入队](../../app/persistence/console_schema.py#L159-L171)和[刷新清空 Worker 游标](../../app/persistence/console.py#L440-L456)的路径，保留其他来源同步。单纯打开详情、重连、定时任务或刷新索引均不预取正文。

### 控制台按可见区间读取

- [会话列表](../../app/controler/web/useConversation.ts#L332-L382)继续通过活动接口获取索引和其他活动。Job 进入可见范围时请求 `GET /api/flows/{flow_id}/jobs/{job_id}/history`，支持分页游标、条数和活动快照，返回公开记录、续读游标、是否还有下一页以及缺口状态。跳到最新时不为此前的 Job 拉取内容。保持工具折叠、正文展开和附件授权。
- 旧版逐条入库的历史继续按旧快照展示。以 Job 切换边界区分旧记录与新索引，不批量回填，不为同一段重复展示。旧 Worker 无法提供可靠边界时保留已存记录并明确标注缺口。上线前验证混合版本、取消、重试、同一 Session 跨 Job、跨 Worker 和越权读取。
- 本次范围为控制台历史。MCP 实时查询与 Fork 的可见性和读取契约不变。实施时同步更新[组件说明](../architecture/components.md)、[Worker 存储说明](../architecture/worker-storage.md#L131)和[会话操作指南](../feature-walkthroughs/conversation.md)。

## 取舍

逐条入库会让工具输出量决定活动表规模。每 Job 单独建文件会把连续会话拆散。每个 Session 只记一个已读末端则无法跳过未访问的旧 Job。采用一份文件加区间索引，代价是需要管理乱序填充和文件、索引之间的一致性。惰性拉取也意味着首次读取依赖原 Worker 和源文件仍然可用。
