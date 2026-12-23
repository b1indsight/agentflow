# 每个 Attempt 一份历史文件，按需顺序补齐

打开[会话页](../feature-walkthroughs/conversation.md)时，用户可以立即读到已保存的内容。控制端从文件末端继续拉取当前页缺少的部分。Worker 离线时，页面保留已读消息并提示缺口。整个流程只维护一份同步进度，即文件中连续有效的末端。

## 五条规则

1. **只追加 Job 边界。** 控制端在确认开始、结束时，分别向 `console_activity` 追加 `job:123:started` 和 `job:123:completed`。开始事件确定 Job 顺序，结束事件给出最终来源范围。正文、每条消息的位置和同步进度都不进表。
2. **每个 Attempt 一份 JSONL。** 同一文件内按开始事件版本排列 Job，Job 内按 Worker 原生游标和转换顺序排列。前一个 Job 尚未到达最终边界时，后一个 Job 等待。不同 Attempt 独立推进。
3. **稀疏索引随时可重建。** 索引只加速按字节定位。删除它，控制端仍能从 JSONL 恢复全部定位信息，不访问 Worker。
4. **从连续有效的末端续拉。** 每个完整块记录对应的原生续读游标。文件中断或损坏时保留有效前缀，从该游标依序重取后续内容。假定 Worker 原始历史只追加。
5. **前端按会话读。** 浏览器只请求 Flow 活动页。控制端按页所需范围拉取，覆盖该页就返回。完成回执触发后台增量补齐，页面关闭后继续到已完成 Job 的最终边界。

## 验收示例

Flow 42 的 Attempt 7 中，先启动 A，登记一条 GitHub 评论，再启动 B。A 和 B 复用同一 Session。Worker 时钟比控制端快两分钟。首次请求时文件为空，故意让 A 在返回第一个字节块后断线。

```js
const read = async params => {
  const query = new URLSearchParams(params)
  return (await fetch('/api/flows/42/activity?' + query)).json()
}
const first = await read({limit: '50'})
const retry = await read({limit: '50', snapshot: first.snapshot})
const next = await read({limit: '50', cursor: retry.next_cursor, snapshot: retry.snapshot})
const latest = await read({backward: 'true', limit: '1'})
```

- A 有 100 条消息，第一个块恰好转换出 20 条。首次响应返回这些消息、可读的外部活动及 `error`，不推进分页边界，也不跳到 B。恢复后从第一个块末端继续。第 50 条已可读时暂停 Worker，确认重试已经返回。两页合计恰好 100 条，随后才是评论和 B。
- 单独用空缓存请求最新一条，确认先补 A、再补 B，返回 B 的最后一条。向前翻页、再正向重读，顺序与消息一致。只打开 Flow 详情不触发会话读取。
- B 正在运行且追到当前末尾时，返回 `has_more=false` 和 `history_pending=true`。只向 Worker 追加一条消息，数据库活动版本保持不变。浏览器下一次检查应看到它。再让 A 运行期间产生一条评论，确认 A 后续消息能补到评论之前。
- 让一次读取跨过中文字符、长工具结果和未完成行。只有完整记录可见，下一次从未消费处继续。一次转换没有可见消息但原生游标前进时，仍记下进度。保留来源截断提示及原有回复、附件、工具分组展示。
- 无人打开页面时完成 B。中途重启控制端，确认后台从已确认位置继续。并发打开两个页面，每个缺口只拉一次。断开 Worker 后，已缓存页仍可读取。
- 删除索引后重读，分页结果不变。再破坏中间一个块，确认只从缺口前的原生游标重取。失效范围内的旧游标提示重新加载，不静默跳过记录。另一个 Attempt 的文件保持不变。
- 在另一轮复用 Session，确认只读该轮区间。用相同整数 ID 和不同来源测试旧卷，列表、版本和正文接口都不能返回旧来源的内容。

用以下查询检查开始、完成、重放回执、补齐及重建索引后的事件。开始后只有一行，完成后固定两行，开始行始终不变。

```sql
SELECT version, key, metadata
FROM console_activity
WHERE flow_id = 42 AND attempt_id = 7
  AND key IN ('job:123:started', 'job:123:completed')
ORDER BY version;
```

## 模块职责与接口

### Worker 提供边界，控制端认定归属

[执行器](../../app/worker/execution/executor.py)在调用前后采集完整记录边界。新会话从头开始，续用会话从调用前的末端开始。边界采集不占普通历史读取名额。运行中通过会话绑定确定已有来源。成功、失败、停止和重启重放共用[执行协议](../../app/contracts/protocol/execution.py)的一套来源校验。无法确认时标明缺口，不猜测范围。协议不兼容的连接在派发前拒绝。

[分配存储](../../app/persistence/assignments.py)核对执行归属。事件沿用 Flow、Attempt、key、version 和 metadata，记录已知的 Worker、后端、Session、代次及原生游标。完成时补充终态与最终范围。相同回执幂等，冲突回执不得覆盖已确认范围。沿用主分支按 Flow、Attempt、key 查询的索引，不另建 Job 索引或迁移旧业务键。

控制端通过 [worker.history](../../app/contracts/conversation.py) 指定原生起点和独占终点。每次请求按字节预算读取，再切分完整记录。单次拉取大小与 Job 的完整范围、浏览器页长各自独立。保留后端游标校验、公开投影、脱敏和传输上限。MCP、Fork 及[实时会话查询](../architecture/conversation-api.md)的读取语义保持不变。

### 文件层拥有唯一进度

控制端在共享持久卷中使用 `flow-42/attempt-7.jsonl`。同一 Attempt 的前台与后台写入共用文件锁。拿锁后重查末端，按需拉取一个字节块，写入来源身份、Job、原生起止游标、转换后的记录和本块校验信息。同步文件与首次创建的目录项后才向读者开放完整块。读取时先核对授权和来源。索引按字节间隔及 Job 起点记录文件位置，不能指向未确认的内容。

只有连续读取到完成事件的原生终点，才算该 Job 已同步。运行中的文件末端只代表当前读到的位置。后台使用完成事件发现工作，重启时用文件末端核对未完成范围。失联时退避，不让单个 Worker 阻塞其他 Attempt。GitHub 采集继续独立工作，移除旧的 Worker 逐条入库路径。

校验用于发现文件损坏。损坏后的后缀不再可见，从最后一个有效块重新转换，不维护待修复块清单，也不要求临时附件链接逐字节复现。两份文件都丢失时从本轮首个 Job 开始。来源无法恢复时明确提示可读范围。

### 前端只维护会话分页

[活动接口](../../app/controler/http/console.py)沿用 `GET /api/flows/{flow_id}/activity`。[活动存储](../../app/persistence/activity.py)按控制端首次登记顺序合并外部活动与 Job，编辑保留原位。没有 Job 时也用相同排序。旧版逐条入库记录仍可查看，内部边界事件不展示、不计数。

- `snapshot` 固定数据库活动和已知 Job 边界。文件增长不分配活动版本。分页游标携带当前读取范围所需的文件边界，固定范围内翻页不扩展到新消息。已失效的旧游标明确返回重新加载提示。刷新从当前有效范围读取，不能仅靠 `since` 判断有无新消息。
- `limit` 限制合并后展示的条数。控制端先按本地字节位置定位，再分条，游标只越过实际消费的记录。反向读取最新页需要先确定对应范围的末端。页外缺口不阻断当前页。
- `history_pending` 表示仍在运行或仍有可补齐范围。`has_more` 只描述分页。`total` 是当前已知条数。[会话页](../../app/controler/web/useConversation.ts)可见时定期检查增长，离开或报错后暂停，永久缺口通过来源状态展示。
- 当前范围读取中断返回 HTTP 200、可读的 `items` 和脱敏的 `error`。前端保留已确认的位置，按原方向和游标重试，成功后替换临时页。鉴权和无效参数沿用原错误处理。正文展开、版本查询及附件继续执行原有权限检查。

实施时同步更新[组件说明](../architecture/components.md)、[存储说明](../architecture/worker-storage.md)和[会话操作指南](../feature-walkthroughs/conversation.md)。

## 取舍

每块另发数据库版本会带来文件与数据库的发布竞态。逐条存位置会使数据库随消息数增长。允许跳过前序缺口会让恢复过程需要跟踪多个范围。选择单个连续前缀后，冷缓存跳到最新页可能多等一段时间。损坏范围重建后，用户可能需要重新定位，控制端无需长期保存每一版文件及附件链接。
