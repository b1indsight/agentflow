# Codex 会话历史长行按字节续读

当一条公开消息、工具参数或工具输出超过单页容量时，调用方能用 `next_cursor` 继续读同一条记录，直到取完脱敏后的内容。单页大小仍受限。当前[转换器](../../app/worker/agents/codex/converter.py)在实时录制时会提前截短，恢复时还可能报 `history_limit`，所以写入和读取两端都要调整。

范围包括 Codex 实时录制、可信 rollout 恢复、Worker 和 HTTP 会话分页，以及依赖完整记录的消费者。保留 Amp、Agy、跨 Flow 可见性和摘要策略。不恢复上游已经省略的内容。

## 方案

### 验收示例

在空的 Attempt 1 中依次录制下列助手正文和一条“继续”消息。用同样内容从可信 rollout 恢复到空库，两种来源都要通过同一个示例。第一条正文的 UTF-8 大小超过 256 KiB，包含需要 JSON 转义的字符和唯一尾标。

```python
body = '界🙂"\n' * 60000 + "最后一字"

def read(cursor=None):
    return agent.read_history(HistoryQuery(
        attempt_id=1, session_id=session, limit=1, cursor=cursor,
    ))

page = read()
first = page.items[0]
parts = []
while True:
    item, = page.items
    assert item.id == first.id and not item.truncated
    assert item.fragment.offset == len("".join(parts).encode("utf-8"))
    assert item.content.text
    parts.append(item.content.text)
    if item.fragment.final:
        break
    assert page.has_more
    page = read(page.next_cursor)

assert len(parts) > 1 and "".join(parts) == body
tail = read(page.next_cursor)
assert [item.content.text for item in tail.items] == ["继续"]
assert not tail.has_more
```

- 通过 [HTTP 会话接口](../feature-walkthroughs/conversation.md)重复续读，确认每页独立可解析，按相同 ID 和字段拼接得到相同结果。每页满足现有序列化预算。普通短消息仍只返回一次，不带片段字段。
- 覆盖工具参数和输出、正好装满一页、最后一条长消息读完后追加、同一游标重试。检查跨切点的凭据完整脱敏、附件可用、只读模式不发布私有引用。多字节字符内部、越界、错误来源或过期的游标返回 `cursor_invalid`。
- 控制台只归档一条完整消息。中途重试不会重复或覆盖前半段。工具调用和结果分别只参与一次配对，分叉历史不会多出轮次。

### 模块接口与行为

沿用[会话架构](../architecture/conversation-api.md)的 Worker、控制端与客户端分层。实施时同步更新架构页、读取流程和接口示例。

**完整保存公开内容。** 转换器在完整字段上执行过滤、脱敏和工具身份检查。实时与恢复共用同一规则，取消写入前按页面截短和恢复时按 256 KiB 拒绝公开字段的逻辑。保留恢复原始行的 8 MiB 安全上限及私有字段过滤。建议将单条公开内容的 UTF-8 总量也限制在 8 MiB，超限明确报 `history_limit`。附件登记按完整记录处理，不能因记录超过一页就丢弃引用。已截短的库存记录保留 `truncated`，有完整可信源时可显式重新导入。

**按记录定位，按字段字节续读。** [HistoryStore](../../app/worker/agents/history_store.py) 用已有 Attempt 和 seq 索引读取目标记录及其后继，保持来源唯一性检查、导出接口和数据库格式。Codex 使用 [HistoryQuery](../../app/contracts/conversation.py) 现有位置结构。来源标识带版本、Attempt、记录位置和字段，数值偏移表示该公开字段已消费的 UTF-8 字节数，从零开始。行内游标还绑定完整脱敏内容，内容变化时拒绝续读。末尾保存最后完成的记录位置，以便追加后接续。旧行数游标返回 `cursor_invalid`，客户端从首页重读。

**返回可拼接的片段。** [CodexAgent](../../app/worker/agents/codex/__init__.py) 负责按完整 JSON 响应预算分页，计入转义、片段元数据和附件替换。普通条目能独占空页时保持完整。放不下的长记录从新页开始，每页只返回该记录的一个非空片段，切在 UTF-8 字符边界并保留完整附件标记。下一游标指向首个未读字节，最后一片之后才进入下一条。若有后续片段，`has_more` 必须为真。不能容纳最小片段时明确返回 `history_limit`，防止空转。

```python
class HistoryFragment:
    field: Literal["text", "arguments"]
    offset: int
    end_offset: int
    final: bool

class HistoryItem:
    fragment: HistoryFragment | None = None
```

片段沿用同一个 `session:recorded:seq`、角色和工具身份。按 text、arguments 的顺序传输非空内容，每片只携带对应字段的本段值，换字段后偏移归零。半开区间 `[offset, end_offset)` 按发布附件链接前的脱敏字段计算，控制端以相邻区间验证连续性，客户端原样回传游标，按顺序拼接显示内容。只有整条记录结束时 `final` 才为真。`truncated` 仍表示源内容确实不完整。片段字段仅在分片时序列化，HTTP 和 Worker 消费者须先支持新结构再启用发送。

**消费者按逻辑记录处理。** [控制端](../../app/controler/workers/history.py)提供有界的完整记录读取，校验来源、记录身份、字段顺序和片段连续性。HTTP 直接透传分片和不透明游标，`limit` 仍约束当页返回条数。[控制台同步](../../app/controler/console/sync.py)在收齐后才提交观察记录和续读位置，中断从该条开头重试。分叉和跨 Flow 查询在组装后执行现有可见性、摘要、计数和工具配对规则。保留原有调用次数和响应大小保护，无法完成时报告限制，不能把半条当作完整记录。

### 取舍

- 仅累计整行 JSONL 字节并索引行尾，仍会跳过未展示的后半段。已有 seq 可定位记录，行内偏移即可续读，无需迁移数据库或回填累计行长。
- 单纯提高页面上限会增加每次传输开销，遇到更长的记录仍会丢尾。按字段分片保留页面预算，代价是长消息需要多次请求，消费者需识别同一条记录的连续片段。
- 直接切原始 JSONL 字节可能拆开字符或 JSON 转义，也会让调用方接触尚未完成过滤的内容。先处理完整公开字段，再返回独立有效的 JSON。
