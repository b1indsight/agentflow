# Codex 会话历史长行按字节续读

当一条公开消息、工具参数或工具输出超过单页容量时，调用方能用 `next_cursor` 继续读同一条记录，直到取完脱敏后的内容。Codex 单次历史传输上限为 1 MiB（1,048,576 字节），数据库位置与传输大小分别计算。当前[转换器](../../app/worker/agents/codex/converter.py)在实时录制时会提前截短，恢复时还可能报 `history_limit`，所以写入和读取两端都要调整。

范围包括 Codex 实时录制、可信 rollout 恢复、Worker 和 HTTP 会话分页，以及依赖完整记录的消费者。保留 Amp、Agy、跨 Flow 可见性和摘要策略。不恢复上游已经省略的内容。

## 方案

### 验收示例

在空的 Attempt 1 中依次录制以下三条助手消息，再从可信 rollout 恢复到空库。两个来源分别运行同一个示例。第一条 600 KiB 的纯文本应能整条传输，第二条含中文、表情、引号和换行，单页装不下，第三条用于检查没有跳行。每条消息只存一行。

```python
intro = "a" * (600 * 1024)
body = '界🙂"\n' * 140000 + "最后一字"
messages = [intro, body, "继续"]

def query(cursor=None):
    return HistoryQuery(attempt_id=1, session_id=session, limit=1, cursor=cursor)

def position(page):
    return query(page.next_cursor).position[0]

a, b, c = store.export_jsonl(1)
head = agent.read_history(query())
assert head.items[0].fragment is None and head.items[0].content.text == intro
assert position(head) == len(a)

page = agent.read_history(query(head.next_cursor))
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
    assert position(page) == len(a)
    assert page.has_more
    following = agent.read_history(query(page.next_cursor))
    assert following.next_cursor != page.next_cursor
    page = following

assert len(parts) > 1 and "".join(parts) == body
assert position(page) == len(a) + len(b)
tail = agent.read_history(query(page.next_cursor))
assert [item.content.text for item in tail.items] == ["继续"]
assert position(tail) == len(a) + len(b) + len(c)
assert not tail.has_more
```

- 用真实协议封装验证完整历史回包恰好 1 MiB 时通过，多一个字节时发送方提前换页或分片，接收方拒收超限回包。覆盖短工具 ID 哈希后变长、附件 URL 扩展、转义和共享确认头。同批无关消息不计入该回包。
- 更换只读模式、脱敏规则或公开附件 URL 后，同一条已完成记录的数据库位置保持不变。升级旧库后逐字节对照导出数据，重复写入、事务回滚和历史重建都不得留下错误位置。
- 通过 [HTTP 会话接口](../feature-walkthroughs/conversation.md)重复续读，确认每页独立可解析，按相同 ID 和字段拼接得到相同结果。每页满足 1 MiB 传输上限。普通短消息仍只返回一次，不带片段字段。
- 覆盖工具参数和输出、正好装满一页、最后一条长消息读完后追加、同一游标重试。检查跨切点的凭据完整脱敏、附件可用、只读模式不发布私有引用。多字节字符内部、越界、错误来源或过期的游标返回 `cursor_invalid`。
- 控制台只归档一条完整消息。中途重试不会重复或覆盖前半段。工具调用和结果分别只参与一次配对，分叉历史不会多出轮次。

### 模块接口与行为

沿用[会话架构](../architecture/conversation-api.md)的 Worker、控制端与客户端分层。实施时同步更新架构页、读取流程和接口示例。

**完整保存公开内容。** 转换器在完整字段上执行过滤、脱敏和工具身份检查。实时与恢复共用同一规则，取消写入前按页面截短和恢复时按 256 KiB 拒绝公开字段的逻辑。保留恢复原始行的 8 MiB 安全上限及私有字段过滤。单条公开内容的 UTF-8 总量限制为 8 MiB。实时事件超限时保留明确标记的占位记录并继续录制后续消息。恢复超限时返回 `history_limit` 并保留原库。附件登记按完整记录处理，按 UTF-8 字节控制替换增量，写入前再次校验。已截短的库存记录保留 `truncated`，有完整可信源时可显式重新导入。

**数据库位置指向第一条尚未完整消费的记录。** [HistoryStore](../../app/worker/agents/history_store.py) 按同一 Flow、Attempt 的 seq 顺序，把 SQLite 的 item 原文按 UTF-8 编码，每条加一个 LF，形成与 `export_jsonl()` 一致的逻辑字节流。[HistoryQuery](../../app/contracts/conversation.py) 的数值偏移等于已完成记录的累计字节数。初始为零，末尾为完整导出的总字节数。仅接受零或已存行尾，不能用 SQLite 文件页位置、行数、字符数或回包长度代替。保留离线导出接口的行号参数。

[Worker 数据库](../../app/worker/state/database.py)保存并索引累计行尾，升级时按原始存储值回填，不重新序列化。实时追加、去重和恢复在写入事务内维护位置。保留原 seq、来源唯一性检查和附件关联。

**行内进度独立保存。** 同一行尚未读完时，数据库位置停在行首，游标的版本化来源标识携带 Attempt、当前行身份、字段、该字段下一个未读 UTF-8 字节位置和完整脱敏内容摘要。每片都推进不透明游标。最后一片才把数据库位置移到下一行，预读不推进。内容变化、字段或边界不匹配及旧行号游标均返回 `cursor_invalid`。跨轮续读遇到断线时保留未完成记录的重试位置。

**传输按最终编码计费。** Codex Worker 和[控制端](../../app/controler/workers/conversation.py)共享 1 MiB 历史回包上限，替换当前 256 KiB 条目预算和 512 KiB 接收限制。计入协议头、确认字段、页信息、游标、JSON 转义和最终公开字段，包含只读调用 ID 哈希和附件链接增长。发送端为封装预留空间，接收端按实际序列化大小复核。HTTP 会话响应也计入控制端补充的归属信息。保留原有条数上限和其他后端的预算。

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

**消费者按逻辑记录处理。** [控制端](../../app/controler/workers/history.py)提供有界的完整记录读取，校验来源、记录身份、字段顺序和片段连续性。HTTP 直接透传分片和不透明游标，`limit` 仍约束当页返回条数。[控制台同步](../../app/controler/console/sync.py)在收齐后才提交观察记录和续读位置，中断从该条开头重试。按单次请求控制超时，避免多次成功请求累计耗时导致整条重读。Worker 与控制端按相同的发布后正文预算限制链接扩展，达到上限时保留原标记，避免已传出的片段无法组装。分叉和跨 Flow 查询在组装后执行现有可见性、摘要、计数和工具配对规则。保留跨 Flow 的调用次数和摘要大小保护，无法完成时报告限制，不能把半条当作完整记录。

### 取舍

- 仅累计整行 JSONL 字节并索引行尾，仍会跳过未展示的后半段。单独使用字段偏移也无法定位存储行。采用累计行尾和独立的行内进度，代价是一次数据库回填和额外索引。
- 单纯提高页面上限会增加每次传输开销，遇到更长的记录仍会丢尾。按字段分片保留 1 MiB 传输上限，代价是长消息需要多次请求，消费者需识别同一条记录的连续片段。
- 直接切原始 JSONL 字节可能拆开字符或 JSON 转义，也会让调用方接触尚未完成过滤的内容。先处理完整公开字段，再返回独立有效的 JSON。
