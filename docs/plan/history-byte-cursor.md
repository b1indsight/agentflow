# Codex 会话历史长行按字节续读

当一条公开消息、工具参数或工具输出超过单页容量时，调用方能用 `next_cursor` 继续读同一条记录，直到取完脱敏后的内容。Codex 单次历史传输上限为 1 MiB（1,048,576 字节），整个 Attempt 共用一个 JSONL 字节坐标。所有会改变正文长度的处理在写入 SQLite 前完成。SQLite 的 `seq` 保存行首位置，游标指向下一个未读字节。当前[转换器](../../app/worker/agents/codex/converter.py)在实时录制时会提前截短，恢复时还可能报 `history_limit`，所以写入和读取两端都要调整。

范围包括 Codex 实时录制、可信 rollout 恢复、Worker 和 HTTP 会话分页，以及依赖完整记录的消费者。保留 Amp、Agy、跨 Flow 可见性和摘要策略。不恢复上游已经省略的内容。

## 方案

### 验收示例

在空的 Attempt 1 中依次录制以下三条助手消息，再从可信 rollout 恢复到空库。两个来源分别运行同一个示例。第一条 600 KiB 的纯文本应能整条传输，第二条含中文、表情、引号和换行，单页装不下，第三条用于检查没有跳行。每条消息只存一行。

```python
import json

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
# Use the stored text after all substitutions.
def encoded_text(value):
    return json.dumps(value, ensure_ascii=False)[1:-1].encode("utf-8")

text_start = len(a) + b.index(encoded_text(body))
while True:
    item, = page.items
    assert item.id == first.id and not item.truncated
    assert item.fragment.offset == len("".join(parts).encode("utf-8"))
    assert item.content.text
    parts.append(item.content.text)
    if item.fragment.final:
        break
    assert position(page) == text_start + len(encoded_text("".join(parts)))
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

- 检查同一 Attempt 的三条 SQLite 记录，`seq` 依次为 `0`、`len(a)`、`len(a) + len(b)`。第二行内部的游标应定位到第二行，第三行开头应直接定位到第三行。末尾游标在追加一行后恰好等于新行的 `seq`。其他 Attempt 从零独立计数。
- 用真实协议封装验证完整历史回包恰好 1 MiB 时通过，多一个字节时发送方提前换页或分片，接收方拒收超限回包。计入预先生成的只读工具 ID、正文中的完整附件链接、转义和共享确认头。同批无关消息不计入该回包。
- 再用跨页凭据、短工具 ID、文件 URL 和附件重复示例。以写入后的字段代替示例中的 body，核对 SQLite 原文、导出字节、分片拼接结果及下一行起点。附件发布成功时只允许链接中的 32 字节 ID 不同。覆盖中文文件名、同一文件的不同别名、跨页链接、刷新公开 ID、发布失败和只读查询。逐一核对替换前后正文的 UTF-8 字节数、JSON 转义后字节数及同一切点的游标完全一致，响应中没有本地 ID。只读响应不含工具载荷、原始调用 ID 或附件地址。新增凭据命中旧行时，整行不可用，响应不泄露内容且能继续读下一条。
- 升级旧库时对照预处理后的导出数据，未发生变化的行原样保留，核对附件仍指向原记录，控制台重读不重复归档。重复写入、事务回滚和历史重建都不得留下错误位置。
- 通过 [HTTP 会话接口](../feature-walkthroughs/conversation.md)重复续读，确认每页独立可解析，按相同 ID 和字段拼接得到相同结果。每页满足 1 MiB 传输上限。普通短消息仍只返回一次，不带片段字段。
- 覆盖工具参数和输出、正好装满一页、最后一条长消息读完后追加、同一游标重试。检查跨切点的凭据完整脱敏、附件可用、只读模式不发布私有引用。多字节字符或 JSON 转义内部、越界、错误来源或过期的游标返回 `cursor_invalid`。
- 控制台只归档一条完整消息。中途重试不会重复或覆盖前半段。工具调用和结果分别只参与一次配对，分叉历史不会多出轮次。

### 模块接口与行为

沿用[会话架构](../architecture/conversation-api.md)的 Worker、控制端与客户端分层。实施时同步更新架构页、读取流程和接口示例。

**先定稿，再入库。** 实时录制、可信恢复与旧库迁移共用一个写入入口。在完整字段上过滤私有数据、脱敏、检查工具身份并处理文件引用。将只读工具配对所需的匿名 ID 在写入前算好，随该行保存。最后校验大小，序列化一次，用同一份 UTF-8 字节写入、计算下一行起点和导出。读端只选择有权查看的字段，按已存值分片，仅允许等长替换附件 ID 或遮蔽整个链接，不重算匿名 ID。只读查询省略工具载荷和私有字段，越过省略内容时按库存字节推进。

**入库时写好附件链接，读取时只换 ID。** [附件登记](../../app/worker/agents/history_links.py)先取得 [Worker 本地 ID](../../app/worker/transfer.py)，把文件名按 UTF-8 做百分号编码，将完整的 `/api/files/<本地 ID>#name=<编码后的文件名>` 写入正文。沿用附件表保存该行链接与本地句柄的关联。新建句柄为 32 位小写十六进制。旧句柄格式不符或与原文链接冲突时，用同样格式的本地别名关联原句柄。未登记的文件引用和原文中的直接文件地址在写入前安全遮蔽。

普通读取只发布当前记录附件表中精确匹配的链接，按当前权限取得公开 ID。校验公开 ID 也是 32 位小写十六进制后，原位替换这 32 个 ASCII 字节。链接前缀和文件名保持原样，无需新增响应字段或客户端解析规则。只读、发布失败、返回格式异常或缺少关联时，整个链接用相同字节数的 ASCII 星号遮蔽，不发送本地句柄或可访问地址。整条链接作为一个分片单位，禁止从链接内部续读。

例如，SQLite 正文中的 `/api/files/0123456789abcdef0123456789abcdef#name=a.png` 读取后变为 `/api/files/fedcba9876543210fedcba9876543210#name=a.png`。两者都是 54 字节，刷新公开 ID 不影响下一字节的位置。

**凭据变更。** 读取时仍用当前规则检查完整记录和附件信息。若旧行包含新增敏感值，禁止发送任何字段，单独报告该记录不可用并将游标推进到下一行。中途发生时消费者丢弃该条未完成片段。读取不回写、不重新脱敏或移动后续行。可信重建时重新执行写入流程并使旧游标失效。

**完整保存公开内容。** 实时与恢复共用同一规则，取消写入前按页面截短和恢复时按 256 KiB 拒绝公开字段的逻辑。保留恢复原始行的 8 MiB 安全上限及私有字段过滤。单条公开内容的 UTF-8 总量限制为 8 MiB。实时事件超限时保留明确标记的占位记录并继续录制后续消息。恢复超限时返回 `history_limit` 并保留原库。附件登记按完整记录处理，按 UTF-8 字节控制替换增量，写入前再次校验。已截短的库存记录保留 `truncated`，有完整可信源时可显式重新导入。

**用 `seq` 索引 JSONL 行首。** [HistoryStore](../../app/worker/agents/history_store.py) 将同一 Flow、Attempt 的历史视为与 `export_jsonl()` 完全一致的字节流。首条 `seq = 0`，下一条 `seq = 当前 seq + len(item 原文的 UTF-8 字节) + 1`，最后的 1 是 LF。以最终写入 所有会改变正文长度的处理在写入 SQLite 前完成。SQLite 的 JSON 原文为准，包含元数据和转义。追加从末行结束位置开始，跳过重复记录不占字节。恢复重建从零开始。保留来源唯一性检查和离线导出接口的行号参数。

**只用一个读取位置。** [HistoryQuery](../../app/contracts/conversation.py) 的数值位置是下一个未读 JSONL 字节的绝对偏移。沿用 [Worker 数据库](../../app/worker/state/database.py) 的 `(attempt_id, seq)` 索引，在指定来源中查找 `seq <= cursor` 的最大值，`cursor - seq` 即行内字节位置。游标正好落在下一行首时读下一行，等于末行结束位置时保留游标等待追加。空历史允许起点零，越过末尾报 `cursor_invalid`。不增加持久化列、索引或片段表，也不累计扫描前面各行的正文。

**长行内也推进绝对偏移。** 每个非末片停在原始 JSON 字符串中下一段的起点。按源字节计入字段前缀和转义，例如正文换行在 JSON 中占两个字节。直接在已存 JSON 字符串的完整字符或转义序列之间切分，附件链接整体消费。无需维护脱敏前后的位置映射。切换字段时越过中间结构，最后一片消费余下结构和 LF。预读不推进。游标身份绑定版本、Attempt 和来源，行内续读校验记录和访问模式是否变化，不另存字段偏移。旧行号游标和无效边界返回 `cursor_invalid`。读取未完成的旧轮次时若断线，保留重试位置。

**旧库一次性转换。** 按原 Flow、Attempt 和旧序号顺序，在写入前补齐匿名 ID、脱敏处理，并按原行附件关联把旧的 `attachment:N` 标记完整匹配后转成带本地 ID 的链接，已符合要求的行复用原文。按最终入库字节计算行首。升级事务同时转换 `history_items.seq` 和 `history_attachments.seq`，避免新旧键冲突，失败时保留旧库。去重键、附件顺序、公开记录 ID 和控制台归档键保持稳定。公开 ID 中原有的记录序号与数据库偏移分开，不能直接把新的 `seq` 当作旧的记录序号。

**传输按最终编码计费。** Codex Worker 和[控制端](../../app/controler/workers/conversation.py)共享 1 MiB 历史回包上限，替换当前 256 KiB 条目预算和 512 KiB 接收限制。计入协议头、确认字段、页信息、游标、JSON 转义和最终公开字段，包含已存的只读调用 ID 和正文中的完整附件链接。发送端为封装预留空间，接收端按实际序列化大小复核。HTTP 会话响应也计入控制端补充的归属信息。保留原有条数上限和其他后端的预算。

**返回可拼接的片段。** [CodexAgent](../../app/worker/agents/codex/__init__.py) 负责按完整 JSON 响应预算分页，计入转义、片段元数据和正文中的完整附件链接。普通条目能独占空页时保持完整。放不下的长记录从新页开始，每页只返回该记录的一个非空片段，切在 UTF-8 字符边界并保留完整附件链接。下一游标指向首个未读字节，最后一片之后才进入下一条。若有后续片段，`has_more` 必须为真。不能容纳最小片段时明确返回 `history_limit`，防止空转。

```python
class HistoryFragment:
    field: Literal["text", "arguments"]
    offset: int
    end_offset: int
    final: bool

class HistoryItem:
    fragment: HistoryFragment | None = None
```

片段沿用同一个 `session:recorded:<原记录序号>`、角色和工具身份。按 text、arguments 的顺序传输非空内容，每片只携带对应字段的本段值，换字段后偏移归零。半开区间 `[offset, end_offset)` 按已存字段解码后的 UTF-8 字节计算，控制端以相邻区间验证连续性，这些字段只用于拼接校验，不参与数据库寻址。客户端原样回传游标，按顺序拼接显示内容。只有整条记录结束时 `final` 才为真。`truncated` 仍表示源内容确实不完整。片段字段仅在分片时序列化，HTTP 和 Worker 消费者须先支持新结构再启用发送。

**消费者按逻辑记录处理。** [控制端](../../app/controler/workers/history.py)提供有界的完整记录读取，校验来源、记录身份、字段顺序和片段连续性。HTTP 直接透传分片和不透明游标，`limit` 仍约束当页返回条数。[控制台同步](../../app/controler/console/sync.py)在收齐后才提交观察记录和续读位置，中断从该条开头重试。按单次请求控制超时，避免多次成功请求累计耗时导致整条重读。控制端原样拼接已替换 ID 的正文。分叉和跨 Flow 查询在组装后执行现有可见性、摘要、计数和工具配对规则。保留跨 Flow 的调用次数和摘要大小保护，无法完成时报告限制，不能把半条当作完整记录。

### 取舍

- 额外存一份累计行尾会重复维护位置。复用行首 `seq` 可以直接定位整行和行内片段，代价是旧库需要一次键值转换。按传输后的字段长度推进会因 JSON 转义或省略的字段而偏离源位置。
- 单纯提高页面上限会增加每次传输开销，遇到更长的记录仍会丢尾。按字段分片保留 1 MiB 传输上限，代价是长消息需要多次请求，消费者需识别同一条记录的连续片段。
- 直接切原始 JSONL 字节可能拆开字符或 JSON 转义，也可能暴露只读查询无权查看的字段。先处理完整公开字段，再返回独立有效的 JSON。
