# Codex 会话历史按字节续读

让 Codex 会话历史的游标表示同一 Attempt 已消费的 JSONL 字节数。长行即使只显示预览，下一页也从完整记录之后开始。保留现有页面大小、条数限制和截断提示。本次不拆分单条消息，也不改变 rollout 导入限制、Amp 或 Agy。

## 方案

### 验收示例

在同一 Worker 上，令 `agent` 使用 `store`。Attempt 1 的会话 `session` 依次存有两条消息，正文分别为 `"界" * 60000` 和 `"继续"`。通过现有接口执行以下示例，预期第一条的游标从当前的 1 变为第一行含换行符的 UTF-8 字节数。

```python
first, second = store.export_jsonl(1)

def query(cursor=None):
    return HistoryQuery(attempt_id=1, session_id=session, limit=1, cursor=cursor)

page = agent.read_history(query())
assert page.has_more and len(page.items) == 1
assert query(page.next_cursor).position[0] == len(first)
tail = agent.read_history(query(page.next_cursor))
assert [item.content.text for item in tail.items] == ["继续"]
assert not tail.has_more
assert query(tail.next_cursor).position[0] == len(first) + len(second)
```

- 用两条各自能放进空页、合计超过页面预算的消息再试，放宽条数限制。第一页停在第二条之前，下一页只返回第二条。若单条触发预览截断，仍按原始存储行的全部字节推进。
- 在末尾追加第三条，用原末尾游标只读到新增记录。只读模式和普通模式的游标位置、条目 ID 一致，私有附件仍只在允许时读取。
- 行内偏移（包括多字节字符内部）、越过末尾、跨会话、跨 Attempt 和旧行数游标均返回 `cursor_invalid`。按[会话读取流程](../feature-walkthroughs/conversation.md)从首页重读。

### 模块接口与行为

沿用[会话架构](../architecture/conversation-api.md)的分工。控制端继续透传 Worker 游标，HTTP 外层游标和 limit 的条数语义保持不变。实施时同步更新架构页和会话读取流程。

- [Worker 数据库](../../app/worker/state/database.py)为历史记录保存并索引每条记录的累计结束字节位置。升级时按 Flow、Attempt 分组并按 seq 顺序回填，保留原文、序号、去重键和附件关联。用已有数据库验证升级前后导出逐字节一致。
- [HistoryStore](../../app/worker/agents/history_store.py)负责定位和验证记录边界。实时追加与恢复重建在写入事务内维护位置，每条计入持久化 item 的 UTF-8 字节和一个 LF，排除附件表。重复写入不推进。保留现有导出接口的行偏移语义，分页改用专门的字节入口，复用导出时的行编码及附件读取规则。

```python
class HistoryRow:
    seq: int
    end_offset: int
    line: bytes
    attachments: list[Attachment]

class HistoryStore:
    def read_page_rows(self, attempt_id: int, *, byte_offset: int,
                       limit: int, with_attachments: bool) -> Iterator[HistoryRow]: ...
```

- [CodexAgent.read_history](../../app/worker/agents/codex/__init__.py) 保留 [HistoryQuery](../../app/contracts/conversation.py) 的位置结构，来源标识改为 `attempt:<id>:bytes-v1`，防止旧行号恰好命中字节边界。零和已存行尾均可续读。保留来源冲突检查。条目 ID 仍用 `session:recorded:seq`，仅在页面接纳条目后提交其结束位置。预读不推进。空历史、末尾轮询和单条无法装页的错误语义保持不变。

### 取舍

- 继续用 SQL 行号分页无法表达长短不同的记录消耗的字节数。按展示文本计数又会随脱敏和截断变化，无法对应稳定的导出位置。
- 每页从头累加长度可以省去迁移，但深分页会反复扫描先前的长行。选择索引行尾，承担一次回填和额外存储成本。
