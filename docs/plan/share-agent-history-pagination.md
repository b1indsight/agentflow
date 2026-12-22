# 三个编码代理共享会话历史分页

**目标**

让 Codex、Amp 和 Agy 对「下一条能否放进本页」和「下次从哪里继续」使用同一套规则。已有游标必须能跨版本续读，同一份日志的可见条目、顺序、错误、状态和分页位置保持一致。原生日志解码、脱敏、媒体处理、Amp 缓存生成与修复、Controller 跨轮分页均保持原样。

## 方案

### 验收示例

在 [Agy 历史用例](../../tests/test_agy_history.py) 的空 compact transcript 中写入一行。一次完成操作同时产生工具调用和答复，可以区分「已读完整行」和「已返回该行全部条目」。

```python
row = {"type": "PLANNER_RESPONSE", "tool_calls": [
    {"name": "finish", "args": {"summary": json.dumps("Done")}}
]}
transcript.write_text(json.dumps(row) + "\n")
first = read_agy_history(HistoryQuery(session_id=SESSION, limit=1))
second = read_agy_history(HistoryQuery(session_id=SESSION, cursor=first.next_cursor, limit=1))
```

重构前后，第一页只返回 `finish` 调用，`has_more=True`，游标指向行首且 `part=1`。第二页只返回助手正文 `Done`，游标移至换行后，`part=0`，`has_more=False`。此时追加一条缺末尾换行的用户消息，沿第二页游标轮询应得到空页、原位置和 `has_more=False`。补齐换行后用该空页游标应恰好读到一次新消息。

### 跨模块接口与行为

沿用[会话读取流程](../feature-walkthroughs/conversation.md)和[会话架构](../architecture/conversation-api.md)。Worker 将单会话 `HistoryQuery` 交给对应后端。后端验证源身份，提供条目和计费字节数，决定最终位置与后续记录是否存在。共享模块用 `HistoryQuery.cursor_at` 封装位置，返回原有 `HistoryPage`。实施时在架构页补充这一分工，在流程页链接续读用例。

三个后端仅向下依赖 `app/worker/agents/history_file.py`，共享层不导入后端，也不回调解码器。拟议接口如下。

```python
def check_boundary(offset: int, preceding: bytes) -> None: ...

class HistoryPageBuilder:
    def __init__(self, query: HistoryQuery) -> None: ...
    @property
    def at_limit(self) -> bool: ...
    def fits(self, size: int) -> bool: ...
    def append(self, item: HistoryItem, size: int) -> None: ...
    def finish(self, offset: int, identity: str, *, has_more: bool) -> HistoryPage: ...

class LiveScan:
    def __init__(self, offset: int) -> None: ...
    offset: int
    scanned: int
    def exhausted(self, max_scan: int) -> bool: ...
    def read_complete(self, file: BinaryIO, bound: int) -> bytes | None: ...
    def advance(self, raw: bytes) -> None: ...
    def preview(self, file: BinaryIO, bound: int) -> bytes: ...
```

- **边界**。偏移为正时，紧邻偏移之前的字节必须是换行，缺失或不符均报 `cursor_invalid`。Codex 和 Amp 定位到前一字节并读取，Agy 复用锚点已读的前缀。零偏移无需回退。文件身份、大小和首条可读位置仍由各后端验证。
- **页容量**。构建器持有条目和已用字节，统一检查 `query.limit` 和 `MAX_PAGE`，恰好装满允许。追加时才计费。放不下时，后端用首个未返回条目的位置结束本页。Codex、Agy 用 `fit_history_item` 的返回值，继续跳过无可见条目的行，不能仅因条数已满就推断还有下一页。Amp 在读行前检查条数，读行后先检查字节容量再解析，避免提前验证下一页。
- **实时扫描**。仅 Codex 和 Agy 共用。扫描器按本次上限多读一个字节，先报告超长，再判断换行。超长以独立的内部异常交回后端，EOF 或半行返回 `None`。完整行计入扫描量，只有整行处理完才推进逻辑偏移。达到 `MAX_SCAN` 时停止并限长预读一次，预读不推进游标。两者共享预算耗尽判断和预读，预读返回至多上限加一字节的原文，由后端判断是否还有数据。保留读取器各自的限额来源以支持现有边界用例。

| 后端 | 保留的读取与恢复规则 |
| --- | --- |
| Codex | 首次从元数据行后开始，续读校验文件和元数据身份。行预算为 `max(MAX_LINE, MAX_SCAN) - scanned`。首行超预算报 `history_limit`，已有扫描量则保留行首并返回 `has_more=True`。超过 `MAX_LINE` 的预算内记录仍走 `_large_record`，公开 text、name、arguments 的 UTF-8 总字节超限报 `history_limit`。可解析但结构陌生的记录仍降级为 `masked_message`，保持原有 JSON 解析错误边界。预算耗尽后按完整预算预读，完整或超长均表示还有数据。 |
| Amp | 校验 `state.generation` 和偏移上界，仅在偏移小于 `state.size` 时读缓存。按含换行的原始行长计费，缺换行或超过 `MAX_PAGE` 报 `history_unreadable`。由剩余快照长度决定 `has_more`，以原代次生成游标，由 Amp 在返回页上按检查点设置 `unsupported` 状态。 |
| Agy | 开始读行前判断扫描量，每行仍可读至 `MAX_LINE`，超长报 `history_limit`。最后一行允许跨过扫描预算，预读 `MAX_LINE + 1` 字节仅以末尾换行判断是否还有数据。保留 `_anchor(file, offset, part)` 的文件、前缀和行内容绑定。行内停页记录已消费条数，负数、锚点不符、`part > count` 或 EOF/半行带非零 part 均报 `cursor_invalid`，相等时正常跨行。 |

移除三处重复的页容量计数、换行判断和游标封装，以及两处实时扫描的重复状态维护。保留源格式特有的循环和错误映射，无需迁移游标或重写缓存。

### 回归验证

以[Codex](../../tests/test_conversation_history.py)、[Amp](../../tests/test_amp_driver.py) 和 Agy 的现有读取入口对照重构前后结果。重点覆盖恰好满页与下一条超限、空投影消耗预算、半行补写、扫描耗尽后预读超长行、Amp 快照外追加与代次失效、Agy 行内续读与非法序号。用[依赖边界测试](../../tests/test_boundaries.py)确认后端隔离。

### 取舍

保留三份独立循环中的全部计数逻辑，会让一次页容量调整继续需要同步修改三处。统一成一个接收解码回调和多种模式的读取器，又会把 Amp 的缓存损坏、Codex 的剩余预算和 Agy 的行内位置混在一起。选择共享容量与实时扫描状态，代价是各后端仍需明确决定何时停止、如何解释预读以及如何生成身份。
