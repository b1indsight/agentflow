# Worker 按 Attempt 存储 Codex 标准历史

## 目标

Worker 按 Flow 和 Attempt 保存 Codex 完成事件，按 Attempt 导出 JSONL。控制台和只读会话查询按 Attempt 从 SQLite 读取。原生文件仅用于显式恢复历史。存储结构和恢复约束见[存储说明](../architecture/worker-storage.md#codex-的标准历史)。

## 方案

### 验收示例

[App Server](../../app/worker/agents/codex/app_server.py#L150) 发出完成通知时，暂停控制端的附件登记服务，保持执行连接可用。以下示例展示拟议行为。假设 `binding` 是 Flow 42 的原始工作区绑定，该工作区内有可读的 `out/report.txt`，报告内容为 `b"v1"`。测试从新会话创建时开始记录，在 turn 结束前从独立连接读取已提交记录。

```python
body = "见 [报告](out/report.txt)"
event = {"method": "item/completed", "params": {
    "threadId": sid, "turnId": "t1",
    "item": {"id": "m1", "type": "agentMessage", "phase": "commentary", "text": body},
}}
async with store.recording(binding, 101) as writer:
    await writer.append(converter.convert(sid, event))
    registration.assert_not_called()
    assert [seq for seq, _ in store.page_attempt(42, 101, after_seq=0, limit=10)] == [1]
    first, = store.export_jsonl(101)
    message = HistoryItem.model_validate_json(first)
    assert message.content.text == "见 [报告](attachment:0)"
    await turn.finish()
    handle = await writer.register_files(workspace / "out/report.txt")

await registration.resume()
link = await worker.publish_files(handle)
assert next(store.export_jsonl(101)) == first
report = workspace / "out/report.txt"
assert await console.download(link) == b"v1"
report.write_bytes(b"v2")
assert await console.download(link) == b"v2"
report.unlink()
assert (await http.get(link)).status_code == 404
assert next(store.export_jsonl(101)) == first
```

- 续办进入新 Attempt 后独立编号。相同来源键在本轮内去重，不影响其他轮次。校验不同 Flow 的分页互相隔离。
- 迁移保留条目和附件，移除会话查询索引、视图、来源标记及映射，保留 VCS 数据。
- 完整恢复只替换显式指定的轮次。文件损坏、归属校验失败或事务回滚时旧记录保留。同一 Flow 的写入与恢复互斥。
- 新建和续办都只创建一个绑定当前 Attempt 的写入器。暂停写入时，当前 stdout 读取等待，其他任务仍可执行。写入失败后继续处理最终回答，取消和异常退出后可以再次打开同一会话。
- 普通命令的调用和结果按顺序生成 `tool_call`、`tool_result`，共享有效的 `call_id`。不因正文相同合并独立消息。分析内容、凭据、原始协议包和本地附件定位字段不能进入标准条目。
- 独立验证换代场景。保留报告，让另一个 Flow 接管原槽位，在相同路径放入新报告。旧链接返回 404，即使原文件仍在也不可下载。导入旧 rollout 时仍可记录正文，不能登记新工作区的同名文件。仅替换文件身份时，旧链接也不能返回替换后的内容。
- 同一代次中两条消息使用同一张内嵌图片，另有一段音频。只保存两个媒体文件，三处引用保留名称、类型和顺序。重启 Worker 后原分配仍有效时可下载。同代续办不清理媒体。换代后旧媒体链接立即失效，清理旧代次目录时不影响新代次的同内容媒体。导出和 SQLite 分页不读取附件字节，不包含内嵌媒体的 Base64。
- 重放同一完成事件或重新导入同一份文件，已提交的条目和引用均不增加。模拟批次写入失败，该批条目和关联一起回滚，既有历史和执行结果不变。
- 本地校验失败保留已脱敏正文和原引用。外部 URL、代码示例、工具参数和结果里的路径不触发额外文件授权。完整重建遇到半行则失败，旧数据保持不变。

#### 会话查询验收

沿用[跨会话查询用例](../../tests/test_conversation_e2e.py)。第一段会话的最后一页返回 `Fixed`，第二段会话的第一页返回 `Follow-up`。客户端始终使用外层游标续读。

```python
data = second.json()
assert data["history"]["items"][0]["content"]["text"] == "Fixed"
assert not data["history"]["has_more"] and data["has_more"]
third = await http.get(endpoint, params={"cursor": data["next_cursor"]})
page = ConversationPage.model_validate_json(third.content)
assert page.history.session_id == page.sessions[0].session_id == other_session
assert page.sessions[0].attempt_id == continuation.id
assert page.history.items[0].content.text == "Follow-up"
assert page.model_dump(mode="json") == third.json()
```

仅选取条目 ID 导出时，每条记录只含 `id`。验证控制台跨页归档的归属和顺序不变。没有 SQLite 记录的旧会话返回 `history=null` 并保留缺口和下一会话游标。

### 跨模块接口与行为

```python
class CodexHistoryConverter:
    def convert(self, session_id: str, source: Mapping[str, object], *, offset: int | None = None) -> Iterator[HistoryItem]: ...

class CodexHistory:
    def from_file(self, path: Path) -> Iterator[HistoryItem]: ...

class HistoryRecovery:
    def __init__(self, store: HistoryStore, history: CodexHistory) -> None: ...
    async def recover(self, path: Path, attempt: tuple[WorkspaceBinding, int]) -> None: ...

class HistoryStore:
    def recording(self, binding: WorkspaceBinding, attempt_id: int) -> AsyncContextManager["HistoryStore"]: ...
    async def append(self, items: Iterable[HistoryItem]) -> None: ...
    def page_attempt(self, flow_id: int, attempt_id: int,
                     after_seq: int, limit: int) -> list[tuple[int, HistoryItem]]: ...
    def export_jsonl(self, attempt_id: int, *, offset: int = 0, limit: int = -1,
                     attachments: dict[str, list[Attachment]] | None = None) -> Iterator[bytes]: ...
```

### 控制端会话页

[ConversationPage](../../app/contracts/conversation.py) 只声明字段，移除自定义校验、序列化和 OpenAPI 方法。保留外层 `flow_id`、`sessions`、`next_cursor`、`has_more`、`unavailable_reason`，用 `history: HistoryPage | None = None` 替换顶层 `items`。

- [会话服务](../../app/controler/workers/conversation.py) 每次读取一个会话，将已核对会话 ID 的 Worker 页直接放入 `history`。存在历史页时，`sessions` 中只有对应的一个会话。没有 Worker 或会话时，`history` 为空，`sessions` 为空列表，保留不可用原因。旧会话不可读时仍保留该会话的状态，末会话失败沿用原错误处理。
- [归档同步器](../../app/controler/console/sync.py) 从 `history.items` 读取条目，从 `sessions[0]` 取得可信归属。没有历史页时仍处理缺口和外层检查点。内层游标仅描述当前会话，外层游标用于 Flow 续读。
- [HTTP 接口](../architecture/conversation-api.md) 的响应结构发生不兼容变化。客户端将 `items` 改为读取 `history.items`，将条目上的 `attempt_id`、`session_id`、`session_generation` 改为读取 `sessions[0]` 的对应字段。同步更新接口示例和 OpenAPI 测试。Worker 协议、SQLite 和 JSONL 格式不变。
