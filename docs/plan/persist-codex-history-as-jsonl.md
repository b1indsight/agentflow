# Worker 按 Attempt 存储 Codex 标准历史

## 目标

Codex 执行期间，Worker 将已完成的历史条目转换成现有 [HistoryItem](../../app/contracts/conversation.py#L74)，把正文、本地附件引用和 Flow、Attempt 归属追加到 `worker.sqlite3`。条目表和附件表均按 Flow、Attempt 和序号定位，不存 `session_id` 列。写入、执行收尾和离线导出均不请求控制端。只有在线读取需要展示附件时才登记文件，在返回副本中替换为公开链接。正常执行只追加。仅在显式修复时，允许以可信原生文件为准，完整替换指定会话的标准历史。普通附件直接引用工作区原件，内嵌图片和音频按工作区代次保存。原件被清理或原分配失效后，相关链接不可用。JSONL 按需导出，不维护第二份历史。实时转换器只处理 stdout 通知，恢复服务直接读取原生 rollout JSONL。Codex 的正常查询统一由 HistoryStore 提供数据，保留原生会话文件、续办、旧会话兼容和现有 Worker 协议。控制端在会话列表中区分历史缺失和 Worker 离线。会话查询用纯数据模型 `ConversationPage` 包装 Worker 返回的 `HistoryPage`，整页共用一份会话归属。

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
    await writer.start_session(sid)
    await writer.append(converter.convert(sid, event))
    registration.assert_not_called()
    assert [seq for seq, _ in store.page_attempt(42, 101, after_seq=0, limit=10)] == [1]
    first, = store.export_jsonl(sid)
    message = HistoryItem.model_validate_json(first)
    assert message.content.text == "见 [报告](attachment:0)"
    await turn.finish()

await worker.restart()
registration.assert_not_called()
await registration.resume()
page = await worker.read_history(HistoryQuery(session_id=sid, limit=10))
assert page.items[0].id == f"{sid}:recorded:1"
assert page.next_cursor
link = registration.returned_link
assert page.items[0].content.text == f"见 [报告]({link}#name=report.txt)"
assert next(store.export_jsonl(sid)) == first
report = workspace / "out/report.txt"
assert await console.download(link) == b"v1"
report.write_bytes(b"v2")
assert await console.download(link) == b"v2"
report.unlink()
assert (await http.get(link)).status_code == 404
assert next(store.export_jsonl(sid)) == first
```

- 通过控制端会话接口读取上述新会话。禁止访问原生文件时仍可读取 SQLite 中的记录并下载附件。验证空会话首页和末页的游标可用于继续轮询。再追加一条记录后，原样传回上一页的 `next_cursor`，只返回新增内容。跨会话、未知来源、越界或已失效的游标返回 `cursor_invalid`。
- 在两个批次之间暂停录制。另一个 Worker 实例尝试重建或录制同一会话应得到 `query_busy`，其他会话仍能提交。退出后原写入器不能继续追加。正常结束、异常和取消均应在已接收的写入收尾后释放锁，随后同一会话可由下一次 Attempt 打开。
- 为升级前的旧会话准备两轮原生历史，仅在 SQLite 保存续办的一轮。无游标查询仍能看到完整的原生历史。恢复切换前，旧原生游标按原文件位置续读。缺失原文件时不能把仅有的后缀当作完整会话。无可靠归属时查询不写入任何记录。
- 对同一新会话分别验证在线查询和跨 Flow 只读查询。只读响应不登记附件，不泄露下载能力、工具原文、凭据或本地句柄。Amp 和 Agy 使用原有读取与游标逻辑。
- 在实时示例中再完成一条消息。重新导出的首行与首次一致，共两行，每行独立通过模型校验。即使 turn 汇总再次包含两条消息，也只保存两条。续办同一会话继续追加，其他会话单独存储。
- Flow 42 在 Attempt 101 写入上述两条消息后，用 Attempt 102 续办同一会话并写入第三条。按会话读取返回序号 1、2、3。按 Flow 42 和 Attempt 102 分页只返回序号 3，换成 Flow 43 则为空。用 `EXPLAIN QUERY PLAN` 确认按 Attempt 分页命中联合索引，无需额外排序。
- 从旧版 SQLite 升级，检查两张历史表的列和索引均无 `session_id`，外键检查通过。用同一会话跨两轮、同一 Flow 下另一会话、空会话和未切换来源的旧会话验证迁移。升级前后的条目顺序、公开 ID、附件对应关系、游标和导出一致。模拟迁移中断后重试，不能丢失旧记录或重复导入。
- 新建和续办都只创建一个绑定当前 Attempt 的写入器。暂停写入时，当前 stdout 读取等待，其他任务仍可执行。写入失败后继续处理最终回答，取消和异常退出后可以再次打开同一会话。
- 普通命令的调用和结果按顺序生成 `tool_call`、`tool_result`，共享有效的 `call_id`。不因正文相同合并独立消息。分析内容、凭据、原始协议包和本地附件定位字段不能进入标准条目。
- 独立验证换代场景。保留报告，让另一个 Flow 接管原槽位，在相同路径放入新报告。旧链接返回 404，即使原文件仍在也不可下载。导入旧 rollout 时仍可记录正文，不能登记新工作区的同名文件。仅替换文件身份时，旧链接也不能返回替换后的内容。
- 同一代次中两条消息使用同一张内嵌图片，另有一段音频。只保存两个媒体文件，三处引用保留名称、类型和顺序。重启 Worker 后原分配仍有效时可下载。同代续办不清理媒体。换代后旧媒体链接立即失效，清理旧代次目录时不影响新代次的同内容媒体。导出和 SQLite 分页不读取附件字节，不包含内嵌媒体的 Base64。
- 重放同一完成事件或重新导入同一份文件，已提交的条目和引用均不增加。模拟批次写入失败，该批条目和关联一起回滚，既有历史和执行结果不变。
- 首次在线读取模拟登记超时，仍能读到正文。恢复后再次读取时得到可下载链接。重复引用同一文件只登记一次，控制端重复收到相同 Worker 和句柄时返回原链接。已有历史中的公开链接保持原样。伪造的引用、没有对应附件关联的文本和只读查询不能触发登记。
- 本地校验失败保留已脱敏正文和原引用。外部 URL、代码示例、工具参数和结果里的路径不触发额外文件授权。原生在线读取遇到半行留待下次读取。完整重建遇到半行则失败，旧数据保持不变。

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

仅选取条目 ID 导出时，每条记录只含 `id`。验证控制台跨页归档的归属和顺序不变。对比可读但没有记录的会话和无法读取的旧会话，前者返回 `history.items=[]`，后者返回 `history=null` 并保留缺口和下一会话游标。

### 分项验收

以下五项按顺序实施。每项先复现对应故障，完成后检查正常路径、失败路径和相邻调用方，确认通过再进入下一项。

1. **来源标记和事务**。新建会话写入来源标记后才报告会话，续办不写录制标记。让其他连接持有 SQLite 写锁，确认 Worker 仍能响应请求，取消后不提交执行。模拟前 100 条已提交、第 101 条仍在写入时进程退出。重启后读到前 100 条，未提交的第 101 条可能丢失。单批事务失败不能隐藏此前成功提交的条目。
2. **转换和来源选择**。直接调用适配器、通过 Worker 查询及跨 Flow 只读查询，应选择同一来源。替换适配器验证其过滤规则仍生效。核对旧会话、仅有续办后缀、原生文件缺失、无效游标和已录制空会话。再用两个会话验证第一段已存历史缺行时能看到缺口并继续读取第二段，末段缺行时仍可重试。
3. **完整重建**。先验证下面的最小场景，再验证失败回滚。原生文件会话不符、读取期间被替换、末行不完整、解析失败、归属缺失或数据库提交失败时，旧条目、附件关联和读取来源保持不变。失败后从头重试。执行和重建不能同时操作同一会话，其他会话可继续执行。
4. **记录身份**。同一文件重复重建不会追加重复记录。导入条目按原生偏移定位，首条偏移为 84 时来源键为 `file:84`。校验重建前的游标失效，重建后从头读取，续办时只在新历史末尾追加。普通执行中，时间戳相同的 12 条实时记录按数字序号归档。
5. **脱敏和响应校验**。将短凭据配置为历史中重复出现的字符串，覆盖接近上限的时间戳、工具名、调用 ID 和附件别名。检查原生和 SQLite 两条来源、登记成功和回退、只读响应。所有响应均不泄露凭据，字段长度和页面字节数符合契约。无效页返回受控错误，同一连接仍能查询下一页。交错发送两组含凭据或过长的调用 ID，倒序返回结果。两侧只显示对应类型的固定摘要，`call_id` 为空，不产生错误配对。普通调用仍可跨页配对。

最小验收场景中，SQLite 已有第一条消息和一条错误记录。可信 rollout 属于同一会话、同一轮执行，完整内容为“第一条、第二条”。调用方从原始分配取得归属。另一个会话的内容不应变化。

```python
before_other = list(store.export_jsonl(other_sid))
ownership = [(binding, 101, None)]
await recovery.recover(sid, rollout, ownership)
assert [item.content.text for _, item in store.page(sid, 0, 10)] == ["第一条", "第二条"]
assert list(store.export_jsonl(other_sid)) == before_other

before = list(store.export_jsonl(sid))
with pytest.raises(ConversationFailure):
    await recovery.recover(sid, incomplete_rollout, ownership)
assert list(store.export_jsonl(sid)) == before
```

### 跨模块接口与行为

```python
class CodexHistoryConverter:
    def convert(self, session_id: str, source: Mapping[str, object]) -> Iterator[HistoryItem]: ...

class CodexHistory:
    def from_file(self, session_id: str, path: Path) -> Iterator[HistoryItem]: ...

class HistoryRecovery:
    def __init__(self, store: HistoryStore, history: CodexHistory) -> None: ...
    async def recover(self, session_id: str, rollout: Path, ownership: Sequence[tuple[WorkspaceBinding, int, int | None]]) -> None: ...

class HistoryStore:
    def recording(self, binding: WorkspaceBinding, attempt_id: int, *,
                  resume: str | None = None) -> AsyncContextManager["HistoryStore"]: ...
    async def start_session(self, session_id: str) -> None: ...
    async def append(self, items: Iterable[HistoryItem]) -> None: ...
    def page(self, session_id: str, after_seq: int, limit: int) -> list[tuple[int, HistoryItem]]: ...
    def page_attempt(self, flow_id: int, attempt_id: int,
                     after_seq: int, limit: int) -> list[tuple[int, HistoryItem]]: ...
    def export_jsonl(self, session_id: str) -> Iterator[bytes]: ...
```

1. Codex 适配器负责识别输入，把稳定来源键编码为 HistoryItem.id。实时输入是解码后的 App Server 通知，沿用线程和 turn 匹配规则，接收已完成条目，跳过增量片段，汇总只补缺失条目。保留原有最终答案提取和错误处理。文件输入是受信任的 Worker 本地 rollout 路径，沿用 [原生历史](../../app/worker/agents/codex/history.py) 的目录、会话校验、字节偏移和大小限制。两端共用可见性过滤、角色、工具、脱敏、媒体和未知记录处理规则，保留来源可提供的时间和稳定标识。压缩记录只公开可见统计。
2. Worker 运行层在打开写入器时一次绑定[本次分配](../../app/worker/execution/lifecycle.py#L316)的 [`assignment.binding`](../../app/contracts/protocol/execution.py#L261) 和 `assignment.task.attempt_id`，避免异步写入时误用续办后的身份。Flow ID 取自绑定。重建时调用方一次提供可信的原始工作区绑定和 Attempt ID。跨轮次还要提供已核实的分界，归属不明或与目标冲突时拒绝替换。不能从文件内的工作目录推断归属。执行中按会话有序消费完成通知，避免在同步协议读取中等待网络，结束或取消时收尾已接收的记录。复用 [正文链接处理](../../app/worker/agents/history_links.py#L177)，写入器只访问本地文件服务和状态层，在现有权限和预算内解析 Markdown 本地路径、相对工作区引用及提取的媒体。成功后只替换对应位置，保留展示名。助手正文中边界明确的绝对路径和显式相对路径（如 `./out/report.txt`）也按相同权限检查，成功后写入本地引用。
3. [文件服务](../../app/worker/transfer.py#L307) 负责历史句柄，沿用[控制台链接权限](../../app/controler/workers/files.py#L82)。本地文件登记和下载都通过[工作区管理器](../../app/worker/workspace/workspaces.py#L375)核对原始 Flow、仓库、槽位和代次，持锁完成访问。分配失效后返回 `file_not_found`，不回退到按路径寻找当前文件。

   - 普通附件只登记相对路径、设备号和 inode，不复制文件。遵守现有路径、类型和大小限制，复用[工作区读取与访问登记](../../app/worker/transfer.py#L256)。原地修改后读到当前内容，文件删除或身份不匹配时拒绝读取。
   - [内嵌媒体](../../app/worker/agents/codex/converter.py)经校验后存入按槽位和代次隔离的 Worker 私有目录，仅同代按内容去重。禁止通过正文路径直接登记该目录。控制端已有上传引用沿用原有生命周期。
   - [工作区换代](../../app/worker/workspace/workspaces.py#L453)负责清理旧代次媒体，独立于工作区产物的预算阈值。即使清理中断，旧绑定也不能访问文件。恢复清理时只处理已失效代次。保留历史正文和链接文本，下载失败不修改已提交的历史。跨仓交付的 `shared` 快照和 `received` 副本沿用原有规则。

4. [Worker 状态层](../../app/worker/state/database.py#L127) 迁移已有数据库，保留执行状态和旧文件句柄。条目与附件引用保存在下列表中，二进制内容留在文件系统。

   | 表 | 数据与约束 |
   | --- | --- |
   | 已有 `kv` | 保留来源标记，并单独记录每个会话对应的 Flow 和有序 Attempt 列表，供只传会话 ID 的读取、恢复和导出使用。已标记读 SQLite，未标记读原生文件。旧会话续办不改变来源。 |
   | `history_items` | 主键为 `(flow_id, attempt_id, seq)`，另存稳定来源键和标准 HistoryItem JSON。主键索引支持按 Attempt 分页。每轮内来源键唯一，跨轮重放沿用第一次写入的归属。 |
   | `history_attachments` | 以 `(flow_id, attempt_id, seq)` 引用条目，附加附件序号组成主键，关联展示名、媒体类型、文件句柄和本地引用。复用现有 `link` 列，兼容旧记录的公开链接。 |
   | 已有 `file_links` | 为历史句柄保存原始工作区绑定、来源种类和文件身份，避免不同代次复用句柄。旧句柄仍按原规则读取。 |

   升级在一个事务中重建两张表。从旧条目的归属生成映射，按原会话和序号将附件关联到对应条目。保留原序号、来源标记和文件句柄。若同一 Flow 和 Attempt 已归属不同会话，停止迁移并保留原库，避免合并无关数据。新写入和恢复也检查归属。更新映射与写入记录在同一事务完成，旧会话新增映射不改变其读取来源。

5. 重放已入库的来源键时保留原 Flow 和 Attempt 归属。Worker 在事务外完成本地文件校验并取得私有句柄，在短事务中一起追加正文和附件关联。正文使用条目内的 `attachment:0` 等引用，重复使用同一附件时复用序号。句柄和文件定位信息只保存在本地表中。实时记录用 turn、条目标识和输出类别区分，同一来源缺少标识时用稳定的源内位置区分，导入记录用会话内的 `file:<offset>` 定位。实时追加入口拒绝文件条目。只有显式重建能替换已存历史。写入失败时报告错误并停止本次记录，未关联的媒体随所属代次清理。
6. 会话查询先用已有 `kv` 映射定位各轮，在同一快照中按序号升序读取 `after_seq` 之后的条目，从 0 开始请求第一页。`page_attempt` 只传 Flow 和 Attempt 归属，沿用跨轮连续的会话序号。联合索引以 Flow 和 Attempt 开头，支持按 Flow 查找或进一步限定 Attempt，同一 Attempt 可包含多条历史。导出按同一顺序逐行返回 UTF-8 JSON，行尾为换行符。控制台与只读业务查询共用以下入口，不自动回填旧会话。实现时更新 [Worker 存储说明](../architecture/worker-storage.md) 和 [会话演练](../feature-walkthroughs/conversation.md)，链接覆盖上述行为的测试。

### 控制端会话页

[ConversationPage](../../app/contracts/conversation.py) 只声明字段，移除自定义校验、序列化和 OpenAPI 方法。保留外层 `flow_id`、`sessions`、`next_cursor`、`has_more`、`unavailable_reason`，用 `history: HistoryPage | None = None` 替换顶层 `items`。

- [会话服务](../../app/controler/workers/conversation.py) 每次读取一个会话，将已核对会话 ID 的 Worker 页直接放入 `history`。存在历史页时，`sessions` 中只有对应的一个会话。没有 Worker 或会话时，`history` 为空，`sessions` 为空列表，保留不可用原因。旧会话不可读时仍保留该会话的状态，末会话失败沿用原错误处理。
- [归档同步器](../../app/controler/console/sync.py) 从 `history.items` 读取条目，从 `sessions[0]` 取得可信归属。没有历史页时仍处理缺口和外层检查点。内层游标仅描述当前会话，外层游标用于 Flow 续读。
- [HTTP 接口](../architecture/conversation-api.md) 的响应结构发生不兼容变化。客户端将 `items` 改为读取 `history.items`，将条目上的 `attempt_id`、`session_id`、`session_generation` 改为读取 `sessions[0]` 的对应字段。同步更新接口示例和 OpenAPI 测试。Worker 协议、SQLite 和 JSONL 格式不变。

### 统一读取与兼容

- [WorkerRuntime.read_history](../../app/worker/runtime.py) 是唯一业务入口。移除独立的 `read_recorded_page`，沿用 [HistoryQuery 和 HistoryPage](../../app/contracts/conversation.py)。[业务消息处理](../../app/worker/transport/business.py) 和控制端继续使用当前协议。Amp、Agy 路由保持原样。
1. [HistoryStore](../../app/worker/agents/history_store.py) 管理会话锁、来源标记和批次事务。`recording` 用原始绑定和 Attempt ID 创建独立的 `HistoryStore` 实例，只有此实例能在上下文内追加条目。共享实例不保存当前执行的归属。新建和续办都在启动 App Server 前创建写入器。续办传入 `resume` 预留会话锁。新会话取得 ID 后调用 `writer.start_session(sid)` 加锁并标记来源，随后才上报 ID 和发送 `turn/start`。无录制归属的纯推理不创建写入器。写入器和恢复共用按会话互斥的内部文件锁，持有到在途写入结束。追加使用写入器固定的 Flow 和 Attempt，去重时在同一会话的各轮中查找来源键，移除可绕开锁的独立实时写入入口。新会话首次写入来源，重建成功时更新来源标记以作废旧游标。移除每轮 `/active`、内存录制令牌和失败标记写入，不再逐批更新末尾序号。升级时已标记会话沿用 SQLite，忽略旧的录制状态。序号从条目表取得。阻塞 I/O 移出事件循环。取消优先于后台任务返回的启动结果，禁止取消后发送 `turn/start`。
2. [CodexAgent](../../app/worker/agents/codex/__init__.py) 删除 `_recording()`。由 `_run()` 管理 `HistoryStore.recording()` 上下文，直接传递执行层的会话上报回调。`_Turn.event()` 直接执行 `await writer.append(converter.convert(sid, event))`，删除录制队列、后台消费者和排空逻辑。转换器补充事件接收时间。写入失败时 HistoryStore 停止本轮录制，执行继续。保留未启用录制的执行路径。按会话来源选择读取器。未标记旧会话仍读原生文件，由原生读取器独占原生游标格式校验。已录制会话只读已提交的标准历史，允许缺少未提交的尾部。检测到已提交序号之间有缺口时返回 `history_unavailable`。[控制端会话服务](../../app/controler/workers/conversation.py) 在还有后续会话时将该状态作为 `SessionHistory.status` 返回，标明未读完并给出下一会话游标。[控制台](../../app/controler/web/ConversationSources.tsx) 展示历史缺口。末会话保留原错误和重试行为。
3. [恢复入口](../../app/worker/agents/recording.py)只提供一次调用 `recover`。在会话互斥范围内打开一个可信文件，从头转换并确认完整读到文件末尾。成功后由 HistoryStore 在一个 SQLite 事务内替换该会话的条目、附件关联和来源标记。空会话、已有实时记录或仅存后缀均可重建。提交前出错或取消保留原数据。调用方不传迭代器、不手动分批或激活。恢复期间禁止同会话续办，未提交执行的请求不能被当成执行失败改写为纠错提示。重建后旧原生和 SQLite 游标返回 `cursor_invalid`，调用方从头读取。此次不做自动迁移、增量拼接或通用分页重构。
4. [共享会话契约](../../app/contracts/conversation.py) 统一定义公开记录身份及归档排序键。实时记录保留 `<session_id>:recorded:<seq>`，相同时间按数字序号排列。导入记录沿用原生 `<session_id>:<offset>`。控制端仅使用契约提供的键并附加可信归属，无需解析 Worker ID。SQLite 序号继续用于分页。Worker 集中生成和解析导入键，正常读取兼容既有 `file:<digest>:<offset>`，显式重建后导出完整新内容。
5. 两条来源共用读取时脱敏和最终字段校验。普通工具 ID 保持原有规则。若 ID 含凭据、脱敏改变了 ID 或 ID 超过 256 字符，保留原角色和类型，清空 `call_id`，用 `tool_call` 或 `tool_result` 作为固定正文摘要，省略原参数、结果和附件。已有不可辨认的 `[REDACTED]` 配对键同样处理。先脱敏，再限制字段长度并按公开 ID 控制页大小。Runtime 保留只读限制和惰性登记，返回前检查最终响应，校验失败转为 `history_unreadable`。更新[会话接口说明](../architecture/conversation-api.md)及存储说明和演练。

### 惰性登记

- 从 SQLite 取得页面及对应附件，关闭事务后再发起登记。只处理当前条目中有对应关联的引用，写入时避开正文已有的同名标记。不能从正文取得文件句柄，也不重新解析工作区路径。旧记录的公开链接直接沿用。
- 每页按句柄去重，复用现有并发和超时限制。仅在返回副本中替换成功登记的链接。暂时失败的附件保留可读名称，下次查询重新尝试。旧会话的原生查询沿用现有登记流程。只读查询、SQLite 原始分页和离线 JSONL 导出均不发起登记。
- 沿用 [协议 v68](../../app/contracts/protocol/queries.py#L58) 的 `server.file_register(file_id)`。[控制端](../../app/controler/workers/files.py#L82) 从认证连接取得 Worker 身份，[映射存储](../../app/persistence/console.py#L483) 按 Worker 和文件句柄复用公开链接。下载时继续校验原工作区绑定和文件身份。沿用现有附件登记协议和跨仓交付流程。

### 取舍

- 控制端仍按会话查询，一个会话可以跨多个 Attempt。把会话与 Attempt 的对应关系集中在已有 `kv` 中，避免在每条记录和每个附件上重复保存会话 ID。只按 Flow 聚合会混入其他会话，直接删除归属映射则无法处理跨轮查询。
- 直接等待写入省去队列和独立消费者。代价是本地附件处理和数据库写入期间，当前进程的 stdout 读取会暂停。需要验证慢写入、超时和取消时的进程清理。

- 同时保留顶层和内层条目会重复传输正文。给每条记录补写会话字段会使返回值无法按 `HistoryItem` 直接校验，也会干扰字段筛选。统一使用嵌套页，代价是现有 HTTP 客户端需要迁移。

- 每批单独加锁会让重建在批次之间插入，覆盖已经提交的实时记录。整轮持有 SQLite 写事务又会阻塞其他会话写入和本地附件登记。按会话持锁、按批次提交能同时满足互斥和执行期间可读的要求。

- 来源标记解决旧会话只有续办后缀的问题。每轮录制标记只能提示可能中断，无法恢复尚未提交的事件。保留已提交记录可读的代价是不能自动发现尾部丢失。
- 一次恢复只处理一个文件，条目按会话和字节偏移即可定位。重复计算文件身份摘要不能证明正文完整，文件复制还会改变 inode。文件替换检查保留在原生读取器。
- 固定类型摘要供展示使用。把相同占位符写进配对键会让并发工具相互误配。异常 ID 置空会失去这些调用的自动配对，普通调用不受影响。

- 实时事件和原生行缺少可靠的一一对应关系。以可信文件完整重建能修复非空会话，代价是文件中没有的旧记录会被移除。已归档的实时活动不会随 Worker 数据自动改写。重建后原序号可能指向其他内容，旧游标必须失效。
- 任一会话缺行就停止整条查询会遮蔽后续记录。将缺口显示为 Worker 离线又会误导排查，因此显式区分历史不可用，并对末会话保留重试。

- 按 SQLite 是否存在任意一条记录切换，会在旧会话续办时隐藏较早的历史。按查询临时拼接两种来源也无法可靠去重。固定会话来源能保持分页顺序和完整的旧历史，代价是未标记的旧会话仍依赖原生文件。

- 写入时同步登记会让网络故障拖延执行结束。预生成公开 ID 并异步登记需要协议变更和持久化重试任务。惰性登记沿用现有接口，代价是首次在线展示需要等待登记，离线导出中的本地引用无法直接下载。
- 仅在查询时转换无法保证无人查看时已有持久化记录。执行结束后再解析 rollout 会丢失执行中的可见性。实时记录与独立导入分开使用，首版不承诺跨来源自动合并。
- JSONL 顺序追加简单，但按会话分页、重放去重和附件关联需要额外索引。采用 SQLite 可在一次事务中提交关联数据，代价是迁移和共享写锁。选择依据是查询与一致性需求，尚未测量写入性能。
- 工作区原件直接引用省去普通附件的复制、独立快照索引和长期回收。代价是同代原地修改会改变下载内容，原件删除或换代后无法通过历史链接找回旧内容。只保存路径会让旧链接误读新分配下的同名文件，因此仍须核对绑定和文件身份。
