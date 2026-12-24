# Worker 按会话追加 Codex 标准历史

## 目标

Codex 执行期间，Worker 将已完成的历史条目转换成现有 [HistoryItem](../../app/contracts/conversation.py#L74)，为通过校验的本地附件生成公开链接，先把带链接的正文和待登记映射按会话提交到 `worker.sqlite3`，支持按 Flow 和 Attempt 检索。Worker 后台向控制端登记映射，执行收尾不等待网络。历史正文长期保留。普通附件直接引用工作区原件，内嵌图片和音频按工作区代次保存。原件被清理或原分配失效后，相关链接不可用。JSONL 按需导出，不维护第二份历史。同一转换接口也接受原生 rollout JSONL。变更覆盖 Codex 历史写入与附件登记协议，保留原生会话文件、续办、现有历史查询和分页协议。

## 方案

### 验收示例

[App Server](../../app/worker/agents/codex/app_server.py#L150) 发出完成通知时，暂停控制端的附件登记服务，保持执行连接可用。以下示例展示拟议行为。假设 `binding` 是 Flow 42 的原始工作区绑定，该工作区内有可读的 `out/report.txt`，测试固定 Worker 生成的公开 ID 为 `public_id`，报告内容为 `b"v1"`。测试在 turn 结束前从独立连接读取已提交记录。

```python
link = f"/api/files/{public_id}"
body = "见 [报告](out/report.txt)"
event = {"method": "item/completed", "params": {
    "threadId": sid, "turnId": "t1",
    "item": {"id": "m1", "type": "agentMessage", "phase": "commentary", "text": body},
}}
await recorder.append(sid, converter.convert(sid, event), binding=binding, attempt_id=101)
assert (await http.get(link)).status_code == 404
assert [seq for seq, _ in store.page_attempt(42, 101, sid, after_seq=0, limit=10)] == [1]
first, = store.export_jsonl(sid)
message = HistoryItem.model_validate_json(first)
assert message.content.text == f"见 [报告]({link}#name=report.txt)"

# A separate import fixture contains the equivalent native record.
row = {"type": "response_item", "payload": {
    "type": "message", "role": "assistant",
    "content": [{"type": "output_text", "text": body}],
}}
meta = {"type": "session_meta", "payload": {"id": sid, "cwd": str(workspace)}}
rollout.write_text("".join(json.dumps(r) + "\n" for r in (meta, row)), encoding="utf-8")
await importer.append(sid, converter.convert(sid, rollout), binding=binding, attempt_id=101)
assert public_id in HistoryItem.model_validate_json(next(import_store.export_jsonl(sid))).content.text

await turn.finish()  # Publication is still paused.
await worker.restart()
await registration.resume()
await registration.wait_for_mapping(public_id)
assert next(store.export_jsonl(sid)) == first
report = workspace / "out/report.txt"
assert await console.download(link) == b"v1"
report.write_bytes(b"v2")
assert await console.download(link) == b"v2"
report.unlink()
assert (await http.get(link)).status_code == 404
assert next(store.export_jsonl(sid)) == first
```

- 在实时示例中再完成一条消息。重新导出的首行与首次一致，共两行，每行独立通过模型校验。即使 turn 汇总再次包含两条消息，也只保存两条。续办同一会话继续追加，其他会话单独存储。
- Flow 42 在 Attempt 101 写入上述两条消息后，用 Attempt 102 续办同一会话并写入第三条。按会话读取返回序号 1、2、3。按 Flow 42 和 Attempt 102 在该会话内分页只返回序号 3，换成 Flow 43 则为空。用 `EXPLAIN QUERY PLAN` 确认按 Attempt 分页命中联合索引，无需额外排序。
- 同一命令的调用和结果按顺序生成 `tool_call`、`tool_result`，共享 `call_id`。不因正文相同合并独立消息。分析内容、凭据、原始协议包和本地附件定位字段不能进入标准条目。
- 独立验证换代场景。保留报告，让另一个 Flow 接管原槽位，在相同路径放入新报告。旧链接返回 404，即使原文件仍在也不可下载。导入旧 rollout 时仍可记录正文，不能登记新工作区的同名文件。仅替换文件身份时，旧链接也不能返回替换后的内容。
- 同一代次中两条消息使用同一张内嵌图片，另有一段音频。只保存两个媒体文件，三处引用保留名称、类型和顺序。重启 Worker 后原分配仍有效时可下载。同代续办不清理媒体。换代后旧媒体链接立即失效，清理旧代次目录时不影响新代次的同内容媒体。导出和 SQLite 分页不读取附件字节，不包含内嵌媒体的 Base64。
- 重放同一完成事件或重新导入同一份文件，已提交的条目和引用均不增加。模拟批次写入失败，该批条目和关联一起回滚，既有历史和执行结果不变。
- 模拟控制端已提交但回执丢失。Worker 重启后重发同一对 ID，控制端仍只有一条映射。不同 Worker 或文件抢用同一公开 ID 时，拒绝请求，原链接仍指向原文件。旧数据库升级后重用旧链接，不改历史正文。批次回滚时不发布对应的新映射。
- 本地校验失败保留已脱敏正文和原引用。网络超时保留已经写入的公开链接，后续记录继续写入。外部 URL、代码示例、工具参数和结果里的路径不触发额外文件授权。原生文件末尾未完成的行留待完整后解析。

### 跨模块接口与行为

```python
class CodexHistoryConverter:
    def convert(self, session_id: str, source: Mapping[str, object] | Path) -> Iterator[HistoryItem]: ...

class HistoryRecorder:
    async def append(self, session_id: str, items: Iterable[HistoryItem], *,
                     binding: WorkspaceBinding, attempt_id: int) -> None: ...

class HistoryStore:
    def page(self, session_id: str, after_seq: int, limit: int) -> list[tuple[int, HistoryItem]]: ...
    def page_attempt(self, flow_id: int, attempt_id: int, session_id: str,
                     after_seq: int, limit: int) -> list[tuple[int, HistoryItem]]: ...
    def export_jsonl(self, session_id: str) -> Iterator[bytes]: ...
```

1. Codex 适配器负责识别输入，把稳定来源键编码为 HistoryItem.id。实时输入是解码后的 App Server 通知，沿用线程和 turn 匹配规则，接收已完成条目，跳过增量片段，汇总只补缺失条目。保留原有最终答案提取和错误处理。文件输入是受信任的 Worker 本地 rollout 路径，沿用 [原生历史](../../app/worker/agents/codex/history.py) 的目录、会话校验、字节偏移和大小限制。两端共用可见性过滤、角色、工具、脱敏、媒体和未知记录处理规则，保留来源可提供的时间和稳定标识。压缩记录只公开可见统计。
2. Worker 运行层在接收事件时绑定[本次分配](../../app/worker/execution/lifecycle.py#L316)的 [`assignment.binding`](../../app/contracts/protocol/execution.py#L261) 和 `assignment.task.attempt_id`，避免异步写入时误用续办后的身份。Flow ID 取自绑定。文件导入由调用方为每批提供原始绑定和 Attempt ID，不能从文件内的工作目录推断当前归属，跨 Attempt 的文件按已知边界分批，归属不明时只转换、不入库。执行中按会话有序消费完成通知，避免在同步协议读取中等待网络，结束或取消时收尾已接收的记录。复用 [正文链接处理](../../app/worker/agents/history_links.py#L177)，移除记录器对 Runtime 网络登记的回调。记录器只访问本地文件服务和状态层，在现有权限和预算内解析 Markdown 本地路径、相对工作区引用及提取的媒体。成功后只替换对应位置，保留展示名。助手正文中边界明确的绝对路径和显式相对路径（如 `./out/report.txt`）也按相同权限检查，成功后生成可点击链接。
3. [文件服务](../../app/worker/transfer.py#L307) 负责历史句柄，沿用[控制台链接权限](../../app/controler/workers/files.py#L82)。本地文件登记和下载都通过[工作区管理器](../../app/worker/workspace/workspaces.py#L375)核对原始 Flow、仓库、槽位和代次，持锁完成访问。分配失效后返回 `file_not_found`，不回退到按路径寻找当前文件。

   - 普通附件只登记相对路径、设备号和 inode，不复制文件。遵守现有路径、类型和大小限制，复用[工作区读取与访问登记](../../app/worker/transfer.py#L256)。原地修改后读到当前内容，文件删除或身份不匹配时拒绝读取。
   - [内嵌媒体](../../app/worker/agents/codex/history.py#L122)经校验后存入按槽位和代次隔离的 Worker 私有目录，仅同代按内容去重。禁止通过正文路径直接登记该目录。控制端已有上传引用沿用原有生命周期。
   - [工作区换代](../../app/worker/workspace/workspaces.py#L453)负责清理旧代次媒体，独立于工作区产物的预算阈值。即使清理中断，旧绑定也不能访问文件。恢复清理时只处理已失效代次。保留历史正文和链接文本，下载失败不修改已提交的历史。跨仓交付的 `shared` 快照和 `received` 副本沿用原有规则。

4. [Worker 状态层](../../app/worker/state/database.py#L127) 迁移已有数据库，保留执行状态和旧文件句柄。条目与附件引用保存在下列表中，二进制内容留在文件系统。

   | 表 | 数据与约束 |
   | --- | --- |
   | `history_items` | 非空整数 `flow_id` 和 `attempt_id`、会话 ID、递增序号、稳定来源键、标准 HistoryItem JSON。主键为 `(session_id, seq)`，会话内来源键唯一。新增非唯一联合索引 `history_items_by_attempt (flow_id, attempt_id, session_id, seq)`。 |
   | `history_attachments` | 按会话、序号和引用顺序关联展示名、媒体类型、文件句柄和控制端链接。 |
   | `history_link_registrations` | 每个历史句柄唯一对应一个公开 ID，公开 ID 也唯一。保留待登记、已确认或冲突状态，以及退避重试所需的信息。升级时从旧附件链接恢复已有映射，避免给同一句柄另发 ID。 |
   | 已有 `file_links` | 为历史句柄保存原始工作区绑定、来源种类和文件身份，避免不同代次复用句柄。旧句柄仍按原规则读取。 |

5. 重放已入库的来源键时保留原 Flow 和 Attempt 归属。Worker 在事务外完成本地文件校验，按句柄复用或生成独立的随机 UUID（32 位小写十六进制），不公开私有 file_id。并发首次引用同一文件时以 SQLite 中唯一映射为准。短事务原子提交带最终链接的正文、附件索引和待登记映射，后台只发布已提交的引用。实时记录用 turn、条目标识和输出类别区分，同一来源缺少标识时用稳定的源内位置区分，文件记录按原生文件身份和字节偏移定位。文件导入使用独立会话历史，禁止向已有实时历史直接重放整份 rollout。写入失败时报告错误并停止本次记录，未关联的媒体随所属代次清理。
6. 存储层按会话和序号升序读取 `after_seq` 之后的条目，从 0 开始请求第一页。`page_attempt` 同时匹配 Flow、Attempt 和会话，沿用会话序号。联合索引以 Flow 和 Attempt 开头，支持按 Flow 查找或进一步限定 Attempt，同一 Attempt 可包含多条历史。导出按同一顺序逐行返回 UTF-8 JSON，行尾为换行符。保留 [现有查询](../../app/worker/agents/codex/__init__.py#L104) 的原生读取入口和旧游标，首版不切换控制台查询数据源、不自动回填旧会话。实现时更新 [Worker 存储说明](../architecture/worker-storage.md) 和 [会话演练](../feature-walkthroughs/conversation.md)，链接覆盖上述行为的测试。

### 异步登记与兼容

- [Worker Runtime](../../app/worker/runtime.py) 在连接就绪后启动有界的后台登记任务，读取 SQLite 中到期的待登记项。断线时停止该连接的任务，重连、重启后继续。超时、服务不可用和繁忙时退避重试，不持有数据库事务或工作区锁等待网络。核对返回链接与本地链接完全一致后才确认，确认和重试均不改写历史。登记前链接暂时返回 404。
- [协议](../../app/contracts/protocol/queries.py#L58) 的 `server.file_register` 增加可选 `link_id`，沿用 `FileId` 校验。新增明确的映射冲突错误。协议从 v68 升至 v69，Worker 和控制端同步升级。不传公开 ID 的原生控制台查询仍由控制端生成链接。`flow.register_file` 的归属规则、共享交付和下载接口保持不变。
- [控制端](../../app/controler/workers/files.py#L82) 只从认证连接获取 Worker 身份。[映射存储](../../app/persistence/console.py#L483) 沿用公开 ID 主键和 Worker、文件 ID 联合唯一约束。仅相同 Worker、文件、公开 ID 和归属的重复请求视为成功。冲突不覆盖、不泄露既有映射，Worker 记录冲突并停止该项自动重试。下载时继续校验原工作区绑定和文件身份。

### 取舍

- 同步登记会让控制端故障延迟正文提交和执行结束。只在内存排队会在重启时丢失登记任务。先保存本地生成的公开链接可以保持 JSONL 和历史正文稳定，代价是登记完成前链接暂时不可下载。

- 仅在查询时转换无法保证无人查看时已有持久化记录。执行结束后再解析 rollout 会丢失执行中的可见性。实时记录与独立导入分开使用，首版不承诺跨来源自动合并。
- JSONL 顺序追加简单，但按会话分页、重放去重和附件关联需要额外索引。采用 SQLite 可在一次事务中提交关联数据，代价是迁移和共享写锁。选择依据是查询与一致性需求，尚未测量写入性能。
- 工作区原件直接引用省去普通附件的复制、独立快照索引和长期回收。代价是同代原地修改会改变下载内容，原件删除或换代后无法通过历史链接找回旧内容。只保存路径会让旧链接误读新分配下的同名文件，因此仍须核对绑定和文件身份。
