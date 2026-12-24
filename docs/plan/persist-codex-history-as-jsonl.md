# Worker 按会话追加 Codex 标准历史

## 目标

Codex 执行期间，Worker 将已完成的历史条目转换成现有 [HistoryItem](../../app/contracts/conversation.py#L74)，把正文中的本地文件引用注册到控制端，替换链接后逐行写入 `<worker_root>/codex-history/<session_id>.jsonl`。同一转换接口也接受原生 rollout JSONL。只改 Codex 的历史生产过程，保留原生会话文件、续办、现有历史查询和分页协议。

## 方案

### 验收示例

当前 [App Server](../../app/worker/agents/codex/app_server.py#L150) 从完成通知里取最终答案，[Worker](../../app/worker/runtime.py#L402) 在查询时才为返回页注册文件。以下示例展示拟议行为。假设会话工作区内有可读的 `out/report.txt`，控制端返回的链接为 `link`，测试端能在 turn 结束前读取输出文件。

```python
body = "见 [报告](out/report.txt)"
event = {"method": "item/completed", "params": {
    "threadId": sid, "turnId": "t1",
    "item": {"id": "m1", "type": "agentMessage", "phase": "commentary", "text": body},
}}
await recorder.append(sid, converter.convert(sid, event))
first = output.read_bytes()
message = HistoryItem.model_validate_json(first)
assert message.content.text == f"见 [报告]({link}#name=report.txt)"

# A separate import fixture contains the equivalent native record.
row = {"type": "response_item", "payload": {
    "type": "message", "role": "assistant",
    "content": [{"type": "output_text", "text": body}],
}}
meta = {"type": "session_meta", "payload": {"id": sid, "cwd": str(workspace)}}
rollout.write_text("".join(json.dumps(r) + "\n" for r in (meta, row)), encoding="utf-8")
await importer.append(sid, converter.convert(sid, rollout))
assert HistoryItem.model_validate_json(import_output.read_bytes()).content == message.content
```

- 在实时示例中再完成一条消息。文件前缀逐字节等于 `first`，共两行，每行独立通过模型校验。即使 turn 汇总再次包含两条消息，也只保存两条。续办同一会话继续追加，其他会话单独存储。
- 同一命令的调用和结果按顺序生成 `tool_call`、`tool_result`，共享 `call_id`。不因正文相同合并独立消息。分析内容、凭据、原始协议包和本地附件定位字段不能进入文件。
- 注册失败或超时保留已脱敏正文和原引用，后续记录继续写入。外部 URL、代码示例、工具参数和结果里的路径不触发额外文件授权。原生文件末尾未完成的行留待完整后解析。

### 跨模块接口与行为

```python
class CodexHistoryConverter:
    def convert(self, session_id: str, source: Mapping[str, object] | Path) -> Iterator[HistoryItem]: ...

class HistoryRecorder:
    async def append(self, session_id: str, items: Iterable[HistoryItem]) -> None: ...
```

1. Codex 适配器负责识别输入。实时输入是解码后的 App Server 通知，沿用线程和 turn 匹配规则，接收已完成条目，跳过增量片段，汇总只补缺失条目。保留原有最终答案提取和错误处理。文件输入是受信任的 Worker 本地 rollout 路径，沿用 [原生历史](../../app/worker/agents/codex/history.py) 的目录、会话校验、字节偏移和大小限制。两端共用角色、工具、脱敏、媒体和未知记录处理规则，保留来源可提供的时间和稳定标识。压缩记录只公开可见统计。
2. Worker 运行层拥有写入生命周期。执行中按会话有序消费完成通知，避免在同步协议读取中等待网络，结束或取消时收尾已接收的记录。复用 [正文链接处理](../../app/worker/agents/history_links.py#L177) 和 [文件注册](../../app/worker/runtime.py#L572)，在现有权限和预算内解析 Markdown 本地路径、相对工作区引用及提取的媒体。成功后只替换对应位置，保留展示名。助手正文中边界明确的绝对路径和显式相对路径（如 `./out/report.txt`）也按相同权限检查，成功后生成可点击链接。
3. 存储层只接收处理后的标准条目。使用校验过的会话 ID、Worker 私有目录、单会话串行追加和 UTF-8 换行分隔。每条完成后可读，不覆盖旧内容。遇到输出尾行残缺或写入失败时停止该会话的本次写入并报告错误，保留原文件和执行结果。文件转换用于独立导入，默认不向已有实时文件重放整份 rollout，避免两种来源的标识不同造成重复。
4. 保留 [历史查询](../../app/worker/agents/codex/__init__.py#L104) 的原生读取入口和旧游标，首版不切换查询数据源、不自动回填旧会话。实现时更新 [Worker 存储说明](../architecture/worker-storage.md) 和 [会话演练](../feature-walkthroughs/conversation.md)，链接覆盖上述行为的测试。

### 取舍

- 仅在查询时转换无法保证无人查看时已有持久化记录。每次重新生成整个文件会改变已写字节，违背追加要求。
- 直接存储 App Server 通知会留下协议私有数据，也无法让文件导入复用标准记录格式。选用现有模型需要维护两种输入映射，并承担额外磁盘占用。
- 执行结束后再解析 rollout 会丢失执行中的可见性。实时记录与独立导入分开使用，首版不承诺跨来源自动合并。
