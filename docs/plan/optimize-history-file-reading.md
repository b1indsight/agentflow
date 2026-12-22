# Codex 历史续读复用活动文件路径

[后台采集器](../../app/controler/console/sync.py#L103)每次取 50 条记录。[Codex 读取器](../../app/worker/agents/codex/history.py#L302-L332)能直接跳到上次的字节位置，但每页都要先[遍历会话目录](../../app/worker/agents/codex/rollout.py#L30-L49)。目标是同一 Worker 连续读取同一活动文件时，只在首次定位时遍历目录。即使上次已读到文件末尾，也能低成本地检查追加内容。

范围限于 Codex 原生历史续读。[控制台已保存活动的分页](../feature-walkthroughs/conversation.md)、[跨 Flow 查询旧消息时从头统计可见记录](../../app/controler/workers/history.py#L216-L245)、其他后端和首次查找均保持现状。

## 验收示例

沿用[历史分页用例](../../tests/test_conversation_history.py#L62-L91)的环境和辅助函数。在同一个读取器上统计进入目录遍历的次数，按会话查找一次算一次，目录层数不影响计数。

```python
path = rollout(tmp_path, [message("user", "A"), message("assistant", "B")])
reader = codex_agent(tmp_path, monkeypatch)

def read(cursor=None):
    return reader.read_history(HistoryQuery(session_id=SESSION, cursor=cursor, limit=1))

first = read()
second = read(first.next_cursor)
idle = read(second.next_cursor)
with path.open("a") as stream:
    stream.write(json.dumps(message("assistant", "C")) + "\n")
latest = read(idle.next_cursor)
```

四次应依次返回 A、B、空页、C。当前四次都查找目录，预期只有首次遍历。用相同目录规模和记录对比变更前后的遍历次数和总耗时，分别报告冷启动与续读。文件尾部只有半行时保持游标，补全后只返回一次。

若在第二页前将文件移至归档目录，重新定位后，同一文件仍能续读。若原路径已被另一文件替换，旧游标必须失效。验证活动与归档副本并存、目录换成符号链接、截断、并发读取不同会话和进程重启后的行为。

## 模块边界与兼容性

- [CodexRollouts](../../app/worker/agents/codex/rollout.py) 负责定位。增加仅供历史读取使用的打开入口，接收会话 ID 和游标中的文件身份（首读为空），在上下文中提供候选路径和打开的二进制文件，并提供按会话 ID、已验证身份和路径登记的操作。已有工作目录和用量查询仍按原方式定位。
- 每个读取器只在内存中保留有限数量的活动文件路径，按会话和已验证的文件身份区分，支持并发读取。首次读取、未命中、路径消失或重启后，仍按[原有顺序和遍历上限](flow-conversation-api.md#L372-L379)查找。归档路径不复用，避免遮蔽新出现的活动副本。
- 命中时直接[逐级安全打开](../../app/worker/agents/history_file.py#L136-L152)，无需遍历其他目录。此时即使目录总量增长或出现另一同名会话副本，仍按游标指向的活动文件续读。权限、链接和文件类型错误照常报错。CodexHistory 仍逐次校验元数据、文件身份、长度和行边界，验证通过后才让定位器记住路径。保持原有并发限制、扫描预算和错误码。
- Controller 和调用方继续使用原有 HistoryQuery、HistoryPage 和游标。无需迁移，不保存正文或打开的文件描述符。实现时在 [Worker 存储说明](../architecture/worker-storage.md#L131)补充路径的生命周期，控制台操作流程不变。

## 取舍

每页重新查找最简单，但目录越大，重复遍历的代价越高。把路径写入游标会让调用方携带 Worker 本地目录信息，且需要兼容旧游标。持久化索引会引入重启和归档后的同步工作。选择有界的进程内复用，代价是冷读和淘汰后的首次续读仍需遍历。
