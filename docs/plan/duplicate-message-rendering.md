# 会话中每个回复字段只显示一次

按字段决定[会话](../feature-walkthroughs/conversation.md)里显示的内容。现在「待处理」和「给你的结果」都拼接了回复与摘要，助手历史又显示了一次摘要。

| 位置                                                      | 显示内容                                                                                   |
| --------------------------------------------------------- | ------------------------------------------------------------------------------------------ |
| [待处理](../../app/controler/workflow/results.py)         | 只显示 `finish.message`。即使助手历史还没同步，也能读到回复。                              |
| [助手历史](../../app/persistence/activity.py)             | 只显示 `summary`。若与同一份输出里的 `finish.message` 完全相同，跳过这条摘要，不留空消息。 |
| [给你的结果](../../app/controler/events/notifications.py) | 编码结果已发布时只保留投递提示。失败原因和 PR 评审通知照常显示。                           |

## 验收示例

沿用[结果通知流程](result-notifications-and-flow-wakeup.md)，让 Agent 返回以下内容。

```json
{
  "summary": "共 7 行",
  "addressed": [],
  "deferred": [],
  "input_request": null,
  "finish": { "message": "请核对报告", "notify": ["user:alice"] }
}
```

alice 看到一次「请核对报告」、一次「共 7 行」和一条投递提示。把摘要改成「请核对报告」后，正文只出现一次。下一轮即使回答相同也独立显示。

只调整控制台展示，保留[原始记录](../architecture/flow-ledger.md)和发给其他 Flow 的完整内容。旧记录缺少结构化字段时原样展示。只比较同一份输出的两个完整字段，避免误删其他轮次的回复。无需跨消息配对、新增接口字段或修改前端缓存。
