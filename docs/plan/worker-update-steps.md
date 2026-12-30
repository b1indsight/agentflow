# Worker 本地任务清单 `update_steps`

**目标**　编码 Agent 通过当前 Worker 的 `flow` MCP 服务维护一份有序的多步任务清单。Agent 可以改计划、报告进度或撤销清单，每次调用立即得到本地确认。即使控制端暂时不可达，只要这次执行的 MCP 服务仍在运行，更新也能完成。

本次只增加一个工具。清单不参与调度、验收或 PR 交付，不写入检出目录，不新增控制台面板、控制端存储或跨轮恢复。

## 方案

### 验收示例

在一次编码分配中，用已携带该分配 Bearer 的异步客户端访问 Worker 的 `/mcp`。让测试中的控制端调用方在收到任何请求时立即报错。当前调用 `update_steps` 会得到未知工具错误。预期首轮编码和已有 PR 的修订都能列出并调用它。

```python
async def update(steps):
    response = await client.post("/mcp", json={
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {"name": "update_steps", "arguments": {"steps": steps}},
    })
    return response.json()

first = [
    {"title": "Reproduce the failure", "status": "in_progress"},
    {"title": "Verify the fix", "status": "pending"},
]
second = [
    {"title": "Reproduce the failure", "status": "done"},
    {"title": "Fix the parser", "status": "in_progress"},
    {"title": "Verify the fix", "status": "pending"},
]
assert (await update(first))["result"]["structuredContent"] == {
    "changed": True, "done": 0, "total": 2,
}
assert (await update(second))["result"]["structuredContent"] == {
    "changed": True, "done": 1, "total": 3,
}
assert (await update([{"title": "Verify", "status": "unknown"}]))["error"]["code"] == -32602
assert (await update(second))["result"]["structuredContent"]["changed"] is False
assert (await update([]))["result"]["structuredContent"] == {
    "changed": True, "done": 0, "total": 0,
}
```

- 第二次调用插入一步，整份清单变为三项。非法更新被拒绝，重发第二份清单仍返回未变化。清空表示撤销计划，不能把未完成的工作算作已完成。
- 在清空前进入同一分配的纠错回合，重发 `second` 应返回未变化。换成另一个分配，即使复用了同一个 Agent 会话，首次提交该清单也应返回有变化。取消执行后旧端点随服务关闭。
- 仅回答的回合不列出工具，直接调用返回 `-32602`。未认证的请求仍返回 HTTP 401。以上更新均不调用控制端，不产生交付回执。

### 接口与职责

| 边界 | 约定 |
| --- | --- |
| Agent → Worker MCP | `update_steps(steps: list[Step])` 必须提供完整数组。每项只有非空白标题 `title` 和 `status`，状态取 `pending`、`in_progress`、`done`、`skipped`、`failed`。拒绝额外字段，包括调用方自选的任务或会话 ID。 |
| Worker MCP → Agent | `structuredContent` 返回 `changed: bool`、`done: int`、`total: int`，文本内容为同一结果的 JSON。按顺序比较标题和状态。只有 `done` 计入完成数，跳过和失败仍计入总数。 |
| Worker MCP → 控制端 | 无新增调用、消息或回执。现有 Agent 历史可能像记录其他工具一样记录参数和结果，仍沿用原有脱敏和同步规则。标题只写可公开的任务描述。 |

[工具目录](../../app/contracts/protocol/tools.py) 统一声明名称、输入模型、描述和可见范围。扩展 `ToolSpec.model` 可接受的输入类型，让 `UpdateSteps` 随编码工具列出，保持 `LiveQuery` 和远程请求类型不变。[Codex 允许列表](../../app/worker/agents/codex/__init__.py) 继续从同一目录生成。工具描述引导 Agent 在多步任务开始、进度变化和调整计划时提交完整清单，简单任务可省略。无需解析各后端的原生计划事件。

[WorkerMCP](../../app/worker/execution/mcp.py) 负责本地绑定和清单状态。若当前分配允许 `update_steps`，服务启动时必须将它绑定到本地处理器，缺失或错绑时拒绝启动，避免默认转发到 `live_call`。复用现有鉴权、参数校验和完成检查，`open_pr` 成功后拒绝继续更新。对整份输入校验成功后一次替换，按服务处理顺序以最后一份有效清单为准。

[执行器](../../app/worker/execution/executor.py) 现有的 MCP 实例生命周期就是清单的生命周期。初值为空，只保留最新一份，执行结束或取消后释放。没有清单时照常完成任务。无需迁移历史记录或变更已有工具协议。

实施时在[组件说明](../architecture/components.md)补充本地工具与远程工具的分发边界，在[首次交付](../feature-walkthroughs/first-delivery.md)补充调用示例，并链接[Worker MCP 测试](../../tests/test_worker_tools.py)中的验收用例。

### 方案取舍

- 现有后端的原生计划事件各不相同。只监听这些事件无法给编码 Agent 提供统一可调用的 `update_steps`。选择本地 MCP 工具后，清单进度取决于 Agent 主动更新。
- 写入 `task.md` 或把更新转发给控制端都能延长清单的保存时间，但前者需要管理工作区文件，后者引入网络依赖。分配内存储能保持调用独立，代价是 Worker 重启后无法恢复清单。
