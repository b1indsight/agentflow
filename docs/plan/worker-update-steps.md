# Codex 本地任务清单 `update_steps`

**目标**　让 Codex 在多步编码任务中直接调用 Worker 本地函数 `update_steps`。Worker 通过 App Server 的 `dynamicTools` 注册它，在当前编码分配内维护一份有序清单，立即返回进度。只要当前执行仍有效，更新就不依赖控制端连接。

本次仅支持 Codex。现有 `flow` MCP 工具、其他 Agent、调度与交付规则保持原样。清单不写入检出目录，不新增控制端存储、控制台面板或跨分配恢复。

## 方案

### 验收示例

启动一次新的 Codex 编码分配。用[现有 App Server 测试替身](../../tests/test_codex_app_server.py)核对初始化时开启了实验能力，`thread/start` 声明了独立函数 `update_steps`。收到 `turn/start` 的成功响应后，替身用实际线程和回合 ID 发起下面的请求。示例用固定 ID 便于对照。

```json
{
  "id": 41,
  "method": "item/tool/call",
  "params": {
    "threadId": "019a0000-0000-7000-8000-000000000001",
    "turnId": "t",
    "callId": "call_1",
    "tool": "update_steps",
    "arguments": {
      "steps": [
        {"title": "Reproduce the failure", "status": "in_progress"},
        {"title": "Fix the parser", "status": "pending"},
        {"title": "Verify the fix", "status": "pending"}
      ]
    }
  }
}
```

当前驱动会把该请求当成意外的服务端请求并终止执行。预期 Worker 在同一条 stdio 连接上按请求的 `id` 返回以下结果，继续等待当轮的最终答复。

```json
{
  "id": 41,
  "result": {
    "success": true,
    "contentItems": [
      {"type": "inputText", "text": "{\"changed\":true,\"done\":0,\"total\":3}"}
    ]
  }
}
```

第二次请求使用新的 `id` 和 `callId`，提交下列完整参数。在一次调用中完成第一步、开始第二步，并保留第三步。

```json
{
  "steps": [
    {"title": "Reproduce the failure", "status": "done"},
    {"title": "Fix the parser", "status": "in_progress"},
    {"title": "Verify the fix", "status": "pending"}
  ]
}
```

- 预期结果为 `{"changed":true,"done":1,"total":3}`。随后提交非法状态应得到 `success: false` 和简短错误，原清单不变。重新发送第二份清单返回 `changed: false`。
- 同一分配的纠错回合重发第二份清单仍然返回 `changed: false`。换一个编码分配，即使恢复了同一线程，首次发送它也应返回 `changed: true`。另发 `{"steps":[]}` 撤销清单，完成数和总数均为零。
- 更新不产生 MCP 或控制端工具请求。替身照常发出最终答复和 `turn/completed`，调用者应收到原答复，整个回合只提交一次。原有命令审批请求仍然被拒绝。

### 接口与职责

**清单由当前编码分配持有。** [执行器](../../app/worker/execution/executor.py)只为 Codex 的 `purpose="code"` 分配创建清单，在[临时执行上下文](../../app/domain/models.py)中提供可选的 `update_steps` 调用能力。它与一次分配同寿命，纠错和凭据刷新沿用同一份，结束或取消时释放。执行器负责检查当前分配和交付状态，`open_pr` 成功后拒绝继续更新。仅回答和推理任务不授予该能力。

| 接口 | 约定 |
| --- | --- |
| `update_steps(steps: list[Step])` | 必须提交完整数组。每项仅含非空白标题 `title` 和 `status`，状态为 `pending`、`in_progress`、`done`、`skipped` 或 `failed`。拒绝额外字段。 |
| `StepUpdateResult` | 返回 `changed: bool`、`done: int`、`total: int`。按顺序比较标题和状态。只有 `done` 计入完成数，跳过和失败仍计入总数。 |

清单初值为空。用同一份输入契约生成工具的 `inputSchema` 并校验调用参数。整份校验通过后一次替换，未列出的步骤随之移除。工具描述引导 Agent 在多步工作开始、切换步骤或调整计划时发送短标题和完整清单，简单任务可省略。允许空数组明确撤销，区别于 [agy 1.6.4 的空数组拒绝记录](https://github.com/google-antigravity/antigravity-cli/issues/2846)。

**Codex 驱动负责协议。** 根据 [App Server 动态工具协议](https://learn.chatgpt.com/docs/app-server#dynamic-tool-calls-experimental)，[驱动](../../app/worker/agents/codex/__init__.py)在获授权的执行中设置 `initialize.params.capabilities.experimentalApi=true`。创建线程时在 `thread/start.params.dynamicTools` 中声明 `type="function"`、`name="update_steps"`、`description` 和 `inputSchema`。保留现有内置工具和 MCP 配置。

[App Server 客户端](../../app/worker/agents/codex/app_server.py)区分服务端请求和对本端请求的回复。只处理当前线程、当前活动回合内无命名空间的 `item/tool/call` → `update_steps`，并逐次核对执行能力。用请求 `id` 对应回复，`callId` 用于标识工具调用。回复不推进本端请求序号，不替代最终答复。参数错误或能力失效返回 `success: false` 和文本错误，不回显敏感输入。其他服务端请求、未知工具和错配身份沿用协议拒绝路径，不能触发清单写入。保留现有提交回合后禁止自动重试的规则。

**恢复线程只恢复工具定义。** Codex 将动态工具定义保存在会话元数据中。按 0.178.0 的协议，`thread/resume` 不传 `dynamicTools`。恢复时即使定义仍可见，也必须以当前分配的权限为准。旧线程若从未注册工具，继续正常执行，不新建线程来补注册。实验接口存在版本差异，若启动时明确拒绝注册，沿用现有启动失败处理，不隐式改走 MCP。

[历史转换器](../../app/worker/agents/codex/converter.py)已识别 `dynamicToolCall`。工具调用和结果可随原有会话历史脱敏、同步，标题只写可公开的任务描述。历史事件不再次执行更新。实施时在[组件说明](../architecture/components.md)补充协议与状态边界，在[首次交付](../feature-walkthroughs/first-delivery.md)补充调用和恢复示例，链接上述验收用例。

### 方案取舍

- `dynamicTools` 让 Codex 直接调用本地函数。通过 `flow` MCP 注册可以兼容更多后端，但需经过本地 HTTP 服务。本次接受实验协议的版本约束，只接入 Codex。
- 参考 [Antigravity 的整表调用记录](https://github.com/michael-denyer/pstack-claude/issues/574)，每次提交完整有序清单。这样一次调用即可重排、插入、删除或同时修改多行，无需稳定行 ID。代价是单行变化也要重发其他行，长清单会消耗更多输入输出空间。
