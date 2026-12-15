# 首轮 VCS 指引与方案审批

**目标**：让 agent 先判断本轮获准做什么。避免重演 #325 中从状态栏展示扩大到 Worker 协议、Controller 和前端后，仍按小改动直接实施的情况。保留现有交付核验和工具互斥规则。

## 1. 初始方案

### 验收演示

在要求非小改动先审批的仓库中，向 Worker 提供功能目标和指定分支。以下为拟议的调用示例。

```python
from app.worker.workspace.prompts import build_initial_prompt
from app.worker.workspace.vcs import agent_guidance

prompt = build_initial_prompt("在状态栏显示用量", agent_guidance("feat/usage"))
```

预期首轮提示先要求核对仓库审批规则，再说明最终交付条件。给定分支名、要求提交、推送或开 PR 都不能证明用户批准了方案。

- 若只需改现有文案且仓库豁免审批，可直接实施并验证。若发现需要新增协议字段或跨组件修改，先停下并按新范围重新判断。原批准未覆盖的范围也要重新判断。
- 需要审批、用户尚未批准当前方案且未明确跳过审批时，只准备方案和文档内的演示，不写实现或可执行测试。仓库要求发布时，沿指定分支推送仅含方案的提交。
- 若需要等待且没有 PR，用 `flow.request_user_input(message=...)` 提交方案链接或正文、预期结果和待批准事项。此轮无实现提交甚至无提交也应一次完成，不触发补交代码的重试。若仓库要求 GitHub Draft PR，说明当前工具限制并提供固定提交链接供评审，不能声称已创建草稿。
- 若仓库允许普通 PR 承载方案草稿，可在推送后只用 `flow.open_pr(title=..., body=...)`，标题和正文标明仅含方案、等待明确批准。核验已推送的文档提交和回执后结束，开 PR 本身不授权实施。已有 PR 时直接推送方案到原分支并用暂停工具等待。
- 用户明确批准当前方案或明确跳过审批后，继续原分支。已有 PR 时向同一 PR 推送，通过修订校验，不再开 PR。没有 PR 时按正常交付要求测试、推送并开 PR。

### 跨模块接口和行为

Worker 在首轮、无 PR 续轮和纠错提示中统一说明阶段限制，给提交及测试要求加上适用条件。纠错时保留已成功的结束动作，修复输出错误无需改选工具。保留原有基线、远端及回执检查。

沿用 [Worker 与控制端职责](../architecture/components.md) 和[首次交付流程](../feature-walkthroughs/first-delivery.md)，实施时在后者补充审批示例。Worker 根据成功的 MCP 调用区分暂停与交付，控制端沿用现有互斥检查。无需新增协议字段、数据库状态或 GitHub 权限。

回归测试检查实际组装的提示和纠错指引，并通过执行器验证无提交暂停、仅文档 PR、已批准实施、小改动直接交付和原 PR 续作。负例覆盖仅在输出 JSON 填写待审批但未调用工具，以及交付缺少推送或回执的情况。两者都不能通过完成校验。

### 未采用的方案

- 只改规则段会留下 VCS 指引和纠错提示中的无条件推送要求。
- 从分支名、PR 状态或任务关键词推断批准，无法判断用户批准的范围是否覆盖后来发现的协议变更。
- 同轮调用两个结束工具会产生冲突。新增原生 Draft PR 支持需要扩展 GitHub 交付链路，本次沿用现有工具，接受暂停时可能只有方案提交链接的限制。

## 2. 方案变更记录

### [001] 仅修改提示词，允许无 PR 结束本轮（待批准）

本修订替代初始方案中的实施范围和测试计划。只改首轮、无 PR 续轮共用的规则、VCS 指引和纠错提示。不改执行器、完成校验、工具、测试文件或使用文档。用现有测试和实际渲染的提示核对以下场景。

#### 验收演示

沿用上面的 `build_initial_prompt` 示例，分别传入以下任务正文。

- “在状态栏显示用量”：先读仓库流程。若需要审批，只准备方案，按仓库要求交付方案并等待明确批准。发现要扩展协议时重新判断范围。批准后沿原分支继续，已有 PR 就复用。
- “按约定更新报表”：若查不到约定且无法确定报表口径，向用户澄清，不为结束本轮制造提交。
- “调查延迟并画时序图”：交付调查结论和图表即可，除非任务要求将其纳入版本库。
- “修正拼写”：若仓库允许直接改，按仓库流程交付。

#### 拟采用的 VCS guidance

直接替换 `app/worker/workspace/vcs.py` 中 `agent_guidance()` 生成的文本，同时移除 `prompts.py` 中重复要求改代码、提交和开 PR 的 `_HARD_CONSTRAINTS`。由 `build_initial_prompt()` 在目标信息前统一说明适用范围。以下为首轮渲染示例。

```text
# VCS guidance
Follow the applicable repository instructions and tool descriptions.
Delivery details apply only when the current phase calls for repository changes.
They do not authorize implementation or override approval requirements.

For delivery, use the repository's native workflow from the current checkout.
Target branch or bookmark: feat/usage
Remote: origin
```

分支和远端来自任务参数。无 PR 续轮沿用相同的通用规则，`executor.py` 中的续轮文案只提供已有目标和保留工作区的要求，替换上例最后三行。

```text
Preserve existing work. For delivery, reuse the existing branch or bookmark: feat/usage
```

同步修改 `build_initial_correction_prompt()`，删除无条件要求测试和推送的措辞。保留原有基线、远端和已成功的结束动作。核对最终拼接结果，确保任何段落都不会因指定了交付目标而要求本轮必须修改、提交或推送。

#### 兼容性与取舍

首轮直接返回 JSON 会因缺少结束工具而重试。沿用现有暂停工具可以无提交结束作业，代价是 Flow 仍显示待处理。提示词不规定工具选择、调用参数或回复措辞。若要让控制端区分“调查已完成”和“等待输入”，需另行修改完成协议，超出本次范围。
