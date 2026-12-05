# 将 coding 和 revision 合并为一轮编码任务

状态：待审阅。目标是让每次派给 coding agent 的指令对应一个 `CODING` 作业、一份 `CodingTask` 和一份终态结果。轮次沿用现有 job ID，同一 attempt 可以跨多轮复用工作区和会话。工作区初始化、Judge 判定和归档各有自己的作业边界。设计背景见[修订循环调查](../architecture/review-loop.md)。

## 1. Initial plan

### 验收 demo 与预期结果

以第四轮为例。前提是 Flow 已有关联的开放 PR，工作区仍绑定在当前 attempt，且上一轮已结束。下面使用控制台现有的服务调用演示提案行为，供审阅时对照。

```python
from uuid import uuid4

service.append_agent_task(flow_id, "把重试次数改成可配置", str(uuid4()), [])
```

目前这次调用会创建空反馈批次并排入一个 `REVISION` 作业。按提案，作业列表会新增一个 `CODING`，其中包含本轮指令及已有 PR 的交付目标。提交核验通过后，用户在同一 Flow 看到本轮摘要，原 PR 的分支指向新提交。[控制台调用](../../app/controler/console/api.py) · [当前入队逻辑](../../app/controler/workflow/service.py)


在同一个 Flow 里依次执行以下操作。每一步都能通过独立的 job ID 查到本轮指令、会话和结果。

| 本轮输入 | 可观察结果 |
|---|---|
| 首次要求实现功能，agent 请求补充需求 | 首轮结束，Flow 等待用户输入。 |
| 用户给出缺少的信息 | 第二轮沿用工作区和可用会话，创建 PR，并登记一次交付。 |
| 审查者在 PR 上问「为什么重试三次？」 | 第三轮回复对应版本的问题，分支提交保持原值。 |
| 用户在 Flow 网页要求「把次数改成可配置」 | 第四轮更新同一个 PR，摘要回到 Flow；若代码已满足要求，记录核验过的无变更结果。 |

如果第三轮运行期间审查者编辑了问题，旧轮结果只能确认已派发的版本，新版本继续等待处理。若任一回执在控制器重启后重放，已登记的交付和已发布的回复各只出现一次。评审流程的现有观察入口见[操作示例](../feature-walkthroughs/review.md)。

### 跨模块接口与行为

以下是拟议的协议字段草图，省略各动作专属证据的内部字段。派发和收件都沿用作业信封中的 job ID。

```text
control → worker   CodingTask(kind="coding", flow_id, attempt_id, instruction,
                             repo, branch, session, allowed_actions, delivery, feedback)
worker → control   CodingResult(kind="coding", session, invocations, summary,
                               outcome, evidence, feedback_results)
```

control 决定本轮允许的动作，并在涉及已有 PR 或评审时附上目标和反馈版本。worker 回报实际动作与证据；control 按派发约束核验，再更新交付和反馈。会话标识用于续接，反馈版本用于确认本轮可以消费的意见。[修订循环调查](../architecture/review-loop.md)

#### 切换顺序

1. **先定派发与回执协议。** 统一任务携带本轮指令、attempt、仓库和分支、可用会话及允许的完成动作。更新 PR 必须带交付目标，处理评审意见必须带批次和冻结的版本引用。统一结果声明实际动作及对应证据，例如创建 PR 的工具回执、改码的提交与远端核验结果、回答问题的正文与工作区核验结果。接收端先支持新格式，继续按原始格式校验旧回执的摘要。[协议](../../app/contracts/protocol.py)
2. **打通 worker 与 control 的收件路径。** worker 从同一入口绑定工作区、建立或续接会话、执行和记录结果。本轮授权决定开放哪些工具以及如何验收。输出纠正和允许的会话回退留在同一 job 内；执行状态不明时沿用现有恢复约束。control 对照原派发核验结果，再更新交付、处理反馈或进入等待。[执行器](../../app/worker/execution/executor.py) · [结果处理](../../app/controler/workflow/results.py)
3. **将所有新轮次切到同一个入队入口。** 首次编码、等待后的续接、网页追加、评审判定、CI 修复及失败后的重试都产生 `CODING` 作业。批次只在需要追踪评审反馈时关联。移除网页追加的空批次之前，先让现有作业记录负责在途互斥和重启恢复，保证用户消息只被认领一次。[网页入口](../../app/controler/workflow/service.py) · [评审入口](../../app/controler/review/triage.py) · [CI 入口](../../app/controler/reconciliation/ci.py)
4. **完成切换并收尾。** 仅向支持新协议的 worker 派发新格式；升级前已派发的任务可按原格式结束并入账。在途旧作业清空后，移除创建和派发 revision 的路径，保留读历史记录所需的解码。同步更新控制台活动、统计和评审流程说明，确保历史轮次仍可查看。[派发协调](../../app/controler/workflow/coordinator.py) · [结果持久化](../../app/persistence/results.py)

### 备选方案与取舍

此前考虑过只提取公共输入字段。这能减少字段重复，但仍需维护两条入队和执行路径。完整合并的代价是显式描述每一轮允许的动作及所需证据，也使首次交付、网页追加和评审答复可以共享同一轮次生命周期。

## 2. PR change timeline

<!-- 后续实质性设计修订按时间顺序追加。 -->

### 001 · 收敛 CodingTask 的字段与会话边界

本次修订细化初版的跨模块接口。轮次标识、正文类型和会话边界已确认；答复遇到 PR 新提交时的处理见下方建议。

| 归属 | 派发约定 |
|---|---|
| 作业信封 | 一轮使用现有 `job_id`，界面无需显示轮次序号。控制器可用 job 关联评审批次及冻结的反馈版本。 |
| `CodingTask` | 沿用现有编码输入，包括 `previous_head_sha`。增加 `purpose: code \| answer` 和可空的 `pr_number`。原 revise 映射为 code 并指定已有 PR；原 answer 映射为 answer 并指定所答 PR。 |
| `task_content: str` | 控制器在载荷外组织原任务、本轮请求、反馈正文、PR 上下文、上轮摘要和重试说明，然后一次性渲染或序列化为字符串。worker 直接消费该文本。协议中省去独立的 `feedback`、`context`、`previous_summary`、`retry_status` 和本轮指令字段。结果中的反馈引用仍按控制器冻结的版本核验。 |
| attempt | 同一 attempt 绑定同一 agent 会话。成功续接仍属原 attempt；已绑定的会话必须被替换时，另开 attempt。新协议的任务和回执均省去 `session_generation`。原 attempt 的迟到结果按原作业及派发绑定处理。 |

**恢复行为。** 旧 worker 用 `retry_status` 的存在同时选择恢复策略。迁移时须把文字说明与执行行为解耦：控制器根据失败作业和 attempt 的绑定发起恢复，worker 从明确的恢复派发状态获知应保留未完成的工作并续接原会话。具体如何传递该状态留待接口设计；worker 无需解析正文来决定是否同步工作区。[原有执行分支](../../app/worker/execution/executor.py)

**关于答复的提交版本（建议）。** `expected_head_sha` 表示派发时控制器观察到的 PR head。比较它只能说明期间 PR 指向的提交是否改变。建议从 worker 载荷移除此字段；控制器保留观察值，以便将针对特定代码版本的答复关联到该版本。对普通答复，单凭 head 变化就暂停会误拦无关提交；涉及自动解决评审线程时仍需核对反馈版本及答复适用的代码。改码结果以 worker 实际获取的基线和最终远端提交核验，`previous_head_sha` 继续用于识别上次交付及保护本地工作。[现有答复与改码核验](../../app/controler/workflow/revisions.py)

### 002 · 确认移除 expected_head_sha

统一协议移除 `expected_head_sha`，普通答复取消「PR head 必须与派发时相同」的验收条件。更新 PR 仍以 worker 本轮实际获取的基线和最终远端提交核验；`previous_head_sha` 继续表示上次登记的交付。旧协议回执按原有规则解码。

### 003 · 同一 attempt 的后续轮次沿用本地工作区

本条取代修订 001 中通过恢复派发状态选择工作区准备方式的建议。工作区在 attempt 开始时准备一次；绑定仍有效时，后续编码、答复和失败重试都从该工作区的现状继续，保留未提交修改及未推送提交。已有会话按 attempt 绑定续接。这两项行为无需重试标记，重试说明作为普通文本进入 `task_content`。

例如，本地分支停在 A，同事已将远端推进到 B。下一轮更新 PR 时，worker 可以只读记录远端的 B 供交付核验，本地仍从 A 和现有修改开始。agent 在交付时整合远端更新，普通推送成功后再核验结果；远端基线不能被当成本地起点写进提示词。

### 004 · 通过 task_content 告知重试背景，由 agent 决定如何同步

同一 attempt 内重试时，control 将已知的失败阶段、原因和本轮请求写入 `task_content`。例如：「上次修改已提交，推送因远端分支有新提交被拒绝。请检查原工作区和远端分支，保留双方工作后完成交付。」若上次只知道执行中断，正文就只陈述中断，提交和推送状态由 agent 核实。

worker 从绑定的工作区和会话启动本轮。agent 检查现场后决定是否拉取、何时整合远端提交；如果上次推送已经成功，可以直接核对现有交付。worker 按本轮目的核验结果，涉及代码交付时仍检查目标分支、远端提交和工作区状态。
