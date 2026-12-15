# 将 coding 和 revision 合并为一轮编码任务

状态：已按确认方案实现，待合并。目标是让每次派给 coding agent 的指令对应一个 `CODING` 作业、一份 `CodingTask` 和一份终态结果。轮次沿用现有 job ID，同一 attempt 可以跨多轮复用工作区和会话。工作区初始化、Judge 判定和归档各有自己的作业边界。设计背景见[修订循环调查](../architecture/review-loop.md)。

## 当前实施计划

升级从所有 Flow 均已归档的状态开始。control 与 worker 切换到同一版协议后再接收新任务。已归档记录保留供历史查询。旧 coding 和 revision 回执不参与终态解码和重放。

首次编码、等待后的继续、网页追加、评审回答、CI 修复和失败重派均创建新的 `CODING` job。一次 job 可以在绑定的会话中补正一次，并只提交一份终态回执。以下按实施依赖排序；后文的初稿和修订记录保留设计演变。

| 阶段 | 涉及范围与主要改动 | 完成条件 |
|---|---|---|
| 1. 定义统一契约 | 在 [protocol.py](../../app/contracts/protocol.py)、[结果模型](../../app/contracts/result_models.py)和[作业模型](../../app/domain/jobs.py)定义统一任务及结果。任务用 `purpose`、可空的 `pr_number` 和字符串 `task_content` 表达本轮要求。统一结果按信封的 job 与派发绑定解码。 | 新协议能识别编码、工作区初始化和归档结果，并核验新回执摘要。 |
| 2. 准备持久化与恢复 | 在 [attempt](../../app/domain/attempts.py)、[存储结构](../../app/persistence/schema.py)、[派发](../../app/persistence/assignments.py)、[结果收件箱](../../app/persistence/results.py)和[评审存储](../../app/persistence/reviews.py)落实 attempt 的会话与 VCS 绑定、job 与冻结反馈的关联。将等待用户回复的状态与 PR 交付状态分别记录。工具账本支持按有效 job/派发找到唯一匹配的成功回执。 | 已有开放 PR 等待期间仍可定位原 PR 和分支；重启后可恢复等待、查回工具回执和冻结的评论版本。迟到回执不能更新新的 attempt。 |
| 3. 合并 worker 执行入口 | 在[执行器](../../app/worker/execution/executor.py)、[提示词](../../app/worker/execution/prompts.py)、[VCS 核验](../../app/worker/execution/vcs.py)、[完成工具](../../app/worker/transport/mcp.py)及 [worker 本地状态](../../app/worker/state/execution.py)收敛 start/resume、工具授权、结构化输出和验收。attempt 准备一次工作区，后续轮次沿用现场；更新已有分支时记录轮首远端基线。可补正的失败由原会话再处理一次。 | 只读回答、无变更交付、正常推送、已推送但输出缺字段均按对应证据验收；补正失败返回最终错误。换会话另开 attempt，调用明细留在 worker 数据库。 |
| 4. 接通 control 收件与后续动作 | 合并[首次交付收件](../../app/controler/workflow/initial.py)、[修订收件](../../app/controler/workflow/revisions.py)在[结果处理](../../app/controler/workflow/results.py)中的入口；更新[工具授权](../../app/controler/workers/flow/service.py)及[重新打开交付](../../app/controler/workflow/lifecycle.py)的核验。用 job 查工具账本和反馈版本；按回执动作登记 PR、等待、更新分支或回复意见。 | 每轮均审核；随交付附带问题只展示，调用等待工具才进入等待。对已有 PR 等待后继续使用原交付。回执重放不会重复建 PR、发回复或请求复审。 |
| 5. 切换所有新作业的生产入口 | 在 [attempt 入队](../../app/controler/workflow/attempts.py)、[网页追加及重试](../../app/controler/workflow/service.py)、[派发协调](../../app/controler/workflow/coordinator.py)、[评审判定](../../app/controler/review/triage.py)和 [CI 对账](../../app/controler/reconciliation/ci.py)统一生成 `CodingTask`。同步调整反馈对账、作业状态准入和取消/重启时的识别条件。纯网页追加由 job 承担互斥和恢复，有评审意见的 job 继续冻结版本。 | 各入口只新增 `CODING`；忙时追加的消息最终只认领一次。用户答复后在原 attempt 和会话中产生新 job。 |
| 6. 清理旧派发，核对用户可见结果 | 切换时一并移除旧 revision 生产与派发分支。核对 [Flow 活动](../../app/persistence/activity.py)、控制台作业和会话来源、[指标](../../app/telemetry/metrics.py)以及依赖旧作业种类的查询。按需更新[评审架构](../architecture/review-loop.md)和[操作示例](../feature-walkthroughs/review.md)。 | 已归档作业与新轮次均可查看，统计无漏计或重复。 |

**实施验收。** 先用[协议用例](../../tests/test_protocol.py)和[回执恢复用例](../../tests/test_result_recovery.py)验证统一格式及升级后新任务的回执重放，再用 [worker 用例](../../tests/test_worker_executor.py)覆盖工作区保留、会话绑定及一次补正。端到端串起「首次等待 → 回复后建 PR → 回答评审 → 已有 PR 再等待 → 回复后更新原 PR」。另覆盖三条容易回归的路径：编辑评论后旧答复只认领原版本，网页追加或 CI 修复不产生额外评论，重放已完成的工具调用不会重复产生外部动作。相关现有入口见[修订交付](../../tests/test_revision_delivery.py)、[CI 修复](../../tests/test_ci_revision.py)和[控制台 API](../../tests/test_console_api.py)。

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

### 005 · 统一返回对象（字段取舍与待审草案）

统一的编码结果移除 `kind`、`previous_session_id`、`session_generation`、顶层 `mode` 和 `clean_worktree`。同一 attempt 用派发绑定核对返回的 `session_id`。对于需要干净工作区的交付，worker 检查通过才返回成功。旧协议用 `kind` 解码编码、初始化和归档等结果；新收件端应按作业绑定选择结果类型，并保留旧回执解码与原摘要校验。[协议与回执](../../app/contracts/protocol.py)

**拟议的两层接口。** agent 提供一份结构化输出，worker 解析后将其作为 `output` 随执行结果发送。以下是字段草图，方括号表示条件字段。

```text
agent → worker    output: summary, addressed[], deferred[], needs_clarification[]
worker → control  envelope: job_id, assignment_token
                  result: session_id, exit_code, output?, failure_stage?, failure_detail?,
                          workspace_diff?, branch?, commit_sha?, remote_sha?, pushed,
                          [baseline_sha], [delivery_receipt | input_request]
```

- 首次编码、网页追加、评审回答共用 `summary`。没有对应事项时三个列表为空。每项 `addressed` 带 item_id、version、comment_id、note，每项 `deferred` 带同样的身份字段和 reason。control 用 job 找到派发时冻结的反馈，校验归属、版本与重复项；建议省去回传的 `feedback_refs`。旧 coding 的成功输出只有摘要和后端，读取时可补空列表；旧 revision 的三个列表继续按原义读取。旧 `last_message` 留作原始执行记录，成功路径消费解析后的 `output`，解析失败记录失败原因。
- `needs_clarification` 是随摘要交付的问题列表。`input_request` 是等待输入工具产生的请求文本，会触发 Flow 进入等待。例如已处理一条评审意见，同时询问另一条意见的适用范围，可以随正常答复返回问题列表；必须先取得用户决定才能继续时，使用等待输入工具。同一回执中等待输入与创建 PR 互斥。
- `job_id` 已在信封内。control 从 job 取得 flow_id、attempt_id 及可选的反馈批次。若为诊断同时携带这些 ID，必须与派发快照一致。建议只回传一份 job_id，普通编码无需 batch_id。
- `pushed` 仅作标志。交付仍以目标分支与经核验的提交为准；无新提交也可能完成一轮。建议 PR 交付只回传 `delivery_receipt`（prepared 或 opened），control 按 job 及有效派发绑定找到唯一匹配的已持久化 open_pr 调用，核对回执及交付版本。匹配缺失或有歧义时不能据此登记交付。工具账本内部继续用 call_id 处理重复调用。[现有回执核验](../../app/controler/workflow/initial.py)
- **VCS 归属（建议）。** 现有协议由 agent 声明 git 或 jj，worker 据此核验。建议在 attempt 首次确定并验证所用后端后绑定它；首次确定前仍需传递选择，后续轮次可由派发绑定读取。草图中的通用输出省略后端字段以此为前提。旧记录没有绑定时仍需接受并验证旧输出中的后端。
- **调用记录（待审）。** 旧 `invocations` 逐次记录 resume/fallback、会话、退出码、失败原因及凭据过期后的续接。旧控制器据此核验会话替换、恢复过程，并结合 last_message 判断上次指令是否曾交给 agent。建议将明细留在 worker 执行日志；若 control 仍需决定是否重送原指令，失败回执需能区分确认未执行、已经执行和状态未知。回执丢失或缺少日志时保留未知状态。[旧收件校验](../../app/controler/workflow/revisions.py) · [重试派发](../../app/controler/workflow/service.py)
- **远端基线（待审）。** 若 control 要独立核验本次交付保留了本轮开始时的远端历史，需取得当时观察的 SHA。建议只在更新已有分支时携带 `baseline_sha`，或引用按 job 保存的同一次观察值；只读回答无需该字段。此前确认的 `previous_head_sha` 表示上次登记的交付，两轮之间可能有外部推送。[远端核验](../../app/controler/workflow/revisions.py)

### 006 · 精简轮次回执，统一用户问题

本条更新修订 005 的结果字段。作业信封已有 `job_id` 和派发凭据。结果省去 `flow_id`、`attempt_id`、`batch_id`；实施时先用收件路径已加载的 job，若具体调用方确实要多查一次数据库，再考虑补回所需的 flow 或 attempt 标识。VCS 后端从 attempt 绑定读取，统一结果省去 `vcs_backend`。移除 `pushed`：需要判断交付是否已到远端时，核对目标分支以及非空的本地与远端 SHA。一轮开始前两者就可能相等，这些证据只说明最终状态。

保留 `summary`；用户需要决定的问题统一放在 `input_request`，移除 `needs_clarification`。附带问题可以随交付展示，触发等待仍由本轮有效的等待输入工具动作决定；收件端不能继续用“问题文本非空”推断 Flow 进入等待。兼容读取时，旧 revision 的问题列表可合并为一段文本，旧 coding 的等待输入结果保留等待语义。

**仍在讨论的证据。** 例如 job 认领评论 81 的第 2 版和评论 82 的第 1 版。control 已保存这份清单；旧结果用 `feedback_refs` 回传条目 ID 与版本。agent 在 `addressed` 说明已经如何处理 81，在 `deferred` 说明暂缓 82 的原因。二者用于按版本回复和决定哪些意见仍待处理。若省去 `feedback_refs`，仍需对照原派发清单核验逐项结果。

`open_pr_call_id` 是工具调用账本的查询键。正常收件与重新打开交付时，control 都用它找到实际调用，再核对 job 归属和已保存的响应。若改为按 job 定位唯一匹配的成功调用，两处都需采用新查法。[正常收件](../../app/controler/workflow/initial.py) · [重新打开](../../app/controler/workflow/lifecycle.py)

`invocations` 是 worker 在一个 job 中调用 agent 的记录。例如续接 S 收到会话不可用，随后启动 T 成功，旧结果会记录两次调用。控制器据此核验回退是否合法，也识别推送凭据过期后的同会话恢复；失败重派时还结合最后消息判断是否应再次附上原指令。[执行回执校验](../../app/controler/workflow/revisions.py) · [重派](../../app/controler/workflow/service.py)

`baseline_sha` 的例子：上次交付 A，另一位开发者已推到 B，本轮发现 B 已满足要求，交付仍为 B。与 A 对比会把同事的提交算作本轮新增；与轮首观察到的 B 对比才能正确报告无新提交。若交付变成 C，control 还用 B 核验 C 包含 B 的历史。只有需要这两种判断时才需保存这次观察；是否放在回执里取决于 control 能否从本轮记录取得同一观察值。[摘要与复审](../../app/controler/workflow/revisions.py) · [提交核验](../../app/controler/workflow/revisions.py#L413)

### 007 · 调用日志留在 worker，每轮结束都审核结果

统一回执移除 `invocations`。逐次调用的日志保存在 worker 本地数据库。control 根据 job 的派发绑定、终态回执及交付证据审核本轮结果；回执缺失时按执行情况未知处理。历史回执仍按原版本解码。

每轮结束都审核结果，包括无新提交的轮次。旧修订流程中的“请求复审”特指给 GitHub PR 加评审标签，并向已配置的 reviewer 发出评审请求；这项外部通知和本轮结果的审核是两件事。[通知条件](../../app/controler/workflow/revisions.py#L302) · [通知执行](../../app/controler/workflow/effects.py#L439)

现有 `baseline_sha` 由 worker 在启动改码 agent 前记录，值取自当时远端目标分支的提交。普通修订取本次 fetch 的提交，显式重试直接读取远端分支指向；只读答复跳过这一步。在统一方案中，每轮审核均可启动，独立核验交付是否保留轮首远端历史时才需要这个参照值。[读取远端](../../app/worker/execution/vcs.py#L441) · [写入回执](../../app/worker/execution/executor.py#L382)

### 008 · 暂时沿用现有 PR 评审通知

合并任务后，control 仍审核每一轮的结果。对于已有 PR 的评审修订，暂时沿用现有通知条件：本轮有评审反馈、反馈均已处理、没有待澄清问题，且已核验有新提交时，给 PR 加评审标签；配置了 reviewer 时，向其请求评审。判断是否有新提交时继续使用本轮开始时观察到的远端提交作为参照。通知策略的重新设计留待后续讨论。[通知条件](../../app/controler/workflow/revisions.py#L302) · [标签和 reviewer](../../app/controler/workflow/plans.py#L51)

### 009 · 确认返回字段，对照现有执行流程

**统一回执。** 信封携带 `job_id`、`assignment_token`。结果保留 `session_id`、`exit_code`、失败阶段与原因、可选的工作区变更统计，以及适用于本轮交付的 `branch`、`commit_sha`、`remote_sha`。更新已有分支时，worker 记录当时的远端 `baseline_sha` 供 control 核验；若 control 已按 job 持有同一次观察值，回执可省去重复字段。首次交付的 `delivery_receipt` 按 job 和派发绑定匹配唯一的成功工具调用，正常收件和重新打开交付均采用该查法。工具账本内部保留调用 ID。

agent 的业务输出保留 `summary`、`addressed`、`deferred`；可选的 `input_request` 统一承载用户问题。control 对照 job 冻结的反馈版本校验逐项结果，通过本轮实际完成的等待输入动作决定是否进入等待。原始 `last_message` 留作诊断，成功收件读取解析后的 `output`。结果省去 `kind`、`flow_id`、`attempt_id`、`batch_id`、`feedback_refs`、`vcs_backend`、`pushed`、`open_pr_call_id`、`needs_clarification`、`previous_session_id`、`session_generation`、`mode`、`invocations` 和 `clean_worktree`。修订 006 中关于额外数据库读取的例外继续适用。

| 阶段 | 现有 coding | 现有 revision | 统一轮次的处理 |
|---|---|---|---|
| 入队与派发 | 初始化成功或用户回复等待中的任务后入队，加载 attempt 的编码任务。 | 已有 PR 上的评审、网页追加或 CI 可触发。control 绑定 PR、冻结批次与指令；网页追加也会建空批次。 | 来源各自准备输入，共用编码入队和派发。只在有反馈时关联冻结版本；模型授权与凭据派发已共用。 |
| 准备工作区 | 首次准备 VCS、安装 skills；已有交付时准备续跑基线，遇到未发布提交且有原会话时可交由 agent 处理。 | 复用已安装的 skills。answer 记录本地提交；普通 revise 对齐远端，显式重试保留现场。 | attempt 准备一次，后续沿用工作区。control 把任务和重试背景放入正文，agent 决定如何同步。 |
| 启动会话 | 首轮 start，续跑 resume；指定的会话不可用则失败。 | 普通修订可在确认原会话未执行并复核现场后 fallback；显式重试要求原会话。 | 已绑定的会话只做 resume；需要换会话时另开 attempt。 |
| agent 完成一轮 | 通过 Flow 工具登记创建 PR 或等待输入，返回摘要与 VCS 选择。 | 直接返回结构化结果。answer 给答复；revise 在已有 PR 分支交付，可无新提交。 | 共用业务输出。根据本轮目的和交付目标配置可用动作，创建 PR、等待、更新 PR、只读答复各自验收。 |
| 校验失败与恢复 | worker 在同一会话内有限次反馈执行、输出、VCS 或完成工具错误，重新验收。 | 没有同样的通用纠正循环；改码遇凭据过期可续签，核验仍未成功时续接会话再试。显式重派则是另一个 job。 | 内部纠正归当前 job，调用日志留 worker。两条旧路径的纠正范围不同，统一重试策略待执行流程讨论。 |
| control 收件及副作用 | 核验推送和工具回执；进入等待或登记 PR 创建及首次评审通知。 | 核验已有 PR、答复或提交及反馈版本；网页追加回到 Flow，评审反馈逐项回复，满足条件再请求复审。 | 统一收件，每轮审核。依据交付动作和反馈来源执行相应副作用，保留修订 008 的通知条件。 |

现有分支可从[入队与派发](../../app/controler/workflow/coordinator.py)、[worker 两个执行入口](../../app/worker/execution/executor.py)、[首次交付收件](../../app/controler/workflow/initial.py)及[评审修订收件](../../app/controler/workflow/revisions.py)核对。

### 010 · worker 可以在原会话中补正一次

统一轮次首次验收失败且 agent 可以补正时，worker 将具体失败原因反馈给原会话，在同一个 job 内最多再调用一次 agent。例如，提交已推送但返回 JSON 缺少摘要，worker 提示补齐摘要，并沿用已有交付证据重新验收。原会话不可用，或补正后仍未通过验收，worker 就返回本轮失败原因。

补正次数由 worker 管理，调用明细记在 worker 数据库。control 接收本轮最终回执；整个补正过程沿用原 job、attempt 和会话。

### 011 · 已有开放 PR 时允许等待用户输入

已有开放 PR 的轮次也可调用 `flow.request_user_input`。control 核验工具调用后结束当前 job，在 Flow 中展示问题并等待回复，同时保留开放 PR 及其分支绑定。用户回复后创建新的 `CODING` job，沿用同一 attempt、agent 会话和工作区，继续处理原 PR。随正常交付附带的 `input_request` 只展示问题；进入等待仍以工具调用为准。

验收场景：用户在已有 PR 上要求调整超时，agent 询问具体时长。用户回复“30 秒”后，下一轮收到该答案并更新同一 PR；两轮具有不同的 job ID。

### 012 · 在所有 Flow 已归档后切换协议

此决定取代初稿及早期修订中的过渡方案。升级时没有需要续跑的旧任务，control 和 worker 可一次切换协议并移除旧派发路径。归档记录按需读取；新任务仍支持运行中断恢复与回执幂等重放。


### 013 · 实现统一编码轮次

派发、worker 执行和收件均使用统一编码协议。网页追加与 CI 直接创建编码作业，评审作业按 job 关联反馈版本。等待工具结束当前 job，已有 PR 保持开放，用户回复后在原会话继续。worker 保留工作区，记录调用，在原会话最多补正一次。创建 PR、更新分支及答复评审分别核验对应证据。[协议](../../app/contracts/protocol.py) · [评审流程](../architecture/review-loop.md) · [升级说明](../operations/upgrade.md)

### 014 · 统一本轮作业类型和执行目的

首次交付、更新 PR 和答复评审都使用作业类型 `coding`。评审判定 `revise` 在入队时映射为 `purpose=code`，判定 `answer` 映射为 `purpose=answer`。派发、重试、提示词和结果处理沿用相同的 purpose。编码回执与会话更新均省去 kind，由控制端核对所属作业。历史作业查询和运行指标将旧修订作业展示为 coding。

### 015 · 升级后保留已确认回执，统一已有 PR 的改码重试

worker 在本地保留已确认旧回执的 JSON 和摘要，同时保留防止同一次派发重复执行的记录。网页追加、评审和 CI 改码失败后，控制端把冻结的原任务和已派发的补充指令作为背景，仅将新增要求作为当前请求。agent 先核对现场和远端，再完成剩余工作。重试说明和已有 PR 的自动补正共用允许向模型展示的诊断范围。

### 016 · 待办：已有 PR 重试时减少用户消息的重复存储

首次重试会把冻结的任务正文写入 `retry_context`，新 job 的 `owner_messages` 同时复制此前的用户消息。连续重试会使同一条已派发要求在新 job 中保存两份。[重试入队](../../app/controler/workflow/service.py)

后续修复时保留原 job 的审计记录。验收场景为同一 attempt 连续重试两次，中间追加一条要求。新 job 中已派发的要求只需保存一份历史背景，待派发的要求应保留原顺序，重启后也能继续送达。提示词分段测试留待讨论结构化 prompt 时处理。

### 017 · 网页追加独立入队（已确认，待实现）

每次被接受的网页追加请求创建一个有独立 job ID 的 `CODING` 作业。同一请求重复提交时用 `request_id` 去重。同一 attempt 中已有轮次运行时，新作业排队等待；前一轮的完成、失败或取消不会消费这条新指令。用户回复等待输入的问题时，新 job 可以关联发问的轮次。当前实现仍先保存待发消息，并允许准备中的评审或 CI 作业认领，实施时需切换此入口。

### 018 · 网页指令各自入队，显式重试核对派发记录

网页提交与独立编码 job 在同一事务中保存，重复提交按 request ID 去重。同一 attempt 按提交顺序激活网页 job，届时绑定工作区、当前交付和会话。初始化、CI 和评审各自处理原来的指令。归档开始后停止接受新的编码请求。

显式重试保留原 job 的审计记录。仅冻结正文但尚未授权派发的指令继续作为当前请求；已经可能送达的指令作为历史背景，提示 agent 先核对交付。网页追加独立排队，重试载荷省去重复的用户消息列表。回归场景覆盖 CI 取消、签名失败、连续重试和重启恢复时的消息归属。

### 019 · 已有 PR 的目标和评审版本

已有 PR 的编码 job 统一用 `pr_number` 选择交付路径。control 按 job ID 查找关联的评审批次，按本轮观察到的 PR 提交登记只读答复、核验线程解决条件。工作区仍以 `previous_head_sha` 表示上次交付。JobStore 保存和读取冻结的编码任务。网页在归档期间关闭输入，待派发的网页 job 继续使用 `queued`。失败评审批次对后续作业的调度影响已单独跟踪。[调度问题 #288](https://github.com/b1indsight/agentflow/issues/288)
