# 一条评审意见怎样变成修订

评审者在 PR 下问「为什么按 UTC 导出？」随后又编辑为「请改成按账户时区导出」。两次内容可能共用一个 GitHub 评论 ID。要判断第二个要求有没有被处理，必须同时看内容版本、批次和交付提交。

这里的「消费」指控制端有依据将某个确切版本移出待处理集合。若代理正在回答最初的 UTC 问题，收到它的答复后仍须保留编辑后的时区要求。

| 模块 | 手里的输入 | 负责交给下一步的东西 |
|---|---|---|
| 事件路由器、`ReviewStore` | GitHub 事件、Flow 和当前 attempt（一次执行） | 带类别和版本的反馈、合批截止时间，以及到期后认领的 `ReviewBatch`（一批待处理版本）。 |
| 上下文构建器、Judge 和任务协调器 | 冻结的反馈和相关 PR 事实 | 判定和理由。需要回答或改码时，协调器另建 `CODING` Job，把判定转成给 worker 的指令。 |
| 编码 worker | 绑定原仓库和会话的 `CodingTask`、本轮允许处理的版本 | 每项处理说明或暂缓原因，连同工作区及提交的核验证据。 |
| 结果处理器、线程处理器 | 已收件的结果、GitHub 上的 PR 与线程、本地冻结的反馈 | 核验事实，发布说明，确认能消费哪些版本、能否解决整条线程，以及能否请求复审。 |

这四步有不同的完成点。`ReviewStore` 已经记录了一项意见，不代表 Judge 已经读过；Judge 决定 `answer` 不代表审查者已经收到回复；worker 交回成功结果，也不能代替 control 对 GitHub 的复读。下面先跟一条评论走到派发，再看多条意见、并发推送和重启怎样改变预期结果。

本文讨论已交付 PR 的评审；从 GitHub 观察一次问答和改码的完整步骤，见[在同一张 PR 上提问，再要求改代码](../feature-walkthroughs/review.md)。

## 一个编码作业代表 agent 的一轮动作

每轮从派发指令开始，到 control 收到终态回执结束。首次任务、用户回复、网页追加、评审和 CI 修复共用 `CodingTask` 与 `CodingResult`。信封中的 `job_id` 标识本轮。后续作业沿用 attempt 绑定的工作区和会话。worker 可以在原会话补正一次，逐次调用记录保存在 worker 数据库。[任务协议](../../app/contracts/protocol/execution.py) · [执行器](../../app/worker/execution/executor.py)

| 触发 | 派发内容 | 核验依据 |
|---|---|---|
| 首次编码 | 原任务、目标分支 | 工具账本中本 job 的交付回执及对应提交，或明确的等待输入请求 |
| 已有 PR 上追加改动或修复 CI | PR、分支、本轮指令 | 原 PR 的源分支、远端提交及其与轮首基线的祖先关系 |
| 回答评审 | PR、问题、冻结的反馈版本、只读要求 | 原会话的答复、本地提交、开放 PR 的身份及逐项反馈版本 |
| 等待后的回复 | 用户回复、原会话及已有交付 | 同一个 attempt 下的新 job 继续处理原任务或原 PR |

## 在 Flow 网页追加一句话，结果会发到哪里？

网页输入通过 `POST /api/flows/{id}/agent-tasks` 记录。当前轮次忙时，输入和带有 `awaiting_turn` 的编码作业一起保存，前项结束后再尝试激活。网页任务和 CI 修复直接创建编码作业。摘要和附带的问题在 Flow 中展示。涉及 GitHub 反馈的作业另外关联冻结的批次，用于逐项发布答复。[网页入口](../../app/controler/workflow/service.py) · [活动投影](../../app/persistence/activity.py)

worker 交回结构化结果后，control 仍会核验交付、保存摘要及未决问题。[`revision_plan`](../../app/controler/workflow/revisions.py)只在冻结批次包含 GitHub 反馈时安排下列 PR 写入。判断依据是本轮批次，不是最初任务来自网页还是 Issue，也不是指令里有没有网页追加的话。

| 核验通过的内容 | 发布位置 |
|---|---|
| 每轮必填的 `summary` | 为当前 PR 安排一条普通会话评论。`answer` 加前缀「问题答复」，`revise` 加「修订交付」并注明有无新提交。 |
| `addressed.note`、`deferred.reason` | [逐项回复规则](../../app/controler/review/resolution.py)把普通评论和 review 正文的处理说明汇总到 PR 会话；行内意见能唯一定位到线程和根评论时，才回复原线程。同线程的多项合为一条，无法定位的保留待处理。 |
| `input_request` | 整批只涉及一个已映射的行内线程时，问题随线程回复；其他情况放在 PR 会话。 |

所以同样是「为什么重试三次」，从 Flow 单独追加时，在 Flow 看结果；从 GitHub 行内提问时，逐项答复可以回到原线程，摘要另发到 PR 会话。两类 GitHub 写入在[发布器](../../app/controler/workflow/effects.py)里分别调用 `thread.reply` 和 `issue.comment`，都不需要提交一份新的 GitHub review。

## 先确认控制端收到了哪个版本

[共享判定](../../app/controler/review/feedback.py)过滤机器人和未提交的评审，批准或撤销会清空对应反馈。只有实时投递能证明发送者与作者一致且得到授权。补扫遇到历史命令时仅记录惰性版本。PR 合并通过[生命周期模块](../../app/controler/workflow/lifecycle.py)校验编号、合并时间和提交，重开仍需远端证明。

[检查读取器](../../app/github/models/checks.py)和实时提示共用失败判定。对账读取同仓同分支的打开 PR，跨页换头时丢弃本轮结果。成功汇总跳过修复。已完成检查的 `CANCELLED` 与 `TIMED_OUT` 都算失败，无法从结论区分手动取消和超时。[调度](../../app/controler/github_sync/ci.py)在锁内按 Attempt、SHA 和检查 ID 排除已报告项。等待输入、评审批次或停止操作阻塞时由后续轮次重新判断。

[Webhook](github-app.md)提供及时通知，[资源同步](../../app/controler/github_sync/observation.py)按提示或固定周期从 GitHub 补读遗漏的评论、评审和线程。慢速读取到的旧页面不能覆盖后来收到的编辑或删除。线程下的评论有独立游标，扫描没有完成时要保留进度。

### B.1 反馈版本与合批截止时间

[事件映射与授权](../../app/controler/github_sync/triggers.py)识别三种来源：Issue/PR 讨论区评论、review 正文、diff 行上的 inline 评论。它按仓库与编号寻找对应 Flow，过滤本 App 和其他 bot 的反馈。[评审存储](../../app/persistence/reviews.py)以 `(kind, github_id)` 标识评论，对每次有效变化保存版本和所属 attempt（本次执行）。这样不同类别里的同号评论不会串在一起；同一 Issue 上旧 Flow 已见过、此后未改动的评论也不会变成新任务。

审查者可能先发三条行内评论，再提交一份 review。Control 在 PostgreSQL 保存一个合批截止时间（settle），让相近的意见进入同一个 `ReviewBatch`；重启后按原截止时间继续扫描。重复投递、相同内容和过期事件不延长窗口；删除留下删除记录，旧正文不能复活。遇到同秒编辑，先用 GitHub 的 `changes.body.from` 核对前一版；无法排出先后就等[同步调度器](../../app/controler/github_sync/dispatcher.py)重新读取，不按网络到达顺序猜。一个 Flow 同时最多一个待判定或正在处理的批次，之后到来的版本保留给下一轮。[合批与重放测试](../../tests/test_review_batches.py)

普通讨论进入 Judge，即使正文写了 `@bot` 或「马上改」。只有 allowlist 中的作者**本人提交** Request Changes，[批次策略](../../app/domain/review_policy.py)才允许跳过 Judge，在较短的提交窗口后直接进入修订。Control 为没有正文的 Request Changes 保留信号，等有可操作的正文或 inline 再派任务。编辑不会产生新的强信号，批准、撤销评审也不授权改码。

以 GitHub 评论 501 为例：作者编辑正文后，事件路由器把投递 ID 和 `FeedbackUpdate` 一起交给 [ReviewStore.ingest](../../app/persistence/reviews.py)。投递 ID 用来识别重送；更新里的评论类别、GitHub ID、作者、正文和时间用来确认哪项反馈变了。存储层锁住 Flow，核对当前执行，再将投递记录、反馈版本和需要更新的截止时间一起提交。返回 `True` 表示记录了变化，删除也可能返回 `True`；此时 control 还没有派任务。到期后运行时调用 [ReviewStore.claim_due](../../app/persistence/reviews.py)，得到本轮新认领的批次列表；普通讨论随后从 `pending_triage()` 取出判定。

**时间线：重启、重复投递和真正的编辑。** 假设使用默认 75 秒窗口，第一条普通评论在 12:00:00 入库。服务重启后重新连接同一数据库，12:00:30 扫描仍领不到；12:01:16 再扫描，若没有新的有效输入且 Flow 仍符合条件，可以领到一批，再扫一次不会领到第二批。假如第 60 秒只是重送相同正文，原截止时间不变。由此可以区分「不够安静，仍在收意见」与「没有新变化，已到可认领时刻」。[时钟与重放用例](../../tests/test_review_batches.py)直接推进测试时钟，不需要让测试进程真的等 75 秒。

批次一旦认领，control 不会就地改写清单。同一组测试先认领评论 101 的版本 1（`Add a bound.`），随后收到新正文 `Add an upper and lower bound.`，再收到新评论 102。即使合批窗口已经过去，第一批仍在处理时也领不到第二批。第一批按原清单完成后，下一批恰好含 `(101, 2)`、`(102, 1)`；老批次里仍能读到原句。若排查时只用评论 URL 搜索，两个版本会指向同一个页面，必须连同批次 ID 和本地版本号比对。

空的 Request Changes 是另一条路径。假设有资格的审查者提交 review 却只在行上写了意见，review 正文可以是空串。只收到提交信号时，control 不会派一个没有指令的编码任务；行内意见到达并过了短窗口后，批次策略才生成带实际要求的 CODING。查看 `test_empty_request_changes_waits_for_inline_then_bypasses_judge` 可以核对：收到 inline 后推进 16 秒，只得到一个 Job，指令包含原意见 `Add a bound`。普通用户在讨论里打出同样的词，仍走 Judge；两种路径由事件、动作和作者决定。

### B.2 冻结批次与任务协议

对普通讨论，[上下文构建器](../../app/controler/review/context.py)把已选反馈、PR 标题与正文、来源和目标提交放入快照。只有 inline 反馈会补读关联线程，沿用评论自带的文件路径和 diff 片段；不会把整个仓库 diff、原 Issue 或其他线程全部送给 Judge。每组最多 60 项、每项最多 4,000 字符、快照最多 96,000 个 JSON 字节。相关证据不完整时可停在 `wait`；没有代码片段不妨碍 worker 查仓库回答问题。[上下文边界测试](../../tests/test_review_context.py)

[Judge](../../app/controler/review/judge.py)通过独立的 `INFERENCE` Job 判断下一步，不占用 Flow 的编码会话。批次保存上下文及其摘要、推理任务关联和决定；重启可接着取结果。如果尚未执行时发现 PR 的 head/base 已变化，control 丢弃不再适用的上下文和决定，重新观察。下发的 `CodingTask` 则绑定原 worker、仓库、attempt 和会话；worker 必须交回这些身份对应的结果。[推理持久化](../../app/persistence/inference.py) · [任务准备](../../app/controler/workflow/revisions.py)

Judge 交回的结构化判定 [`TriageVerdict`](../../app/domain/models.py) 包含 `verdict`、`confidence`、`reason` 和 `instruction`。在完整证据上，先处理已同意的修改，再处理可独立回答的问题，都无法处理时才等待；整批无关则忽略。`answer` 和 `revise` 需要非空任务指令，`wait`、`ignore` 不得带指令。Judge 不写最终答案。

**快照里看得到什么？** [相关线程用例](../../tests/test_review_context.py)验证当前反馈带路径、片段和原提交 ID，相关讨论只含编号 499。`files` 为空，`issue`、`task_content` 为 `None`，`ci` 为 `not-fetched`；代码没有请求完整文件列表或 Issue 正文。

时间边界也适用于同一线程的旁证。冻结时知道评论 500，随后在 GitHub 读线程时看到 499、500、501。如果 501 在截止时间之后发布，上下文可以把 499 作为背景，保留 500 作为本轮输入，却不能绕过截止时间把 501 塞回背景。否则 Judge 会看见 worker 无权消费的意见。[截止时间用例](../../tests/test_review_context.py)分别断言 `feedback` 和 `discussions` 的 ID，检查的正是这个区别。

自动评审派发时，控制端将原任务、上次摘要、评审快照、反馈版本与本轮要求渲染为 `task_content` 文本。用户在控制台继续原会话时，只追加本轮要求和本轮图片。回复评审中的提问会保留反馈版本和快照，失败重试仍可恢复已派发的任务。worker 从任务的 `purpose`、`pr_number`、`resume_session_id` 和目标分支确定执行方式。批次所有权和可消费版本由 control 按 job 保存。[提示词构建](../../app/contracts/turn_content.py) · [派发](../../app/controler/workflow/revisions.py)

## 谁决定是否改代码

[判定流程](../../app/controler/review/triage.py)把推理结果交给工作流。要检查普通讨论为什么没有触发修改，先看判定，再看是否有权消费这一版反馈。

### B.3 判定与反馈消费

| 判断 | 对这一批反馈做什么 |
|---|---|
| `answer` | 把问题交给原工作区的 worker 查证，作为 `purpose=answer` 的 CODING 执行。Control 负责发布答案。 |
| `revise` | 达到置信度阈值才创建 `purpose=code` 的 CODING；混合反馈中需要改码的问题和需要解释的问题一并写进指令。 |
| `wait` 或低置信度 `revise` | 保存判定原因，不消费反馈版本；新反馈到来时接续。 |
| `ignore` | 消费这一批的精确版本，不写 GitHub，也不消费同一评论后来的编辑。 |

先区分「还需要证据」和「推理服务没有返回」。遇到证据不全、非法输出或不可恢复的配置错误，Judge 可以留下等待决定；遇到可恢复的推理错误或后端不可用，Judge 把错误交回 Job 调度，批次保留待判定。推理存储保存每次调用的派发次数与总期限，重启不会刷新预算。Control 不会把这类运行故障当成答案发给审查者。

谁把「请改成可配置」变成编码任务？[JobCoordinator.triage](../../app/controler/workflow/coordinator.py#L89) 委托给[评审流程](../../app/controler/review/triage.py)，后者 先在 Flow 锁内确认批次仍有效并冻结上下文，再在锁外调用 [ReviewJudge.triage(context)](../../app/controler/review/judge.py)。返回的 `JudgeDecision` 带上下文摘要，只能用于这份快照。若判为 `revise` 且达到阈值，协调器先复读 PR，再次加锁确认批次和基线：基线已变就撤销旧上下文；仍匹配才在**同一事务**记录决定、创建含 `batch_id` 和指令的 CODING Job，并把批次关联到它。推理尚未返回时，[运行时](../../app/controler/runtime.py)先处理其他批次，下轮继续查询。

可将下列判定作为控制样本，假设 PR 仍开放、基线匹配、选中证据完整，阈值取默认值。`instruction` 描述 worker 应去做什么；`reason` 描述选择这条路径的依据，两者不要混写：

```json
{"verdict":"revise","confidence":0.6,"reason":"已约定设置上限，命名尚未确定。",
 "instruction":"为重试次数增加上限。"}
```

协调器比较的是「小于阈值」，因此 `0.6` 已经够，预期生成 CODING。只把 `confidence` 改为 `0.599`，同一份输入转入等待，不创建编码 Job，不发布 GitHub 评论，继续扫描也不会为同一份证据反复调用 Judge。[阈值用例](../../tests/test_review_batches.py)检查了两个具体值。

等待后没有新输入时不会重复判定。新评论到来时，新批次仍可包含未消费的原始反馈，但不继承之前批次整理的问句。[问答派发用例](../../tests/test_review_batches.py)验证新评论可以送去回答，历史问题不进入新快照。

## B.4 修订结果

评审轮次要求 worker 交回 `CodingOutput`，例如下面这次只处理了第一条意见。`item_id` 与 `version` 指向冻结的本地反馈，`comment_id` 是这项反馈在 GitHub 对应类别里的 ID；正文被编辑后，只有前两者能精确指出 worker 看过哪一版。[输出模型](../../app/domain/models.py) · [结果校验](../../app/controler/workflow/revisions.py)

```json
{
  "summary": "已将最大尝试次数改为配置项，默认仍为三次。",
  "addressed": [{"item_id": 17, "version": 2, "comment_id": 501, "note": "配置项已接入，测试覆盖默认值。"}],
  "deferred": [{"item_id": 18, "version": 1, "comment_id": 502, "reason": "等待确认旧配置的兼容期限。"}],
  "input_request": "旧配置需要支持到哪个版本？"
}
```

无反馈任务也返回摘要及两个空的逐项结果列表。未报告的意见继续待处理。control 拒绝未知 ID、重复引用及互相冲突的处理结果。附带的问题可以随交付展示。若 agent 调用等待工具，当前 job 结束，开放 PR 保留，用户回复后继续同一会话。

回答问题时，worker 比较会话前后的本地提交，control 确认原 PR 仍开放。改码时，worker 只读取远端基线，保留工作区内尚未完成的修改，由 agent 决定怎样整合远端。上次交付为 A、同事推送 B 时，本轮可以交付 B 或它的后代 C。只有 C 表示分支相对轮首有新提交。每轮都审核结果；有待处理意见时保留反馈，全部处理且产生新提交时按既有策略请求复审。[提交核验](../../app/worker/workspace/vcs.py) · [结果处理](../../app/controler/workflow/revisions.py)

## 如何核对回复和线程

Control 把核验事实、待发布的说明和处理依据冻结成 `ResultPlan`。[说明规划器](../../app/controler/review/resolution.py)为讨论区和 review 正文生成带来源链接的 PR 讨论区回复；对于同一 inline 线程，规划器合并说明，指定**根评论的数据库 ID** 作为回复对象。如果无法唯一定位线程，control 保留相关反馈。`addressed` 是 worker 对某版本的声明，消费反馈是 control 的本地决定，`resolved` 则是 GitHub 上整条线程的状态。

写回复和解决线程是两个步骤。[线程处理器](../../app/controler/workflow/thread_effects.py)先确认必要回复，刷新线程和本地版本，再用本次或同一 attempt 的历史核验结果逐条核对作者、正文、时间和身份。线程列表与每个线程里的评论分别分页，缺页不算完整。Control 执行 resolve 后还会复读。读取与 resolve 之间若又来了新评论，GitHub 无法把两步放进同一事务；control 记录新反馈，不自动反向打开线程。

在 `CodingOutput` 示例中，control 确认已发布评论 501 的说明后，可以消费对应版本。评论 502 仍待确认兼容期限，因此即使代码已经推送，control 也不请求复审。空 review 正文可以作为元数据随成功结果消费。只有本轮确有新提交、未决项已清且所需线程处理已确认，control 才准备复审通知；发送前还要检查后到反馈及 PR 是否仍匹配。

**单项说明怎样影响整条线程？** 假设一条完整线程只有两条人类评论 1、2，以及一条 bot 回复 3。`covered_thread(thread, addressed)` 要求至少找到一条人类评论，并为每一条找到匹配的已处理 inline 版本。若清单含 1、2 的精确版本，覆盖判定为真；漏掉 2、2 的正文后来改过、误传同号 review 正文，或线程只读到第一页且标为不完整，判定均为假。bot 自己的回复不会制造一条新的人工义务。即使 GitHub 把线程显示为 `outdated` 或已经人工解决，漏掉 2 仍然不能通过检查。[线程覆盖用例](../../tests/test_review_resolution.py)覆盖这些反例。通过覆盖检查只证明版本吻合，真正执行和确认 resolve 还需前述步骤。

还可以在 worker 的示例结果上做两个对照。第一，把 `item_id: 17` 留着但改成另一个 `comment_id`，control 无法把说明绑定到原反馈，结果失败；预期不发评论、不请求复审，待处理清单仍含原版本。第二，保留完全有效的 `addressed`，只在 `input_request` 留下问题。此时 control 可以确认代码和所处理的版本，交付 SHA 也可以更新，但批次仍为 `waiting`。待处理版本列表甚至可能已空：等待的是额外澄清，不能只凭「列表长度为零」请求 reviewer。[部分交付与错误引用用例](../../tests/test_revision_delivery.py)分别检查 Job、批次、交付记录和远端写入。

结果处理器将**已收件的 Job** 交给 [verify_revision_result](../../app/controler/workflow/revisions.py)，在数据库事务外读取 GitHub。返回错误文字表示具体哪项核验失败；`None` 表示本步没有报告错误，也可能是计划已冻结或 Job 已过时，不能据此消费评论。GitHub 暂时不可读时，核验器保存下次核验时间并抛出 `ResultPending`；由 [ResultApplication 的恢复循环](../../app/controler/workflow/results.py)续办同一结果。核验返回后，处理器在事务中锁住 Flow 和 Job、按结果摘要保存或复用计划；提交后才按计划向 GitHub 写回复。

## 迟迟没有更新时

先找最后一个已经提交的事实。判定、执行和发布分别有自己的恢复入口。

### B.5 取消、重试与恢复

**接续未完成的工作。** 重试说明随本轮文本下发。worker 续接原会话，保留本地现场。已绑定会话无法恢复时返回失败原因，换会话需要另开 attempt。[执行与恢复](../../app/worker/execution/executor.py)

**代码已核验，看哪一次写入缺回执。** 回复发出后断线，先用本 App 的作者身份与精确 marker 查远端，结果未知时不盲重发。明确的线程权限或删除错误会留下诊断和未消费反馈，不必推翻已核验的代码。其他必须完成的通知若被明确拒绝，显式重试可以续办那项通知，复用已成功回执，不要求 worker 再写一遍代码。[写入处理](../../app/controler/workflow/effects.py) · [恢复测试](../../tests/test_revision_recovery.py)

**取消，看原 worker 是否确认停止。** Control 停用待处理批次和排队任务，向仍在执行的 worker 发持久停止请求；确认前保留绑定。已取消的任务不能靠重放旧结果补发通知。[停止确认](../operations/cancel-drain.md#停止确认) · [取消与结果恢复测试](../../tests/test_revision_recovery.py)

**为什么「重试」要区分明确拒绝和结果未知？** 设想结果计划的最后一步是请求 reviewer，GitHub 明确返回 422，客户端能确认请求被拒绝。恢复用例要求 Flow 进入阻塞，保留已经核验的修订、写入记录和错误；服务重启也不能凭空把这一步确认成功。修复 reviewer 配置并显式重试时，处理器可以针对明确失败的步骤续办。反之，如果发送说明后连接断开，系统连评论是否已经出现都不知道，记录的写入状态是 `UNCERTAIN`。此时显式重试 Flow 也不会把那次写入变回「从未尝试」；应先找远端回执，以免同一线程收到两条说明。[未知写入用例](../../tests/test_revision_recovery.py)同时检查了写入状态和结果尚未应用的事实。

### B.6 参数与验证

以下是[服务端配置](../../app/controler/config.py)和[worker 配置](../../app/worker/config.py)的默认值。窗口、预算、空闲超时解决的是不同问题，调大其中一个不会给另外两项续期。

| 参数 | 默认值及边界 |
|---|---|
| `AGENTFLOW_SETTLE_SECONDS` / `AGENTFLOW_SUBMIT_GRACE_SECONDS` | 75 / 15 秒。普通讨论的静默窗口，以及提交 review 后留给同批意见的短窗口。 |
| `AGENTFLOW_WORKER_SWEEP_INTERVAL` | 5 秒。周期扫描已持久化的截止时间，到点不代表模型已开工。 |
| `AGENTFLOW_CONFIDENCE_THRESHOLD` | 0.6。用于 Judge 判 `revise`。 |
| `AGENTFLOW_MAX_REVISION_CYCLES` | 500。每个 Attempt 单独计数。只有延续已有 PR 的作业才计入。答疑与改代码共用额度，重试作业首次[确认启动](../../app/persistence/assignments.py#L411)时再计一次。 |
| `AGENTFLOW_JUDGE_MODEL` / `AGENTFLOW_JUDGE_API_KEY` / `AGENTFLOW_JUDGE_API_BASE` | 默认不配置；模型、凭据和可选的 API 地址供 control 托管的 bub 推理 worker 使用。没有合适的 bub 时，可由具备推理能力的普通 worker 在独立会话处理。[推理调度](../../app/domain/inference_policy.py) |
| `AGENTFLOW_JUDGE_TIMEOUT_SECONDS` | 60 秒。一次推理调用的总预算，含排队、最多三次授权派发、通信和退避。 |
| `AGENTFLOW_CODEX_RUN_TIMEOUT_SECONDS` / `AGENTFLOW_AMP_RUN_TIMEOUT_SECONDS` | 均为 1,200 秒。编码进程连续无新 stdout/stderr 输出的空闲时限；有进度输出的长任务可超过该时长。 |

**达到上限会怎样？** [最初的设计](../plan/m0.md)用轮数上限防止评审和修订无限循环。默认允许第 500 轮运行；同一 attempt 申请第 501 轮时，[协调器会在派发给 Worker 前阻塞 Flow](../../app/controler/workflow/coordinator.py#L309)。已有部署若显式设置了 `AGENTFLOW_MAX_REVISION_CYCLES=20`，仍按 20 轮执行；改为 `500` 或移除该变量并重启服务后，新上限生效。设为 0 会阻止第一轮修订。

核对一次「修订次数多了一次」时，先按 attempt 找 `Started`，不要数评论、批次或响应包。[计数原子性用例](../../tests/test_revision_recovery.py)在事务里接受 `Started` 后模拟崩溃，回滚后次数为 0，Job 的 `started_at` 也为空。再接受同一任务的开始消息才记 1；相同消息重复到达时返回未再次启动，次数仍是 1。这能区分三种现场：准备阶段重试消耗的是准备窗口，编码真正开始消耗修订次数，核验或通知恢复则继续处理既有结果。

观察一次评审可以依次记下：**评论类别、ID 和版本 → 批次与截止时间 → 判定与 Job 的 purpose → 实际基线和结果 → 说明及线程回执**。批次在等安静窗口时先核对截止时间；Judge 判为 `wait` 时看判定的 `reason`；worker 已经完成时查看结果和远端写入回执。

若 PR 已关闭或合并，先核对[当前轮次](../plan/flow-attempt-lifecycle.md)。若外部写入结果不明，先读远端已有回复和本地回执，再判断能否重试。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_review_batches.py tests/test_control_triage.py tests/test_review_resolution.py tests/test_reconcile_feedback.py
```

修改评论、重复投递和事务回滚应当分别可见。重点检查旧版本不会消费新内容，且重复处理不会再创建一项修订。

## 历史依据

[重写前的说明](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/architecture/review-loop.md)

## PR 待审时通知谁

Worker 的 `open_pr` 可传 `review_recipients`。Controller 校验身份、仓库和安装，将名单保存在当前 Attempt 的 delivery。旧记录和缺省值沿用项目的 GitHub reviewers，显式列表替换默认对象。Access subject 与 GitHub 登录名只通过服务端的 `AGENTFLOW_REVIEWER_LOGINS` 映射。GitHub 侧仍由结果效果执行器处理标签、请求与恢复。

[结果处理器](../../app/controler/workflow/results.py)冻结显式对象及 Attempt，在 GitHub 效果完成后核对实际 PR。进入 REVIEW 并完成反馈处理时，[评审通知](../../app/controler/workflow/review_requests.py)在同一事务中登记 `pr_review`。自动路由要求实际 base 与交付一致，并且同仓只有一个活跃 Attempt 持有该工作分支。默认分支、自己、无主或歧义目标均不唤醒，跳过原因进入 Controller 日志。合并仍须独立通过目标分支授权、提交和检查状态校验。

通知沿用 notify 表的租约和每个接收者的唯一回执。事件标识包含 GitHub 仓库 ID、PR 号、来源 Attempt 和 head SHA。消费者在事务外重新读取 GitHub，在事务内核对本地交付与目标 Attempt 后入队或发布用户活动。普通结果无需等待网络读取。激活前剔除已失效的请求，同批其他输入保留。接收者仍须在审阅前复核实际 PR，外部改投与本地事务无法原子提交。

交付效果结束后，结果处理器重新读取当前 Attempt 和交付状态。如果取消发生在创建 PR 前，跳过评审查询，仍提交已结束任务的执行记录。评审消费者最多并发处理四条请求，按空闲容量领取租约。它和普通通知共用回执提交与数据库关停保护。GitHub 读取可取消，数据库操作在线程中完成，关停时等待已启动的操作结束再关闭连接池。见[取消和并发回归测试](../../tests/test_pr_notifications.py)。

## 修订提交的本地合并检查

修订推送通过校验后，Worker 比较任务开始时的工作分支 SHA 与交付 SHA。只有新提交会触发[本地合并检查](components.md#本地合并检查)。冲突处理复用原会话，独立于普通纠错次数。代理返回后仍执行交付校验，保留首次检查快照，避免重复触发。
