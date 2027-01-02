# 续办任务：追加、重试和重新开工分别保留什么？

生命周期模块管理一项需求（Flow）下的每一轮执行（Attempt）：它把补充要求记在当前轮，把符合条件的失败作业交给 worker 重试，并在结论明确时归档。只有重新开工才创建下一轮 Attempt。值班交接时请分别记下 Flow ID、当前 Attempt ID、关联 PR 和最后一条活动。Flow ID 能找回需求；判断操作还能不能作用于你刚看过的那轮工作，要用 Attempt ID。

## 等待输入时的配额

让同一仓库的工作区都绑定 Flow，再让其中一个等待输入。新任务仍会显示 `repo_full`，原任务收到新指令时仍可复用绑定。另一台合格 Worker 可领取新任务。见[绑定与执行计数测试](../../tests/test_workspace_claims.py)。

等待输入或评审时，本轮结束即归还整机名额。让其他仓库用满名额，再给原 Flow 发指令，详情应显示 `worker_full`。释放一个名额后，确认它仍在原 Worker 和原目录续办。见[续办竞争测试](../../tests/test_workspace_claims.py)。

## 先选动作，再决定往哪里写

以所有者身份从控制台提交写请求时，使用同源地址和 `Content-Type: application/json`。例如向重试接口提交 `{"force": true}`，同源 JSON 会因额外字段返回 422。换成跨源请求会先收到 403 `cross_origin_request`，同源但用 `text/plain` 则收到 415 `json_required`。这些请求都不会创建作业。JSON 语法错误仍可能在来源校验前返回 422。见[写请求校验测试](../../tests/test_console_api.py#L1133)。

按[示例](../plan/unify-user-and-flow-identities.md)让 C 委派 A 的子任务 B，再从控制台追加指令。B 的两条活动应依次显示 C 和已登录用户。核对两次编码输入的 Controller turn metadata，第一条保留 C 当时的 Attempt 和混合 notify，第二条只带用户身份、请求号和自己的接收方列表。重发相同请求只排一次，修改接收方后重用请求号会冲突。这里不会触发通知。见[多来源排队测试](../../tests/test_lossy_flow_fork.py)、[重复请求测试](../../tests/test_console_api.py)和[重试测试](../../tests/test_revision_recovery.py)。

例如，Worker A 和 B 启动时都用 Codex，A 还授权了 Amp。在设置页把 A 的默认编码 Agent 改为 Amp，用 A 开工的未指定 Agent 的新任务会使用 Amp，B 仍用 Codex。清除 A 的设置会恢复启动默认值；已经固定为 Amp 的 Attempt 重试仍用 Amp。归档后重新开工可以显式选择 Codex，旧轮的原生会话不会传给新轮。可在详情和编码作业记录核对本轮选择。

| 接手时知道的事实 | 选择 | 执行后先核对什么 |
| --- | --- | --- |
| 代码还在评审，产品方补了一条可验收的要求 | 在当前 Flow 追加任务 | 活动里能看到要求，归属当前 Attempt；不一定马上有新作业 |
| 原目标和输入都没变，编码作业因可恢复的故障失败 | 排除故障后，在当前 Flow 重试 | 作业可以换，Attempt ID 保持原值 |
| PR 已经合并，或无 PR 的工作已经有经确认的结论 | 查看或申请归档 | 记录本轮的原因与结论；另查停止与释放情况 |
| 旧轮已归档且安全释放，需要在同一需求下再做一轮 | 从归档详情重新开工 | Flow ID 不变，Attempt ID 改变，新工作从排队开始 |

例如，昨天的作业失败在读取仓库，今天权限已恢复，需求仍然是同一份 CSV：先修权限，再用重试。如果同事同时带来新要求「在帮助文本里注明导出日期按哪个时区计算」，请把要求作为输入明确登记。重试请求没有供你填写新正文的字段，无法让编码工具凭空知道这处改动。反过来，已经合并的旧 PR 也不能用追加的方式再接收下一版代码。先确认是否真的要开始新一轮，再提交写操作。

## 任务还在等待首次启动

给等待中的 D 补充指令会排进本轮队列，无法绕过前置检查。若取消 D，控制端停止检查，不会取消它的前置或仅有兄弟关系的任务。此时重新开工会读取 D 保存的原始依赖列表并重新检查。首次 INITIAL 入队后，即使 Worker 尚未领取就取消 D，重开时也按普通流程处理。此时重开上游再重开 D，检查 D 的新一轮有自己的 INITIAL，`start_wait` 为空，原来的 `depends_on` 保持不变。见[重开与首次放行测试](../../tests/test_flow_starts.py#L127-L152)。

让 B 依赖 A，C 依赖 B。两者仍在等首次启动时，主动放弃 A。打开 B、C 的详情，核对两者都已废弃，`start_wait` 为空，摘要注明直接前置和源头 A 的轮次。两者不再占用未归档名额。仅重开 A 后，B、C 仍已归档。需要继续时分别重开 B、C，它们会重新检查原始依赖。见[链式取消和立即重开测试](../../tests/test_flow_starts.py#L485)。

如果在 A 取消后才创建依赖 A 的任务，或 A 的 PR 未合并就关闭，下游显示阻塞。上游重新开工后，只有新一轮的成功能解除等待。迟到的旧 PR 合并不会替新一轮交付。D 已启动后，上游状态变化也不会唤醒它的 Agent。重启后，查询会根据依赖数组、历次 Attempt 的 INITIAL 作业和当前上游状态重新计算等待原因。前置都成功时，远端基线提示先显示 `checking`。每个 Controller 独立核验，退避期间不同实例的提示可能暂时不同。若原有失败提示已过期，重新查询应显示 `checking`，再次核验后显示最新结果。见[失败提示更新测试](../../tests/test_flow_starts.py#L95-L124)。即使中途收到多条变更通知，也只会为 D 创建一次首次初始化作业。如果上游在监听断线时完成，调度服务会在重连或等待超时后复查，无需追加指令。见[通知与恢复测试](../../tests/test_flow_starts.py#L366-L444)和[取消与重开测试](../../tests/test_flow_starts.py)。

## 同时归档活跃子孙

让 A 创建 B、C，B 创建带 PR 的 D。单独归档 B，D 应继续运行。让 C 等待 D 和树外 X，树外 Y 等待 C。打开 A 的概览，打开「归档」右侧的范围菜单，选择「同时归档活跃子孙…」。核对跳过 B，列出 A、C、D 和 Y，C 只出现一次。X 继续执行，Y 会连带取消。关闭清单应无变化。主按钮仍一键归档当前任务。没有活跃子孙时，清单仍会列出默认归档将取消的等待者。

再次打开并确认。检查 D 的 PR 仍打开，等待项不再派发。业务归档后原 Worker 可能仍在回收工作区。未决 PR 创建会显示收尾中，可刷新归档结果或打开各项详情。标题更新不会让确认失效。范围已变时需核对新清单后再确认。如果另一窗口已归档根，无法再次预览，清单按原轮次核对结果。响应中断时先核对原轮次，避免对已重新开工的任务再次发起归档。

见[默认与批量归档测试](../../tests/test_console_api.py#L1801)、[并发创建测试](../../tests/test_flow_starts.py#L732)和[控制台交互测试](../../app/controler/web/e2e/console.spec.ts#L8315)。

## 工作没结束：补一条要求

例如评审中才发现导出的日期还需要显示时区。用控制台的追加任务入口写清楚要求，可附图；已有 PR 时，新要求会进入这次开工的修订流程。详情先显示输入已登记，等允许派发时才会交给编码工具。它不会把用户刚输入的字直接插进一个正在运行的命令。

通过 API 提交时，同一个请求 ID 和同样的输入重试，只应留下一条记录；沿用同一个 ID 却改了内容，会收到冲突响应。这个区别在网络超时后尤其重要：重试原请求和提出第二项新要求应当能区分。见[追加只记录一次](../../tests/test_console_api.py#L396)和[不能立即执行时先保存](../../tests/test_console_api.py#L473)。若原 Job 执行失败而目标不变，使用重试继续当前 Attempt，无需创建新任务。

追加时，[`ControlService.append_agent_task`](../../app/controler/workflow/service.py#L309-L334)在 Flow 锁内比较旧请求、保存新消息，接着询问 [`_queue_agent_inputs`](../../app/controler/workflow/service.py#L344-L378)能否安排工作。如果本轮还有排队或运行中的作业，它返回 `False`，已记录的消息仍保留。已有打开的 PR 且可以派发时，它按顺序取出本轮消息、建评审批次，把 `purpose=revise` 的作业与批次关联后返回 `True`，提交后才唤醒调度。

### 实操：验证一次超时重送只留下一个要求

在有开放 PR 的测试 Flow 上练习。先以所有者身份登录控制台并打开详情，核对仓库和 PR；下面在该控制台网页的开发者工具中执行，先把 `123` 换成详情里的 Flow ID。代码会真实追加一条任务。为了模拟「服务已经写入，客户端却没收到确认」，它故意把完全相同的请求发两次。不要在生产任务上为了试验随意追加指令。

```javascript
const flowId = 123;
const path = `/api/flows/${flowId}`;
const message = {
  instruction: "请在 CSV 导出的帮助文本中注明日期使用的时区，保留现有导出格式。",
  request_id: crypto.randomUUID(),
};
async function appendOnce(body) {
  const r = await fetch(`${path}/agent-tasks`, {
    method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  const detail = await r.json();
  console.log(r.status, detail.detail ?? { attempt: detail.current_attempt_id, phase: detail.phase });
  return r.status;
}
if (await appendOnce(message) === 200) {
  await appendOnce(message);
  await appendOnce({ ...message, instruction: "另一个目标：改动导出列顺序。" });
}
```

在测试前提成立时，前两次都返回 `200`，第三次返回 `409 agent_task_request_conflict`。第三次沿用了前两次的 UUID 却换了内容；这项被拒绝的要求不应出现在工作区。两个成功响应之间调度可能已经运行，阶段字段可以不同。请在活动中按作者和原文找到第一次登记的消息，核对它只出现一次、属于刚才记下的 Attempt，再去原 PR 核对帮助文本。测试也检查了作业指向原分支及原会话，且只在事务提交后通知 worker 一次。[重复请求、冲突和最终修订的断言](../../tests/test_console_api.py#L396-L465)

实际遇到网络中断时，先查活动；需要重送就沿用第一次保存的 UUID、正文及附件。示例所在页面仍开着时可单独调用 `appendOnce(message)`，重新执行整段却会生成另一个 UUID，相当于提出新要求。若原任务已在运行，允许系统先登记输入：本轮没有安全的派发时机时，后台保留这条消息，待条件满足再取走。若第一次请求确实到了，之后的重复响应只说明登记成功；它不会承诺工具此刻正在处理。若当前是只读历史记录，写入口会拒绝，不要把 `409 flow_read_only` 当成网络故障重送。[只读历史的四种拒绝](../../tests/test_console_api.py#L200-L215)

## 作业失败、目标没变：在本轮重试

安装方批准 Workflows 写权限后，旧令牌不会自动增权。在原 Flow 重试或继续编码，下一次派发将重新签发凭据。运行中的任务可在令牌过期后的回合边界[续签](../../tests/test_push_credential_renewal.py)。先核对远端，再推送保留的提交。

点「重试」时不带新正文：[API 调用 `ControlService.retry(flow)`](../../app/controler/console/api.py#L309-L338)。例如首次编码失败后，服务会在[当前 Attempt 内创建替代作业](../../app/controler/workflow/service.py#L480-L512)，带上失败作业的输入，再通知调度。[连点两次的测试](../../tests/test_console_api.py#L907-L926)检查了第一次返回 `queued`、Attempt ID 不变，第二次因已在排队而收到 `409 retry_no_change`，没有第三个作业。若已归档，仅有符合条件的归档通知可补做，否则收到 `retry_archived`；两者都不会开始新 Attempt。[归档后的重试分支](../../app/controler/workflow/service.py#L405-L433)

## 合并后：先看结论，再看能否重新开工

在 GitHub 合并当前 PR。控制端确认合并后，详情应显示 `archived`，原因为 `succeeded`；该任务从活跃列表移出。即使原 worker 当时离线，这个已经发生的合并也不会撤销。反过来，归档结论不能证明旧进程已停止：未确认安全释放时请求重新开工，服务会拒绝（HTTP 409）。[合并但清理尚未完成的测试](../../tests/test_console_api.py#L744)同时检查了详情、活跃列表和拒绝结果。

[收到合并事件的 `on_merged`](../../app/controler/workflow/service.py#L263-L300)在锁内校验仓库、安装、PR 归属和投递 ID，再把 GitHub 的合并时间和提交交给 [`record_merge`](../../app/controler/workflow/lifecycle.py#L280-L303)。对当前一轮，它在同一事务里保存事实、发起停止、撤下未执行作业、记录通知和归档结论；提交后才通知后台。若事件属于旧 Attempt，则只更新历史。因此不必等 worker 在线才能确认合并，旧 PR 的迟到事件也不会结束新一轮。

没有 PR 的工作也可以由所有者结束，记录成功或放弃及相应说明；这不会制造一次 GitHub 合并。若原执行还需停止，先完成收尾。不要把“重试”当作撤销归档：它不能重新打开一个已归档 Flow。

[归档按钮](../../app/controler/console/api.py#L266-L281)把页面看到的 Attempt ID、原因和结论交给 [`ControlService.finish`](../../app/controler/workflow/service.py#L141-L186)。手动选择成功时，无 PR 却没写结论，或已有 PR 但尚未合并，服务都会返回 `archive_rejected` 并保留原状态。放弃本轮不要求先合并 PR。可以结束时，服务写下结论并尝试收尾，接口重新读取详情。在[放弃运行中任务的测试](../../tests/test_console_api.py#L853-L889)里，响应已经是 `archived`，但停止请求仍待 worker 确认、工作区尚未释放。

## 有了新目标：在同一个 Flow 下重新开工

当旧绑定等收尾条件已满足，从归档详情重新开工。服务核对你看到的 Attempt 仍是当前这一轮；过时的页面不能替新的 Attempt 再开一轮。成功后比较前后的详情：Flow ID 相同，Attempt ID 已改变，任务回到排队；旧的归档说明仍属于原 Attempt，新工作不会接管原来的 PR。[归档与重新开工测试](../../tests/test_console_api.py#L765)也检查重复归档、误用重试和过期请求。

这里的 [`resume` 接口](../../app/controler/console/api.py#L285-L306)等的是控制端的事务。[`ControlService.resume(flow, expected_attempt_id=…)`](../../app/controler/workflow/service.py#L189-L227)重新锁定 Issue 和 Flow，检查归档记录、原执行已释放、同一 Issue 没有别的活跃任务；任一前提变化，接口返回 `resume_rejected`。通过后，服务重置本轮同步进度、开始新 Attempt；原来有交付分支时，为新一轮预留带新 Attempt ID 的分支，然后排入 `INITIAL`。服务返回更新后的 Flow，接口再读出详情。此时可核对的是**新一轮已排队**，要确认工作已发生仍需等 worker 交付。

### 两个浏览器标签页同时开着时

假设同事在 A 页看见第一个 Attempt 已归档，你在 B 页重新开工。A 页的归档和重新开工请求都携带当时看到的 `expected_attempt_id`。即使你在 B 页开始的第二轮后来也已归档，A 页的旧请求仍不能意外开启第三轮。遇到 `resume_rejected` 时，先刷新详情，比较这两个 ID；发现已经换轮，就查看当前轮的任务，不要替换请求中的 ID 后自动再发。如果 ID 没变，再查旧轮是否归档且已释放、同一 Issue 下是否已有活跃 Flow。这几种原因对用户的响应相同，单凭状态码不能推断 worker 已离线。[过期页面测试](../../tests/test_console_api.py#L797-L817)

移交给下一班时，把上轮结论和本轮待办分开写。例如「上轮 PR 已合并，归档成功；本轮目标是增加帮助文本，目前刚排队，尚未生成新的交付」。如果旧轮没有 PR，也可以给出具体验收依据，例如「复核时区配置后确认无需改代码，已记录结论」。新一轮详情里的当前归档原因、摘要和时间会清空；需要查清当时为什么结束，请回看旧 Attempt 的归档活动。值班人据此能分别确认上一轮已经完成什么，以及下一轮还需要等待谁行动。

## 合并指向工作分支的 PR

首次编码或修订中，先提交并推送自己的工作分支。假设当前 Attempt 绑定 `feat/export`，同仓 PR #31 指向该分支。无需建立父子关系。下面的[端到端用例](../../tests/test_remote_e2e.py)使用模拟 GitHub 和本地仓库，不会写真实 PR。

1. 调用 `get_flow_info({"flow_id":73})`。核对仓库、工作分支、PR 编号、实际目标、`base_sha`、`head_sha` 和检查状态。`can_merge` 指调用方当前是否可以将这个 PR 合入自己的工作分支。条件不满足时查看 `reason`。来源还没发 PR 时仍可查已绑定的分支。即使调用方的工作分支归属不明确，也能查看同仓信息，此时 `can_merge=false`。查询超时不涉及合并写入，慢查询期间仍可暂停任务。
2. 从可信的 origin 获取目标分支和 `refs/pull/31/head`，核对完整提交 ID。查询中的 `base_sha` 是 PR 记录的基线，可能落后于目标分支。用 `git diff <目标分支最新提交>...<head_sha>` 审阅差异并核对 CI。已知 PR 和版本时可跳过 Flow 查询，来源无需关联 Flow。
3. 决定合并才调用 `merge_pr({"pr_number":31,"expected_head_sha":"<已审阅的完整来源 SHA>"})`。来源变化需重新审阅。目标按分支名授权，允许同一分支前移。发起写入时，控制端将预检读到的目标分支最新提交记为 `base_sha`。核验时确认 `merge_sha` 包含该提交，且目标最新提交 `target_sha` 包含 `merge_sha`。重试沿用写前记录。首次查询就已合并且没有写入记录时，改用 PR 记录的基线核验。
4. `merged` 或 `already_merged` 表示远端已核实。本地工作区保持原样。先保留未提交、未跟踪和未推送的工作，再获取目标并比较历史。确认安全时快进 Git 分支或 jj 书签并对齐工作副本。存在冲突时暂停整合。首次交付仍用 `open_pr`。
5. 超时或 `unknown` 时停止后续写入。已有未决记录时，同一 Attempt 用相同参数再次调用只核验远端。若提示 `target_mismatch` 或一直无法核实，保留现场并人工核查。不能直接推送、自动回滚或绕过 CI。

[协议用例](../../tests/test_protocol.py)验证两个入口拒绝混用参数，[Worker 用例](../../tests/test_worker_tools.py)验证查询不会妨碍暂停。[Controller 用例](../../tests/test_pr_merges.py)覆盖授权、外部合并和并发请求。[端到端用例](../../tests/test_remote_e2e.py)覆盖保留已有文件、Agent 手动同步和交付。

## 在 Inbox 找到需要回复的任务

让三个 Flow 使用同一条 `finish.message` 结束本轮，分别填写 `finish.reason` 为 `needs_input`、`waiting_flow` 和 `delivered`。打开详情侧栏，确认它们分别显示「需你回复」「等待 Flow」和「已交付，无需回复」。旧 Worker 省略原因时只显示「编码已暂停」。选择任务可在概览看预览，在会话看原文。

搜索 `is:needs-input`，确认只剩第一条。回复该任务，或让子 Flow 将结果投递到它的当前 Attempt。新消息入队后任务应退出筛选，即使下一轮尚未启动。归档、重新开工或重放旧回执也不会恢复旧待办。参见[工作流测试](../../tests/test_completion.py)和[侧栏与实时更新测试](../../app/controler/web/e2e/console.spec.ts)。

## 回复当前发起方

让 C 委派 B。B 将本轮 source 的值填入 finish.notify 数组，可同时加入已验证用户。省略或 null 继承本轮默认列表，空列表取消通知。检查 B 的活动与 C 的指令队列。即使 A 创建了 B，也只有明确列出的接收方收到结果。C 正忙时保留当前任务，空闲后按序执行，收到的任务默认不再通知。见[同机与跨 Worker 测试](../../tests/test_flow_history.py)和[混合投递测试](../../tests/test_revision_recovery.py)。

让 B 和 C 同时通知等待中的 A。首条通知入队后有一秒合并窗口，后续通知不会延长窗口。A 忙碌时，队尾仍在等待的通知可以继续合并，最多 32 条、合并指令最多 16,000 字符。超长单条独立执行，普通指令隔开前后两批。A 启动后，新通知进入下一轮。

检查 A 的编码输入。单条使用 `turn`，多条使用 `notification_batch`，其中每条成员都有独立的来源、原请求关联和正文。省略接收方不会自动回复。A 要回复 C 时，把 C 的 `turn.source` 放入 `finish.notify`。C 已换 Attempt 时只记录未送达。同一来源的不同 Attempt 分批执行。[并发与重放测试](../../tests/test_revision_recovery.py)

## 验收返回 waiting 时

创建者调用 `confirm_completion(flow_id=88)` 后查看 status。waiting 表示 B 仍保留会话。remaining 只计算尚未结清的 finish。第二份结果仍在 A 排队时，确认只结清已送达的第一份。等第二份进入执行轮次后再主动确认。即使 remaining 为零，B 有修改任务时也会继续工作。

每次 finish 都需要送达创建者。只通知其他人、清空接收人、投递失败或仅送达创建者旧 Attempt 的结果不能靠下一条通知补齐。此时用户可按原流程手工结束。存在 PR 时仍须满足原合并规则。见[部分结清和手工结束测试](../../tests/test_completion.py)。
