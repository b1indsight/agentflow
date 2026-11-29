# AgentFlow：谁记住任务，谁动手改代码？

假设你给 GitHub Issue 加上 `flow` 标签，然后关掉浏览器。稍后回来，可能看到一张等待审核的拉取请求（PR），也可能看到一个问题在等你决定。两种情况都不需要保持浏览器打开：AgentFlow 把任务记在控制端，把改代码的工作交给能访问仓库的工作端。两个进程可以同机运行，也可以分别部署。

第一次来，先读[控制端和工作端怎样分工](overview.md)，再看[架构图](diagram.html)。如果你更习惯边用边学，可以直接从[功能走查](../feature-walkthroughs/README.md)进入；那里从创建任务开始，一直写到审核、归档与重新开工。

## 用一个实际问题认识四个模块

假设产品同事提交了「导出记录时允许选择日期」，随后问你：「可以开始评审了吗？」回答这个问题要看本次交付有没有一张可读的 PR。控制台已经显示任务、工作端已经改完代码、GitHub 已经接受分支推送，都可能发生在 PR 出现之前。下面四个模块各自掌握回答这个问题所需的一部分信息。

* **控制台**把用户操作翻译成业务请求，再把控制端已经保存的记录呈现给用户。用户可以选仓库并提交正文，也可以引用现有 Issue。控制台检查当前 GitHub App 安装能否访问目标；选择 Issue 时还会读取该 Issue。这样，用户即使一直开着旧页面，也不能用过期的仓库列表绕过提交时的检查。
* **控制端的工作流服务**决定何时创建、继续或结束工作。PostgreSQL 把任务身份和本次要做的工作一起保存。服务完成这笔事务后，即使新任务暂时找不到可用的工作端，控制台仍能给用户一个可再次访问的编号。相反，业务记录没有写入成功时，网页不能用一次按钮点击作为「任务已登记」的证据。
* **工作端**提供可写的仓库目录和编码工具。调度器选择一个工作位置后，工作端在该位置修改文件、运行检查、推送提交；还把执行结果送回控制端。下一轮评审可能要继续使用同一份本地工作区和会话。单独复制一张看板卡片，不能复制编码现场。
* **GitHub 接入模块**让控制端以仓库安装身份读取分支、创建或认领 PR、核对评审反馈。列表中出现一条本地分支名时，不能直接把它拼成 PR 地址；控制端记录了 GitHub 返回并经核验的 PR 编号，读者才有本次交付的明确入口。[GitHub 接入专题](github-app.md)用一次标签事件解释收件、授权和远端核验为何分开。

### 示例：只读查询一次交付

如果能在配置了项目数据库的控制端运行管理命令，先从卡片地址或任务详情取到 Flow ID。下面以 `42` 举例，不会创建任务，也不会向 GitHub 写入：

```sh
agentflow flow show 42
```

[这条命令](../../app/cli.py#L258-L291)先按编号读 Flow，再分别读执行记录和交付记录。假设输出里出现 `state=review` 和 `delivery: state=waiting ... pr=-`：任务进入了需要人参与的阶段，本轮在等回答。应先到详情里读问题；此时查 CI 没有意义。另一张卡片同样显示 `state=review`，但交付行是 `state=open` 并带有 `pr=17`，这时应该打开**当前仓库**的 PR #17 查看改动。示例只摘出有辨识度的字段；命令还会按实际记录显示仓库、工作区以及后台核对进度。

找不到某一行同样有用：尚无执行记录时，命令不会输出 `execution:`，因此不能据此认定是哪台机器处理了任务。遇到「PR 有代码，但页面还在等待」这样的差异，先记录任务编号、本次开工编号、分支及 PR 号，再核对它们是否属于同一次开工。这样能把「当前交付尚未核验」与「看到了上一次开工的 PR」分开，也不会因误判而重新提交同一需求。

## 顺着一个任务编号读源码

第一次读实现，不妨先问一个能验证的问题：控制台返回了一张新卡片，此刻系统究竟做完了什么？[控制台的 `create_flow`](../../app/controler/console/api.py#L225-L254) 先以指定的 GitHub 安装身份重新读取目标仓库，确认它没有归档；如果附带 Issue 编号，还要确认 Issue 可读。随后它把确认过的仓库名和任务交给 [`ControlService.create_flow`](../../app/controler/workflow/service.py#L106-L130)。后者把 Flow、首次开工和待执行工作一并写入数据库。HTTP 201 返回的是按 Flow ID 读出的 `FlowDetail`。从这张卡片可以断定任务已经登记，不能断定工作端已经启动，更不能断定 PR 已经创建。

往下读时，沿两个编号就能分清各篇文章的入口。用 **Flow ID** 找整项工作的详情和历次开工；用 **Job ID** 找其中某次执行。[`AssignmentStore.assign_job`](../../app/persistence/assignments.py#L89-L108) 给有资格的工作端分配一个 Job；[`ResultApplication.apply`](../../app/controler/workflow/results.py#L112-L133) 按同一个 Job ID 找回已经保存的结果。想知道连接中断时这两个方法之间还剩下哪些证据，读[架构决策](decisions.md)；想知道这轮的修改最后对应哪条评论，读[评审循环](review-loop.md)。

## 当前实现状态

| 想弄清楚的问题 | 从哪里读 |
|---|---|
| 一个请求到了服务端，哪个模块决定能不能执行？ | [沿着模块边界读代码](components.md)：从收件、事务到工作区和编码后端。 |
| Codex 与 Amp 后端各有哪些限制？ | [两个 Worker 编码后端的实现差距](coding-backend-gaps.md)：进程清理、会话恢复、输入输出与凭据脱敏。 |
| 服务中途重启，怎样知道哪些动作能重试？ | [三个容易混淆的完成时刻](decisions.md)，以及[Flow 事实账本](flow-ledger.md)。 |
| 谁可以触发任务？为什么 worker 能推送却不用保管 App 私钥？ | [GitHub App 与仓库的边界](github-app.md)。 |
| 多条评审评论如何变成一次修订？ | [评审循环](review-loop.md)：反馈版本、批次、判定和原线程回复。 |
| 为什么能看到任务卡片，却可能读不到编码对话？ | [会话查询](conversation-api.md)：数据库和原执行机器分别保留什么。 |
| 多个 Flow 怎样分给多个 worker？能自动委派子任务吗？ | [多 Flow 与多 worker 的协调进度](#多-flow-与多-worker-的协调进度) |

### 多 Flow 与多 worker 的协调进度

截至 2026-11-29，单个控制端已能把独立 Flow 分给多个 worker，同一个 worker 也能在不同工作区并行编码。父 Flow 自动创建子 Flow、等待并验收结果，仍处于设计阶段。[调度实现](../../app/persistence/assignments.py#L141-L194) · [派生 Flow 提案](derivable-flows.md)

- **任务怎样分。** 每个 worker 用自己的 ID 和 token 连接，按仓库上报工作区。控制端为可用目录选最早符合条件的 Job，在同一事务里锁定 Flow、复核目录并登记分配。两个 worker 同时争取同一 Job 时只有一个能领到。Flow 等待评审时保留绑定。只要绑定仍在，后续编码和修订就串行回到原 worker 的同一工作区。[连接鉴权](../../app/controler/workers/transport.py#L55-L67) · [竞争领取测试](../../tests/test_store.py#L588-L621) · [评审期间的绑定](../../tests/test_workspace_dispatch.py#L148-L154)
- **能同时跑多少。** `AGENTFLOW_WORKER_REPO_WORKSPACE_LIMIT` 默认是每个 worker 每个仓库 2 个工作区。配额测试给两个 worker 分别配置 3 和 2，向同一仓库排入 6 个 Flow，5 个领取成功，第 6 个继续排队。此时第一个 worker 仍可为另一个仓库准备目录并领取任务。要看实际占用，可在控制端运行 `agentflow workers`，逐个工作区核对仓库、Flow 和 Job。[默认配置](../../app/worker/config.py#L24-L31) · [配额测试](../../tests/test_workspace_claims.py#L92-L110) · [命令输出](../../app/cli.py#L218-L242)
- **断线后谁能续跑。** 原 worker 重连后，控制端核对分配凭据、连接和工作区，才能接回原执行。租约到期、能证明尚未执行且没有待确认停止请求的 Job 可以重排。可能已经执行的编码 Job 超过恢复期限、仍无法确认结果时会受阻，其他 worker 不能自动接管。跨机接管还需要可恢复的仓库及会话快照，以及撤销旧执行写权限的机制。多个控制端共同调度也仍在路线图上。[重连续租](../../app/persistence/assignments.py#L357-L409) · [恢复判定](../../app/domain/recovery_policy.py#L61-L77) · [跨机恢复与多控制端路线图](roadmap.md#演进方向及其前提)
- **Flow 之间怎样协作。** 已启动的首轮编码 Job 可用 `search_flows` 查询同仓库的 Flow 摘要，也可在推送后用 `request_user_input` 留下待办。用户把另一项工作的结果填回原 Flow，系统就能在原会话继续。[搜索权限](../../app/controler/workflow/tools.py#L55-L79) · [人工回填与续办测试](../../tests/test_remote_e2e.py#L299-L334)

Flow 模型里的 `child_flow_id` 默认指向自身。创建 Flow 时，控制端仍只登记独立任务。提案的下一步是让父任务有权派生子任务，并保证同一请求重试只创建一次。之后才加入跨重启的等待、唤醒和按结果版本验收。[Flow 模型](../../app/domain/models.py#L118-L144) · [创建流程](../../app/persistence/flows.py#L62-L90) · [提案顺序](derivable-flows.md#落地顺序与停止条件)

并行与恢复已有 PostgreSQL 和进程内连接测试覆盖。真实部署的验收表仍将「serve 重启 / worker 短断连」列为未执行，线上恢复情况需看目标环境的演练记录。[并行执行与重连测试](../../tests/test_workspace_dispatch.py#L85-L154) · [真实环境验收表](../verification/m5-live-e2e.md#扩展验收矩阵与记录)

## 从实现走到真实部署

阅读源码或运行行为测试，可以验证断线时任务是否重派、一个输入会不会被处理两次。真实 GitHub App 的安装权限、模型账号、集群网络和灾备则需要在目标环境中验证。准备运行系统时，请读[部署指南](../deployment/README.md)、[运维手册](../operations/runbook.md)和[真实环境验收清单](../verification/m5-live-e2e.md)。

<a id="m2-状态与待办"></a>
早期计划把评审修订称作 M2。今天的行为见[评审走查](../feature-walkthroughs/review.md)，当时的设计取舍与真实服务验收项保留在[功能记录](../plan/m2-review-resolution.md)。其他功能的提案和修订历史也保留在[计划目录](../plan/README.md)。

维护这些文档时，按[项目工作流](https://github.com/b1indsight/skills/blob/d56afec6c820b33a0ab44673aa280d0fb820603a/plan-first-workflow/references/feature-record.md)选择落点：模块职责、依赖或数据归属变化，更新架构文章；用户能观察到的行为变化，更新对应走查及其行为测试链接。一次变更的提案与取舍留在原功能记录，不把它当成已经上线的行为。
