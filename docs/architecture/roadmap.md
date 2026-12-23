# AgentFlow 还能怎样扩展？

今天可以让一个 Flow 经历多轮评审，也可以让一个 worker 同时承接不同 Flow。前者靠同一次开工沿用分支和 PR，后者靠不同工作区分开执行。两者都没有引入父子任务。先看[架构图](diagram.html)了解一次交付经过哪些系统，再从[功能走查](../feature-walkthroughs/README.md)定位当前行为和测试。

先看系统如何分工。Flow 标识一项用户工作；Attempt 标识这项工作的某一次开工；Job 表示一次可调度的执行。控制端保存这些记录并决定谁有权继续，worker 在指定目录执行，GitHub 则保存分支、PR 和远端评审状态。评估一项扩展时，先明确它改变哪一方的责任。例如提高单机并行度时，要让多个工作目录和执行槽互不干扰；若要把正在修改文件的任务挪到另一台机器，还得回答原机器上的写入何时失效。

<a id="8-当前目录与里程碑"></a>

## 现有设计必须守住什么

**重新开工：同一个 Flow，新的 Attempt。** 修订沿用本次交付的分支和 PR，见[评审循环](../feature-walkthroughs/review.md)。重新开工则由[控制台命令](../../app/controler/http/console.py#L299)调用 [`ControlService.resume`](../../app/controler/workflow/service.py#L189-L227)，传入 Flow 和用户所见的 `expected_attempt_id`。锁内要求该 Attempt 仍是当前轮次、已归档且有归档记录、原绑定已释放，同一 Issue 也不能已被另一 Flow 占用。通过后重置本轮同步和对账进度，以 [`transition(ATTEMPT_STARTED)` 创建新 Attempt](../../app/persistence/flows.py#L143-L155)，有旧交付时为新轮次预留不同分支，然后排新的 INITIAL Job。过期或重复的开工请求不能再开一轮。加入新编码后端也必须维持[首轮交付核验](decisions.md)。见[归档后开新 Attempt 的测试](../../tests/test_console_api.py#L765)。

**控制端分配哪个位置？** [`JobSchedulingService.assign_job`](../../app/controler/workflow/job_scheduling.py) 在当前连接上为 Job 选择工作区。[`_assign_coding`](../../app/controler/workflow/job_scheduling.py) 在锁内复查仓库、库存、占用和已有绑定。只有 INITIAL 能首次占用未绑定的目录，并受排空状态和容量上限约束。不同 Flow 可以在同一 Worker 的不同位置并行。见[并发分配与停止测试](../../tests/test_workspace_dispatch.py#L116-L178)。

**Worker 如何接单和打开目录？** [派发消息的 `binding`](../../app/contracts/protocol/execution.py#L239-L259) 提供仓库、Flow、位置和代次。[Runtime](../../app/worker/runtime.py#L335-L367) 接收新任务时，从 [`RepositoryWorkspaces.for_assignment`](../../app/worker/workspace/workspaces.py#L278-L293) 取得已登记的工作区。管理类负责匹配分配，只有 INITIAL 能申请更高代次。Runtime 确认没有其他执行器仍能写入该位置后才记录接单。此时目录和本地绑定保持原样。

- [`RepositoryWorkspaces`](../../app/worker/workspace/workspaces.py#L150-L269) 直接登记[默认推理目录](../../app/worker/workspace/workspaces.py#L150-L180)并管理[仓库工作区集合](../../app/worker/workspace/workspaces.py#L95-L140)。它从 SQLite 直接读取 `Workspace`，按位置 ID 建立索引，在同一事务中保存跨位置的绑定变更。`provision` 按配额创建空目录。通信层读取 `inventory()` 的只读快照并分页上报。
- [`Workspace`](../../app/worker/workspace/workspace.py#L32-L102) 保存单个位置的身份、代次、目录和初始化进度，负责[准备完整副本或 Git worktree](../../app/worker/workspace/workspace.py#L135-L171)。换代时管理类保存新对象，旧对象仍对应原分配。
- 任务启动后，[执行器](../../app/worker/execution/executor.py#L223-L242) 按日志中的绑定调用 [`RepositoryWorkspaces.get`](../../app/worker/workspace/workspaces.py#L302-L333)。只有 INITIAL 随本次调用提供从日志复核目标的函数、基线分支、仓库凭据和共享 Skill 服务。普通的 `get(binding)` 只能打开就绪目录。基线和常驻 Skill 就绪后，执行器使用同一个工作区访问路径、配置 Git 身份和查询差异。[目录操作](../../app/worker/workspace/workspace.py#L104-L133) 在内部复核归属，排队等待仓库锁的旧对象也无法操作新一代目录。
- [`SkillService`](../../app/worker/workspace/skill.py#L159-L195) 供 Worker 共享。通信层触发后台同步，工作区管理在初始化时清除旧链接、安装常驻项。执行器在 ASK 期间通过服务选择并链接可选项，CODING 只读取已安装的目录。

**断线后何时能接回原执行？** [控制端](../../app/controler/workers/callbacks.py#L697-L756)收到 `started` 却没有活跃执行器的报告时，不发 `resume`。[工作端](../../app/worker/state/execution.py#L87-L115)只接回本进程中的执行。普通编码任务超过[恢复期限](../../app/domain/recovery_policy.py#L35-L49)仍无法确认结果时保持阻塞。PR 合并后，控制端记录[合并通知](../../app/persistence/jobs.py#L153-L170)，通过 `worker.stop` 确认原执行停止。参见[合并后如何回收工作区](../feature-walkthroughs/recovery.md#合并后如何回收工作区)。

**审计：重放能证明什么？** [`FlowStore.transition`](../../app/persistence/flows.py#L123-L175)要求调用者已开启事务；旧状态或 Attempt 不符就拒绝写入，受条件保护的空操作不留新事实。有效变化和相应事实同事务保存。[`FlowStore.verify`](../../app/persistence/flows.py#L209-L232)锁定要比对的 Flow，用持久正文和事实调用 [`replay_flow`](../../app/domain/flow_policy.py#L117-L148)：缺起点、正文摘要不符或重复开始同一 Attempt 都报错。输出是账本负责的列与当前行的差异，不会修改 Flow，也不会查 GitHub。PR 是否实际合并仍靠[主动对账](../../app/controler/github_sync/pull_requests.py#L183)，已发评论能否恢复则靠[逐项回执](decisions.md)。见[非法迁移回滚测试](../../tests/test_flow_states.py#L92-L106)和[事实账本](flow-ledger.md)。

### 从一次重复点击看“同一项工作”

假定所有者在两个标签页打开同一个已归档 Flow，两页都记住了 Attempt A。第一页请求重新开工，控制端发现 A 仍是当前轮次并满足释放条件，便创建 Attempt B，响应保留原 Flow ID，显示新 Attempt 已排队；A 的归档摘要仍然可以从历史读取。第二页这时也按下重新开工，它送来的仍是 A。即便用户耐心等到 B 也归档再点，控制端仍应拒绝：这个人读过的是 A 的结论，没有确认要在 B 的基础上开工。单查 `archived` 状态分不出两页，跟请求一并提交的 `expected_attempt_id` 才能分清。

[控制台测试](../../tests/test_console_api.py#L765-L830)用仓库 `owner/repo` 的 Issue 7 验证这个过程：归档请求以同样内容重送得到同样的详情；已归档时点普通重试得到 409；首次重新开工成功，只为新 Attempt 排一个 Job；旧页面无论何时重送开工请求都得到 409。由此可见，重试、修订和重新开工需要不同入口。将来若增加批量操作或新的用户界面，调用者仍要能表达“我确认的是哪次开工”，尤其不能在收到冲突后悄悄改用最新 Attempt 再发。

### 从一次断连看“恢复执行”

现有并行调度测试构造两个仓库，每个仓库提交的任务都比给定的并发上限多一个。worker 先按需求准备互不相同的编码目录，超额的两个 Job 继续排队。测试主动断开连接，然后以原 worker 接回：正在执行的集合保持不变，磁盘上的执行记录内容也没有变化。结束其中一个 Job 后，它不再占用正在运行的位置，但控制端仍保留该 Flow 的绑定供后续评审；停止另一个 Flow 不该连带停止其他目录的工作。检查这些观察值比单数“恢复了多少个连接”更能验证并行是否安全。[测试中的断线前后对照](../../tests/test_workspace_dispatch.py#L121-L160)记录了目录数、运行集合和绑定的区别。

这里有一个影响容量估算的限制：执行槽空闲，只能说明该槽没有正在执行的 Job；周转给别的 Flow 还取决于工作区绑定。新增 worker 或扩大槽位可以服务其他符合条件的工作，却不能仅凭这份新容量认领旧机器上可能已经开始的 Job。若超时诊断表明它受阻，应分别查原执行是否获准启动、是否交回了结果、是否还有停止请求。把“等了多久”当作“没人再写”的证据，会误伤恰好只是连接中断的任务。

<a id="9-未来方向roadmap"></a>

## 演进方向及其前提

以下是候选方向，没有上线日期，也没有可供集成方调用的未来 API。表中“今天可以依赖什么”列出已经存在的起点；最后一列描述尚待解决的问题。

| 方向 | 今天可以依赖什么 | 实现前还需要解决什么 |
| --- | --- | --- |
| 父子任务 | 每个 Flow 有独立标识；现有工具可以在所属仓库搜索 Flow。 | 谁授权派生？结果交给谁验收？父任务退出后谁来唤醒？见[派生编排提案](derivable-flows.md)。 |
| 跨机器恢复、高可用控制端 | 同身份重连、持久结果和原工作区可用于恢复。 | 为仓库和会话建立可校验的 checkpoint；恢复前撤销旧执行权。多个控制端还要协调调度权与连接归属。 |
| 隔离和交互 | 每个 Flow 分开工作目录；控制台可持久排队追加指令。 | 目录无法隔离同一账户下的不可信进程。每任务容器或微 VM、限制出站网络需单独设计；实时插话还需要编码后端确认何时接收指令。 |
| 审计和插件 | [合并事务提交后通知插件](../../app/controler/workflow/service.py#L298-L307)；[`PostMergeSummary.on_merged(flow)`](../../app/plugins/builtin.py#L15-L21)仅记录 Flow ID，无仓库写入。 | 若要重放交付及父子关系，先定义对应事实和版本；若总结插件要修改仓库 skill，需要提交可审核的变更并处理重复通知。 |

**候选能力怎样验收？** 以跨机恢复为例，未来的实验需要刻意让旧 worker 在新 worker 准备接管后重新出现。如果两个进程仍能写同一个交付分支，即使新机器成功跑完测试，也不能认为接管成功。还应在恢复点核对仓库版本、会话和未交回的结果，说明哪些输入可以重新取回、哪些操作需要先查远端回执。高可用控制端则需要另一组实验：同时启动两个调度者，在其中一个失联和重新加入时证明同一 Job 只有一个合法执行者。通过其中一组实验不等于通过另一组。

再以实时交互为例：控制端接受网页追加指令时就创建独立的编码 Job，轮到该 Job 时才派发给 worker。若未来界面要声称“正在运行的编码者已读”，后端需要能从指定执行器取到确认，并且能区分消息尚在队列、已交到进程、进程已退出三种情况。否则用户可能反复发送同一条纠正，或误以为一项即将提交的修改已经采用新意见。新界面可以先如实展示已收到的输入；在完成这项验证之前，不应把收到消息的时间显示成编码者采用它的时间。

## 怎样读历史计划和验收记录

[M0 骨架](../plan/m0-closeout.md)记载早期 SQLite 设计；[首轮交付](../plan/m1-issue-to-pr.md)、[评审修订](../plan/m2-revision-delivery.md)、[归档](../plan/m3-archive-status.md)和[对账](../plan/m4-stage.md)解释今天这些边界从何而来。计划对应当时的问题；判断现在支持哪种操作，回到[功能走查](../feature-walkthroughs/README.md)。

[部署与运维阶段](../plan/m5-stage.md)提供模板和工具。真实 GitHub App 授权、模型执行、Access 登录及 MFA、目标集群和备份恢复，仍须在目标环境记录结果。核对[真实闭环清单](../verification/m5-live-e2e.md)和[运维手册](../operations/runbook.md)，不要把自动化测试当作这类验收的凭据。

例如，上文的断连测试使用进程内传输，主动切断会话时仍能访问原 worker 的磁盘记录。这个输入适合验收“原机器重连不会重复开工”。如果部署方要验收的是“原磁盘损坏后仍能恢复交付”，就必须换掉故障条件，实际从独立副本取回数据并核对版本。不能只把相同的重连测试多跑几次，就在验收单上勾选磁盘灾难恢复。
